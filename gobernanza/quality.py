"""Pruebas automáticas de calidad por capa. Cada prueba queda guardada en ops.quality_checks (evidencia para el
reporte de calidad y linaje) y, con strict=True, una prueba fallida detiene el pipeline.

Tipos de prueba (dimensiones de calidad):
  - Completitud   : hay filas, campos obligatorios sin nulos.
  - Unicidad      : play_id y rankings únicos.
  - Validez       : rangos (ms_played, fechas, horas, día de la semana), valores permitidos (reason_start/end,
                    content_type, motivos de rechazo), formatos (país ISO-2, hash SHA-256).
  - Consistencia  : conciliaciones entre capas (Bronce = Plata + Rechazadas; Oro suma lo mismo que Plata).
  - Contrato      : el esquema real de cada tabla es exactamente el documentado en gobernanza/catalog.py.
  - Privacidad    : sin IP en claro fuera de Bronce, hash con formato correcto, sin columnas PII ALTO en Oro.
  - ML            : una fila de features por reproducción y sin fuga del target.
"""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType, StringType, StructField, StructType, TimestampType

from common import config
from common.utils import get_logger, now_utc
from gobernanza import catalog

log = get_logger("quality")

SCHEMA = StructType([
    StructField("run_id", StringType()), StructField("layer", StringType()), StructField("check_name", StringType()),
    StructField("passed", BooleanType()), StructField("observed", StringType()), StructField("expected", StringType()),
    StructField("checked_at", TimestampType()),
])


# Valores que Spotify documenta / que aparecen en el perfilado. Lo que no esté aquí cuenta como "fuera de catálogo".
REASON_START_OK = {"trackdone", "clickrow", "fwdbtn", "backbtn", "playbtn", "appload", "unknown", "remote", "trackerror",
                   "persisted", "cosmos", "clickside", "popup", "switched-to-audio", "switched-to-video", "", None}
REASON_END_OK = {"trackdone", "endplay", "fwdbtn", "backbtn", "playbtn", "logout", "unknown", "remote", "trackerror",
                 "unexpected-exit", "unexpected-exit-while-paused", "cosmos", "clickrow", "popup",
                 "switched-to-audio", "switched-to-video", "", None}
CONTENT_TYPES_OK = {"track", "episode", "audiobook"}
REJECT_REASONS_OK = {"ts_invalido", "ms_played_invalido", "sin_contenido", "duplicado"}
MS_MAX = 6 * 3_600_000        # 6 horas: una sola reproducción más larga es un error de captura
TOLERANCIA = 0.01             # 1 % para pruebas por umbral


def _fuera_de(df, col: str, permitidos: set) -> int:
    validos = [v for v in permitidos if v is not None]
    cond = ~F.col(col).isin(validos)
    if None not in permitidos:
        cond = cond | F.col(col).isNull()
    return df.filter(cond).count()


def run_quality_checks(spark: SparkSession, run_id: str, strict: bool = True) -> list:
    rd = lambda path: spark.read.format("delta").load(path)
    bronze, silver, rejected = rd(config.BRONZE_STREAMING), rd(config.SILVER_PLAYS), rd(config.SILVER_REJECTED)
    resultados = []

    def check(layer: str, name: str, passed: bool, observed, expected):
        resultados.append((run_id, layer, name, bool(passed), str(observed), str(expected), now_utc()))
        log.info("%s  [%s] %s  observado=%s esperado=%s", "OK  " if passed else "FALLA", layer, name, observed, expected)

    # ---------------- Bronce ----------------
    n_b = bronze.count()
    check("bronze", "tiene_filas", n_b > 0, n_b, "> 0")
    check("bronze", "columnas_de_auditoria",
          {"_source_file", "_ingested_at", "_batch_id", "_user_id"}.issubset(bronze.columns), "presentes", "presentes")
    sin_ts = bronze.filter(F.col("ts").isNull()).count()
    check("bronze", "ts_nulo", sin_ts == 0, sin_ts, 0)
    _contrato(check, "bronze", "bronze.spotify_streaming", bronze)

    # ---------------- Plata ----------------
    n_s, n_r = silver.count(), rejected.count()
    check("silver", "conciliacion_bronce_igual_plata_mas_rechazadas", n_b == n_s + n_r, f"{n_b} vs {n_s}+{n_r}", "igual")
    dup = n_s - silver.select("play_id").distinct().count()
    check("silver", "play_id_unico", dup == 0, dup, 0)
    nulos = silver.filter(F.col("played_at_utc").isNull() | F.col("content_type").isNull() | F.col("user_id").isNull()).count()
    check("silver", "campos_obligatorios_sin_nulos", nulos == 0, nulos, 0)
    neg = silver.filter(F.col("ms_played") < 0).count()
    check("silver", "ms_played_no_negativo", neg == 0, neg, 0)
    rango = silver.agg(F.min("play_date").alias("min"), F.max("play_date").alias("max")).collect()[0]
    check("silver", "fechas_en_rango_razonable", str(rango["min"]) >= "2008-10-01" and str(rango["max"]) <= str(now_utc().date()),
          f"{rango['min']} a {rango['max']}", "2008-10-01 a hoy")
    check("silver", "sin_ip_en_claro", "ip_addr" not in silver.columns and "ip_hash" in silver.columns,
          "ip_addr ausente, ip_hash presente", "ip_addr ausente")
    familias = silver.filter(F.col("platform_family") == "Otro").count()
    check("silver", "plataformas_sin_clasificar_menos_de_1pct", familias / max(n_s, 1) < 0.01, f"{familias} filas", "< 1%")

    # --- Validez: rangos y valores permitidos ---
    largas = silver.filter(F.col("ms_played") > MS_MAX).count()
    check("silver", "ms_played_menor_a_6h", largas / max(n_s, 1) < 0.001, f"{largas} filas > 6 h", "< 0.1%")
    tiempo = silver.filter(~F.col("hour_local").between(0, 23) | ~F.col("day_of_week").between(1, 7)
                           | ~F.col("month").between(1, 12)).count()
    check("silver", "hora_dia_mes_en_rango", tiempo == 0, tiempo, "0 (hora 0-23, día 1-7, mes 1-12)")
    stream_mal = silver.filter(F.col("is_stream") != (F.col("ms_played") >= config.STREAM_MIN_MS)).count()
    check("silver", "is_stream_coherente_con_30s", stream_mal == 0, stream_mal, 0)
    ct = _fuera_de(silver, "content_type", CONTENT_TYPES_OK)
    check("silver", "content_type_valores_permitidos", ct == 0, ct, "track/episode/audiobook")
    rs = _fuera_de(silver, "reason_start", REASON_START_OK)
    check("silver", "reason_start_en_catalogo", rs / max(n_s, 1) < TOLERANCIA, f"{rs} filas fuera", "< 1%")
    re_ = _fuera_de(silver, "reason_end", REASON_END_OK)
    check("silver", "reason_end_en_catalogo", re_ / max(n_s, 1) < TOLERANCIA, f"{re_} filas fuera", "< 1%")
    pais = silver.filter(F.col("country_code").isNotNull() & ~F.col("country_code").rlike("^[A-Z]{2}$")
                         & (F.col("country_code") != "Desconocido")).count()
    check("silver", "country_code_formato_iso2", pais == 0, pais, "0 fuera de formato")
    motivos = _fuera_de(rejected, "reject_reason", REJECT_REASONS_OK)
    check("silver", "rechazadas_con_motivo_valido", motivos == 0, motivos, "0 (ts_invalido, ms_played_invalido, sin_contenido, duplicado)")
    # --- Completitud de metadatos de música ---
    sin_artista = silver.filter((F.col("content_type") == "track") & F.col("artist_name").isNull()).count()
    check("silver", "canciones_con_artista", sin_artista == 0, sin_artista, 0)
    # --- Privacidad ---
    hash_mal = silver.filter(F.col("ip_hash").isNotNull() & ~F.col("ip_hash").rlike("^[0-9a-f]{64}$")).count()
    check("silver", "ip_hash_formato_sha256", hash_mal == 0, hash_mal, "0 (64 hex)")
    # Las IPs REALES de Bronce no deben aparecer dentro de ningún texto de Plata (p. ej. en platform_raw)
    ips = bronze.select("ip_addr").where(F.col("ip_addr").isNotNull() & (F.length("ip_addr") >= 7)).distinct()
    textos = silver.select("platform_raw").distinct()
    fuga = textos.crossJoin(F.broadcast(ips)).filter(F.col("platform_raw").contains(F.col("ip_addr"))).count()
    check("silver", "sin_ip_real_dentro_de_textos", fuga == 0, fuga, "0 IPs de Bronce en platform_raw")
    # El hash debe llevar sal: si sha2(ip) SIN sal coincide con ip_hash, cualquiera podría revertirlo con un diccionario
    sin_sal = ips.select(F.sha2("ip_addr", 256).alias("ip_hash")).join(silver.select("ip_hash").distinct(), "ip_hash").count()
    check("silver", "ip_hash_lleva_sal", sin_sal == 0, sin_sal, "0 hashes iguales a sha2(ip) sin sal")
    if config.IP_SALT in ("cambia-esta-sal", ""):
        log.warning("PRIVACIDAD: IP_SALT tiene el valor por defecto. Cámbiala en infra/.env (el hash de una IPv4 con "
                    "una sal conocida se revierte por fuerza bruta en minutos)")
    _contrato(check, "silver", "silver.spotify_plays", silver)
    _contrato(check, "silver", "silver.spotify_plays_rejected", rejected)

    # ---------------- Oro ----------------
    mensual = rd(config.GOLD["monthly_summary"])
    musica = silver.filter(F.col("content_type") == "track").count()
    suma = mensual.agg(F.sum("plays")).collect()[0][0]
    check("gold", "mensual_suma_igual_musica_de_plata", suma == musica, f"{suma} vs {musica}", "igual")
    fuera = mensual.filter((F.col("skip_rate") < 0) | (F.col("skip_rate") > 1)).count()
    check("gold", "skip_rate_entre_0_y_1", fuera == 0, fuera, 0)
    top = rd(config.GOLD["top_artists"])
    check("gold", "ranking_artistas_unico", top.count() == top.select("rank").distinct().count(),
          top.count(), "un rank por artista")
    feat = rd(config.GOLD["ml_skip_features"])
    check("gold", "features_una_fila_por_reproduccion_de_musica", feat.count() == musica, feat.count(), musica)
    check("gold", "features_sin_fuga_del_target", not {"ms_played", "reason_end", "skipped"} & set(feat.columns),
          "sin ms_played/reason_end/skipped", "sin esas columnas")

    tracks = rd(config.GOLD["top_tracks"])
    check("gold", "ranking_canciones_unico", tracks.count() == tracks.select("user_id", "rank").distinct().count(),
          tracks.count(), "un rank por canción")
    horas_plata = silver.filter(F.col("content_type") == "track").agg(F.sum("ms_played")).collect()[0][0] / 3_600_000
    horas_oro = mensual.agg(F.sum("hours_listened")).collect()[0][0]
    n_meses = mensual.count()
    check("gold", "horas_mensuales_igual_plata", abs(horas_oro - horas_plata) <= 0.01 * max(n_meses, 1),
          f"{horas_oro:.2f} vs {horas_plata:.2f}", "igual (± redondeo)")
    for tabla in ("hour_dow_activity", "platform_summary"):
        suma_t = rd(config.GOLD[tabla]).agg(F.sum("plays")).collect()[0][0]
        check("gold", f"{tabla}_suma_igual_musica_de_plata", suma_t == musica, f"{suma_t} vs {musica}", "igual")
    target = feat.filter(~F.col("target_skipped").isin(0, 1) | F.col("target_skipped").isNull()).count()
    check("gold", "target_binario_sin_nulos", target == 0, target, "0 (solo 0 y 1)")
    pii_alto = catalog.columnas_por_pii("ALTO") | {"ip_hash", "platform_raw"}
    con_pii = sorted({f"{k}.{c}" for k, ruta in config.GOLD.items() for c in rd(ruta).columns if c in pii_alto})
    check("gold", "sin_pii_directa_en_oro", not con_pii, con_pii or "ninguna", "sin ip_addr, ip_hash ni platform_raw")
    for k, ruta in config.GOLD.items():
        _contrato(check, "gold", f"gold.{k}", rd(ruta))

    spark.createDataFrame(resultados, SCHEMA).write.format("delta").mode("append").save(config.OPS_QUALITY)
    fallas = [r for r in resultados if not r[3]]
    log.info("pruebas: %d | falladas: %d", len(resultados), len(fallas))
    if strict and fallas:
        raise AssertionError("Fallaron pruebas de calidad: " + "; ".join(f"[{r[1]}] {r[2]}" for r in fallas))
    return resultados


def _contrato(check, layer: str, tabla: str, df) -> None:
    """Contrato de esquema: las columnas reales deben ser exactamente las documentadas en gobernanza/catalog.py."""
    doc, real = catalog.columnas_documentadas(tabla), df.columns
    faltan, sobran = [c for c in doc if c not in real], [c for c in real if c not in doc]
    check(layer, f"esquema_igual_al_catalogo:{tabla}", not faltan and not sobran,
          f"faltan={faltan} sin_documentar={sobran}" if faltan or sobran else f"{len(real)} columnas",
          f"{len(doc)} columnas documentadas")
