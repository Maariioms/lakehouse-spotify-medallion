"""Pruebas automáticas de calidad por capa. Cada prueba queda guardada en ops.quality_checks (evidencia para el
reporte de calidad y linaje) y, con strict=True, una prueba fallida detiene el pipeline.
"""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType, StringType, StructField, StructType, TimestampType

from common import config
from common.utils import get_logger, now_utc

log = get_logger("quality")

SCHEMA = StructType([
    StructField("run_id", StringType()), StructField("layer", StringType()), StructField("check_name", StringType()),
    StructField("passed", BooleanType()), StructField("observed", StringType()), StructField("expected", StringType()),
    StructField("checked_at", TimestampType()),
])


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

    spark.createDataFrame(resultados, SCHEMA).write.format("delta").mode("append").save(config.OPS_QUALITY)
    fallas = [r for r in resultados if not r[3]]
    log.info("pruebas: %d | falladas: %d", len(resultados), len(fallas))
    if strict and fallas:
        raise AssertionError("Fallaron pruebas de calidad: " + "; ".join(f"[{r[1]}] {r[2]}" for r in fallas))
    return resultados
