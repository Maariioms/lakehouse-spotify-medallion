"""Catálogo de datos y linaje del lakehouse, como código (una sola fuente de verdad).

Aquí se documenta CADA tabla y CADA columna del lake: capa, ruta, descripción, dueño, nivel de acceso, clasificación
de datos personales (PII) y de qué columna de la capa anterior sale (linaje a nivel columna). De este mismo diccionario
salen tres cosas, así nunca se desincronizan:

  1. Las tablas del lake  ops.data_catalog  y  ops.data_lineage   (etapa "catalog" del pipeline).
  2. Las propiedades de cada tabla Delta (TBLPROPERTIES: comment, capa, dueño, pii, acceso), visibles con
     DESCRIBE DETAIL / SHOW TBLPROPERTIES.
  3. Los documentos  gobernanza/catalogo.md  y  gobernanza/catalogo.csv      (python -m gobernanza.catalog --docs).

Además quality.py usa este catálogo como CONTRATO DE ESQUEMA: si alguien agrega, quita o renombra una columna sin
documentarla, la prueba "esquema_igual_al_catalogo" falla y el pipeline se detiene.

Clasificación de datos personales (ver gobernanza/privacidad.md):
  ALTO    identificador directo de una persona (la IP en claro). Solo existe en Bronce.
  MEDIO   seudónimo o cuasi-identificador: no identifica solo, pero combinado sí (hash de IP, usuario, fecha y hora
          exacta, país, dispositivo, modo incógnito).
  BAJO    dato de comportamiento a nivel de reproducción (qué canción, cuánto duró, si se saltó).
  NINGUNO dato técnico, de auditoría o agregado.

Uso:
  python -m gobernanza.catalog --docs     # regenera catalogo.md y catalogo.csv (no necesita Spark ni MinIO)
  python -m orquestacion.run_pipeline --stage catalog   # publica el catálogo y el linaje dentro del lake
"""
import argparse
import csv
import os

from common import config

AQUI = os.path.dirname(os.path.abspath(__file__))
NIVELES_PII = ["ALTO", "MEDIO", "BAJO", "NINGUNO"]

# Quién puede leer cada capa (se implementa con las políticas de MinIO de gobernanza/seguridad/)
ACCESO = {
    "bronze": "RESTRINGIDO: solo ingesta y gobernanza (contiene IP en claro)",
    "silver": "INTERNO: ingeniería de datos, gobernanza y ML (seudonimizado, sin IP)",
    "gold": "CONSUMO: BI, ML y todo el equipo (solo lectura)",
    "ops": "INTERNO: DevOps y gobernanza (bitácoras y evidencias)",
}

# Columna: (nombre, tipo, descripción, PII, origen). "origen" es el linaje a nivel columna: de qué columna(s) de la tabla
# anterior sale y con qué regla. "-" = generada en esa etapa.
_RAW = "JSON Streaming_History_*"
BRONZE_COLS = [
    ("ts", "string", "Fecha y hora en que TERMINÓ la reproducción, ISO 8601 en UTC", "MEDIO", f"{_RAW}.ts"),
    ("platform", "string", "Dispositivo / sistema operativo tal cual lo reporta Spotify (texto sucio)", "MEDIO", f"{_RAW}.platform"),
    ("ms_played", "bigint", "Milisegundos que se reprodujo el contenido", "BAJO", f"{_RAW}.ms_played"),
    ("conn_country", "string", "País de la conexión (ISO 3166-1 alfa-2; ZZ = desconocido)", "MEDIO", f"{_RAW}.conn_country"),
    ("ip_addr", "string", "Dirección IP de la conexión. IDENTIFICADOR DIRECTO: nunca sale de Bronce", "ALTO", f"{_RAW}.ip_addr"),
    ("master_metadata_track_name", "string", "Nombre de la canción", "BAJO", f"{_RAW}.master_metadata_track_name"),
    ("master_metadata_album_artist_name", "string", "Artista del álbum", "BAJO", f"{_RAW}.master_metadata_album_artist_name"),
    ("master_metadata_album_album_name", "string", "Nombre del álbum", "BAJO", f"{_RAW}.master_metadata_album_album_name"),
    ("spotify_track_uri", "string", "URI de la canción (spotify:track:...)", "NINGUNO", f"{_RAW}.spotify_track_uri"),
    ("episode_name", "string", "Nombre del episodio de podcast", "BAJO", f"{_RAW}.episode_name"),
    ("episode_show_name", "string", "Nombre del podcast", "BAJO", f"{_RAW}.episode_show_name"),
    ("spotify_episode_uri", "string", "URI del episodio", "NINGUNO", f"{_RAW}.spotify_episode_uri"),
    ("audiobook_title", "string", "Título del audiolibro", "BAJO", f"{_RAW}.audiobook_title"),
    ("audiobook_uri", "string", "URI del audiolibro", "NINGUNO", f"{_RAW}.audiobook_uri"),
    ("audiobook_chapter_uri", "string", "URI del capítulo de audiolibro", "NINGUNO", f"{_RAW}.audiobook_chapter_uri"),
    ("audiobook_chapter_title", "string", "Título del capítulo de audiolibro", "BAJO", f"{_RAW}.audiobook_chapter_title"),
    ("reason_start", "string", "Por qué empezó (trackdone, clickrow, fwdbtn, playbtn, ...)", "BAJO", f"{_RAW}.reason_start"),
    ("reason_end", "string", "Por qué terminó (trackdone, endplay, fwdbtn, logout, ...)", "BAJO", f"{_RAW}.reason_end"),
    ("shuffle", "boolean", "Modo aleatorio activado", "BAJO", f"{_RAW}.shuffle"),
    ("skipped", "boolean", "El usuario saltó a la siguiente canción", "BAJO", f"{_RAW}.skipped"),
    ("offline", "boolean", "Se reprodujo sin conexión", "BAJO", f"{_RAW}.offline"),
    ("offline_timestamp", "double", "Momento (epoch) de la reproducción offline", "MEDIO", f"{_RAW}.offline_timestamp"),
    ("incognito_mode", "boolean", "Sesión privada. Dato sensible: el usuario pidió no dejar rastro", "MEDIO", f"{_RAW}.incognito_mode"),
    ("_source_file", "string", "Auditoría: archivo JSON del que salió la fila", "NINGUNO", "- (ingesta/bronze.py)"),
    ("_source_type", "string", "Auditoría: audio o video, según el nombre del archivo", "NINGUNO", "- (ingesta/bronze.py)"),
    ("_user_id", "string", "Auditoría: dueño del historial (seudónimo elegido por el equipo)", "MEDIO", "- (parámetro --user-id)"),
    ("_batch_id", "string", "Auditoría: lote de ingesta", "NINGUNO", "- (ingesta/bronze.py)"),
    ("_ingested_at", "timestamp", "Auditoría: cuándo se ingirió (UTC)", "NINGUNO", "- (ingesta/bronze.py)"),
]

_B = "bronze.spotify_streaming"
SILVER_COLS = [
    ("play_id", "string", "Llave única de la reproducción: SHA-256 de usuario|ts|contenido|plataforma|ms", "MEDIO", f"sha2({_B}._user_id, ts, content_id, platform, ms_played)"),
    ("user_id", "string", "Dueño del historial (seudónimo)", "MEDIO", f"{_B}._user_id"),
    ("played_at_utc", "timestamp", "Fin de la reproducción en UTC", "MEDIO", f"to_timestamp({_B}.ts)"),
    ("played_at_local", "timestamp", "Fin de la reproducción en hora local (America/Mexico_City)", "MEDIO", f"from_utc_timestamp({_B}.ts)"),
    ("play_date", "date", "Fecha local", "BAJO", f"to_date(local({_B}.ts))"),
    ("year", "int", "Año local (columna de partición)", "NINGUNO", f"year(local({_B}.ts))"),
    ("month", "int", "Mes local (1-12)", "NINGUNO", f"month(local({_B}.ts))"),
    ("day_of_week", "int", "Día de la semana local: 1 = lunes ... 7 = domingo", "NINGUNO", f"dayofweek(local({_B}.ts))"),
    ("hour_local", "int", "Hora local (0-23)", "NINGUNO", f"hour(local({_B}.ts))"),
    ("ms_played", "bigint", "Milisegundos reproducidos (validado >= 0)", "BAJO", f"{_B}.ms_played"),
    ("minutes_played", "double", "Minutos reproducidos (2 decimales)", "BAJO", f"{_B}.ms_played / 60000"),
    ("is_stream", "boolean", "Cuenta como stream: 30 s o más (regla de Spotify)", "BAJO", f"{_B}.ms_played >= 30000"),
    ("content_type", "string", "track, episode o audiobook", "NINGUNO", f"según qué URI viene en {_B}"),
    ("track_name", "string", "Nombre de la canción", "BAJO", f"{_B}.master_metadata_track_name"),
    ("artist_name", "string", "Artista", "BAJO", f"{_B}.master_metadata_album_artist_name"),
    ("album_name", "string", "Álbum", "BAJO", f"{_B}.master_metadata_album_album_name"),
    ("track_uri", "string", "URI de la canción", "NINGUNO", f"{_B}.spotify_track_uri"),
    ("episode_name", "string", "Episodio de podcast", "BAJO", f"{_B}.episode_name"),
    ("show_name", "string", "Podcast", "BAJO", f"{_B}.episode_show_name"),
    ("platform_raw", "string", "Plataforma original (puede incluir modelo de teléfono: cuasi-identificador)", "MEDIO", f"{_B}.platform"),
    ("platform_family", "string", "Plataforma normalizada: Android, iOS, Windows, macOS, Linux, Web, Xbox, TV / Partner, Cast, Otro", "NINGUNO", f"platform_family({_B}.platform)"),
    ("country_code", "string", "País ISO-2 ('Desconocido' si venía ZZ)", "MEDIO", f"{_B}.conn_country"),
    ("ip_hash", "string", "SEUDÓNIMO de la IP: SHA-256(ip + sal secreta). Permite contar IPs distintas sin leerlas", "MEDIO", f"sha2({_B}.ip_addr + IP_SALT)"),
    ("reason_start", "string", "Por qué empezó", "BAJO", f"{_B}.reason_start"),
    ("reason_end", "string", "Por qué terminó", "BAJO", f"{_B}.reason_end"),
    ("shuffle", "boolean", "Aleatorio (nulo -> false)", "BAJO", f"coalesce({_B}.shuffle, false)"),
    ("skipped", "boolean", "Se saltó (nulo -> false)", "BAJO", f"coalesce({_B}.skipped, false)"),
    ("offline", "boolean", "Sin conexión (nulo -> false)", "BAJO", f"coalesce({_B}.offline, false)"),
    ("incognito_mode", "boolean", "Sesión privada (nulo -> false). Sensible", "MEDIO", f"coalesce({_B}.incognito_mode, false)"),
    ("source_type", "string", "audio o video", "NINGUNO", f"{_B}._source_type"),
    ("source_file", "string", "Archivo de origen (trazabilidad hasta el JSON)", "NINGUNO", f"{_B}._source_file"),
    ("ingested_at", "timestamp", "Momento de ingesta", "NINGUNO", f"{_B}._ingested_at"),
]

REJECTED_COLS = [
    ("play_id", "string", "Llave de la reproducción rechazada", "MEDIO", f"sha2(...) igual que en Plata"),
    ("user_id", "string", "Dueño del historial", "MEDIO", f"{_B}._user_id"),
    ("ts", "string", "Fecha original (sin convertir, para poder revisar por qué falló)", "MEDIO", f"{_B}.ts"),
    ("ms_played", "bigint", "Milisegundos originales", "BAJO", f"{_B}.ms_played"),
    ("content_id", "string", "URI de canción, episodio o capítulo", "NINGUNO", f"coalesce(track, episode, chapter URI)"),
    ("reject_reason", "string", "Motivo: ts_invalido, ms_played_invalido, sin_contenido, duplicado", "NINGUNO", "- (reglas de silver.py)"),
    ("_source_file", "string", "Archivo de origen", "NINGUNO", f"{_B}._source_file"),
    ("_ingested_at", "timestamp", "Momento de ingesta", "NINGUNO", f"{_B}._ingested_at"),
]

_S = "silver.spotify_plays"
_M = f"{_S} (solo content_type = 'track')"
_PLAYS = ("plays", "bigint", "Número de reproducciones", "NINGUNO", f"count(*) de {_M}")
_STREAMS = ("streams", "bigint", "Reproducciones de 30 s o más", "NINGUNO", f"sum(is_stream) de {_M}")
_HOURS = ("hours_listened", "double", "Horas escuchadas", "NINGUNO", f"sum(ms_played)/3.6e6 de {_M}")
_SKIP = ("skip_rate", "double", "Tasa de saltos (0 a 1)", "NINGUNO", f"avg(skipped) de {_M}")
_USER = ("user_id", "string", "Dueño del historial (seudónimo)", "MEDIO", f"{_S}.user_id")

GOLD_COLS = {
    "monthly_summary": [
        _USER,
        ("year", "int", "Año", "NINGUNO", f"{_S}.year"),
        ("month", "int", "Mes", "NINGUNO", f"{_S}.month"),
        _PLAYS, _STREAMS, _HOURS,
        ("unique_tracks", "bigint", "Canciones distintas", "NINGUNO", f"countDistinct(track_uri) de {_M}"),
        ("unique_artists", "bigint", "Artistas distintos", "NINGUNO", f"countDistinct(artist_name) de {_M}"),
        _SKIP,
        ("shuffle_share", "double", "Proporción de reproducciones en aleatorio", "NINGUNO", f"avg(shuffle) de {_M}"),
    ],
    "top_artists": [
        _USER,
        ("artist_name", "string", "Artista", "BAJO", f"{_S}.artist_name"),
        _PLAYS, _STREAMS, _HOURS,
        ("unique_tracks", "bigint", "Canciones distintas del artista", "NINGUNO", f"countDistinct(track_uri) de {_M}"),
        ("first_played", "date", "Primera vez que se escuchó", "BAJO", f"min(play_date) de {_M}"),
        ("last_played", "date", "Última vez que se escuchó", "BAJO", f"max(play_date) de {_M}"),
        _SKIP,
        ("rank", "int", "Posición por horas escuchadas (1 = más escuchado)", "NINGUNO", "row_number() por horas desc"),
    ],
    "top_tracks": [
        _USER,
        ("track_uri", "string", "URI de la canción", "NINGUNO", f"{_S}.track_uri"),
        ("track_name", "string", "Canción", "BAJO", f"{_S}.track_name"),
        ("artist_name", "string", "Artista", "BAJO", f"{_S}.artist_name"),
        _PLAYS, _STREAMS, _HOURS, _SKIP,
        ("rank", "int", "Posición por reproducciones (1 = más escuchada)", "NINGUNO", "row_number() por plays desc"),
    ],
    "hour_dow_activity": [
        _USER,
        ("day_of_week", "int", "Día de la semana (1 = lunes)", "NINGUNO", f"{_S}.day_of_week"),
        ("hour_local", "int", "Hora local", "NINGUNO", f"{_S}.hour_local"),
        _PLAYS, _HOURS, _SKIP,
    ],
    "platform_summary": [
        _USER,
        ("platform_family", "string", "Plataforma normalizada", "NINGUNO", f"{_S}.platform_family"),
        _PLAYS, _HOURS, _SKIP,
    ],
    "ml_skip_features": [
        ("play_id", "string", "Llave de la reproducción", "MEDIO", f"{_S}.play_id"),
        _USER,
        ("played_at_utc", "timestamp", "Momento de la reproducción (para partir train/test por tiempo)", "MEDIO", f"{_S}.played_at_utc"),
        ("year", "int", "Año", "NINGUNO", f"{_S}.year"),
        ("month", "int", "Mes", "NINGUNO", f"{_S}.month"),
        ("day_of_week", "int", "Día de la semana", "NINGUNO", f"{_S}.day_of_week"),
        ("hour_local", "int", "Hora local", "NINGUNO", f"{_S}.hour_local"),
        ("platform_family", "string", "Plataforma", "NINGUNO", f"{_S}.platform_family"),
        ("country_code", "string", "País", "MEDIO", f"{_S}.country_code"),
        ("content_type", "string", "Siempre 'track'", "NINGUNO", f"{_S}.content_type"),
        ("artist_name", "string", "Artista", "BAJO", f"{_S}.artist_name"),
        ("track_uri", "string", "Canción", "NINGUNO", f"{_S}.track_uri"),
        ("reason_start", "string", "Cómo empezó (se conoce ANTES de que termine: no es fuga)", "BAJO", f"{_S}.reason_start"),
        ("shuffle", "boolean", "Aleatorio", "BAJO", f"{_S}.shuffle"),
        ("offline", "boolean", "Sin conexión", "BAJO", f"{_S}.offline"),
        ("incognito_mode", "boolean", "Sesión privada", "MEDIO", f"{_S}.incognito_mode"),
        ("prev_skipped", "boolean", "¿Se saltó la reproducción anterior?", "BAJO", f"lag(skipped) de {_S}"),
        ("minutes_since_prev", "double", "Minutos desde la reproducción anterior", "BAJO", f"diferencia de played_at_utc en {_S}"),
        ("artist_plays_before", "int", "Veces que se escuchó el artista ANTES de esta reproducción", "BAJO", f"row_number() por artista - 1"),
        ("track_plays_before", "int", "Veces que se escuchó la canción ANTES", "BAJO", f"row_number() por canción - 1"),
        ("target_skipped", "int", "TARGET del modelo: 1 si se saltó", "BAJO", f"{_S}.skipped"),
    ],
}

OPS_COLS = {
    "pipeline_runs": [
        ("run_id", "string", "Corrida del pipeline", "NINGUNO", "- (orquestacion)"),
        ("stage", "string", "Etapa: bronze, silver, gold, quality, catalog, maintenance, ml_train, bi_export", "NINGUNO", "-"),
        ("status", "string", "SUCCESS o FAILED", "NINGUNO", "-"),
        ("started_at", "timestamp", "Inicio", "NINGUNO", "-"),
        ("finished_at", "timestamp", "Fin", "NINGUNO", "-"),
        ("rows_out", "bigint", "Filas escritas", "NINGUNO", "-"),
        ("detail", "string", "Error si falló", "NINGUNO", "-"),
    ],
    "quality_checks": [
        ("run_id", "string", "Corrida", "NINGUNO", "-"),
        ("layer", "string", "Capa probada: bronze, silver, gold", "NINGUNO", "-"),
        ("check_name", "string", "Nombre de la prueba", "NINGUNO", "- (gobernanza/quality.py)"),
        ("passed", "boolean", "Pasó o no", "NINGUNO", "-"),
        ("observed", "string", "Valor observado", "NINGUNO", "-"),
        ("expected", "string", "Valor esperado", "NINGUNO", "-"),
        ("checked_at", "timestamp", "Cuándo", "NINGUNO", "-"),
    ],
    "ingestion_errors": [
        ("batch_id", "string", "Lote de ingesta", "NINGUNO", "-"),
        ("source_file", "string", "Archivo que no se pudo leer", "NINGUNO", "-"),
        ("error", "string", "Causa", "NINGUNO", "-"),
        ("logged_at", "timestamp", "Cuándo", "NINGUNO", "-"),
    ],
    "ml_model_runs": [
        ("run_id", "string", "Corrida del pipeline que entrenó el modelo", "NINGUNO", "- (orquestacion)"),
        ("trained_at", "timestamp", "Cuándo terminó el entrenamiento", "NINGUNO", "-"),
        ("model_name", "string", "Modelo ganador (mayor AUC-ROC en test)", "NINGUNO", "- (ml/train.py)"),
        ("auc_roc", "double", "AUC-ROC del ganador en test", "NINGUNO", "-"),
        ("avg_precision", "double", "Average precision del ganador en test", "NINGUNO", "-"),
        ("accuracy", "double", "Exactitud del ganador en test", "NINGUNO", "-"),
        ("f1", "double", "F1 de la clase 'salta'", "NINGUNO", "-"),
        ("baseline_accuracy", "double", "Exactitud de la línea base (siempre 'no salta')", "NINGUNO", "-"),
        ("n_train", "bigint", "Filas de entrenamiento (80% más antiguo)", "NINGUNO", "-"),
        ("n_test", "bigint", "Filas de prueba (20% más reciente)", "NINGUNO", "-"),
        ("min_auc", "double", "Umbral mínimo de AUC para promover (ML_MIN_AUC)", "NINGUNO", "-"),
        ("promoted", "boolean", "Si el modelo pasó el umbral y quedó como latest en el registro", "NINGUNO", "-"),
        ("artifact_uri", "string", "Ruta del modelo y sus métricas en MinIO", "NINGUNO", "-"),
    ],
}


def _t(capa, nombre, ruta, descripcion, dueno, columnas, origen, script, particion=""):
    return {"capa": capa, "nombre": f"{capa}.{nombre}", "ruta": ruta, "descripcion": descripcion, "dueno": dueno,
            "acceso": ACCESO[capa], "columnas": columnas, "origen": origen, "script": script, "particion": particion}


_GOLD_DESC = {
    "monthly_summary": "Tendencia mensual: reproducciones, streams, horas, artistas únicos, tasa de saltos",
    "top_artists": "Ranking de artistas por horas escuchadas",
    "top_tracks": "Ranking de canciones por reproducciones",
    "hour_dow_activity": "Mapa de calor: día de la semana x hora local",
    "platform_summary": "Uso por plataforma (dispositivo)",
    "ml_skip_features": "Una fila por reproducción de música con variables para predecir si se salta (target_skipped)",
}

CATALOGO = [
    _t("bronze", "spotify_streaming", config.BRONZE_STREAMING,
       "Historial crudo de Spotify, los 23 campos tal cual + 5 columnas de auditoría. Solo se agrega (append incremental)",
       "Bernard (Ingesta)", BRONZE_COLS, ["JSON Streaming_History_*"], "ingesta/bronze.py"),
    _t("silver", "spotify_plays", config.SILVER_PLAYS,
       "Reproducciones limpias, tipadas, deduplicadas y seudonimizadas (sin IP en claro)",
       "Mario (Transformación)", SILVER_COLS, ["bronze.spotify_streaming"], "transformacion/silver.py", "year"),
    _t("silver", "spotify_plays_rejected", config.SILVER_REJECTED,
       "Filas que no pasaron la limpieza, con su motivo. Bronce = Plata + Rechazadas",
       "Mario (Transformación)", REJECTED_COLS, ["bronze.spotify_streaming"], "transformacion/silver.py"),
    *[_t("gold", k, config.GOLD[k], _GOLD_DESC[k],
         "Pablo (ML)" if k == "ml_skip_features" else "Queso (BI) / Mario", v, ["silver.spotify_plays"],
         "transformacion/gold.py") for k, v in GOLD_COLS.items()],
    _t("ops", "pipeline_runs", config.OPS_RUNS, "Bitácora de cada etapa de cada corrida", "Ceci (DevOps)",
       OPS_COLS["pipeline_runs"], [], "common/utils.py (StageRun)"),
    _t("ops", "quality_checks", config.OPS_QUALITY, "Resultado de cada prueba de calidad de cada corrida",
       "Paloma (Gobernanza)", OPS_COLS["quality_checks"],
       ["bronze.spotify_streaming", "silver.spotify_plays", "silver.spotify_plays_rejected", "gold.*"], "gobernanza/quality.py"),
    _t("ops", "ingestion_errors", config.OPS_ERRORS, "Archivos que no se pudieron leer en la ingesta, con la causa",
       "Bernard (Ingesta)", OPS_COLS["ingestion_errors"], ["JSON Streaming_History_*"], "ingesta/bronze.py"),
    _t("ops", "ml_model_runs", config.OPS_ML, "Métricas de cada entrenamiento del modelo de saltos y si se promovió",
       "Ceci (MLOps) / Pablo (ML)", OPS_COLS["ml_model_runs"], ["gold.ml_skip_features"], "orquestacion/model_ops.py"),
]

# Tablas que el propio catálogo escribe en el lake (también quedan documentadas)
OPS_CATALOG = config.lake_path("ops", "data_catalog")
OPS_LINEAGE = config.lake_path("ops", "data_lineage")

POR_NOMBRE = {t["nombre"]: t for t in CATALOGO}


def columnas_documentadas(nombre_tabla: str) -> list:
    return [c[0] for c in POR_NOMBRE[nombre_tabla]["columnas"]]


def columnas_por_pii(nivel: str) -> set:
    return {c[0] for t in CATALOGO for c in t["columnas"] if c[3] == nivel}


def linaje() -> list:
    """Aristas de linaje a nivel tabla: (origen, destino, transformación, script)."""
    trans = {
        "bronze.spotify_streaming": "lectura con esquema explícito (FAILFAST) + columnas de auditoría; carga incremental por archivo",
        "silver.spotify_plays": "tipos y zona horaria, platform_family, is_stream, IP -> ip_hash (SHA-256 con sal), deduplicación",
        "silver.spotify_plays_rejected": "filas con ts inválido, ms_played inválido, sin contenido o duplicadas (con motivo)",
        "ops.quality_checks": "pruebas automáticas de calidad (gobernanza/quality.py)",
        "ops.ingestion_errors": "archivos que fallaron al leer",
    }
    aristas = []
    for t in CATALOGO:
        for o in t["origen"]:
            tr = trans.get(t["nombre"], "agregación de solo música (content_type = 'track')" if t["capa"] == "gold" else "")
            aristas.append((o, t["nombre"], tr, t["script"]))
    aristas += [("gold.*", "consumo: tablero de BI", "lectura de las tablas de Oro", "bi/"),
                ("gold.ml_skip_features", "consumo: modelo de ML (predicción de saltos)", "entrenamiento e inferencia", "ml/")]
    return aristas


# --------------------------------------------------------------------------------------------------------------------
# Documentos (sin Spark)
# --------------------------------------------------------------------------------------------------------------------
def export_docs(destino: str = AQUI) -> None:
    filas = [(t["capa"], t["nombre"], c[0], c[1], c[3], c[2], c[4]) for t in CATALOGO for c in t["columnas"]]
    with open(os.path.join(destino, "catalogo.csv"), "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["capa", "tabla", "columna", "tipo", "pii", "descripcion", "origen_linaje"])
        w.writerows(filas)

    md = ["# Catálogo de datos (diccionario)", "",
          "> Generado desde `gobernanza/catalog.py` con `python -m gobernanza.catalog --docs`. No editar a mano: "
          "edita el diccionario en `catalog.py` y regenera. El mismo diccionario es el **contrato de esquema** que "
          "verifica `quality.py`.", "",
          "**Clasificación PII:** `ALTO` identificador directo · `MEDIO` seudónimo o cuasi-identificador · "
          "`BAJO` comportamiento a nivel fila · `NINGUNO` técnico o agregado. Detalle en [privacidad.md](privacidad.md).", "",
          "## Resumen de tablas", "",
          "| Tabla | Capa | Ruta | Columnas | PII máx. | Acceso | Dueño | Sale de |",
          "|---|---|---|---|---|---|---|---|"]
    for t in CATALOGO:
        pii = next(n for n in NIVELES_PII if n in {c[3] for c in t["columnas"]})
        md.append(f"| `{t['nombre']}` | {t['capa']} | `{t['ruta']}` | {len(t['columnas'])} | {pii} | "
                  f"{t['acceso'].split(':')[0]} | {t['dueno']} | {', '.join(t['origen']) or '-'} |")
    md += ["", f"Total: **{len(CATALOGO)} tablas** y **{len(filas)} columnas** documentadas.", ""]
    for t in CATALOGO:
        md += [f"## `{t['nombre']}`", "", t["descripcion"] + ".", "",
               f"- Ruta: `{t['ruta']}` (Delta Lake)" + (f" · particionada por `{t['particion']}`" if t["particion"] else ""),
               f"- Dueño: {t['dueno']} · Script: `{t['script']}`", f"- Acceso: {t['acceso']}", "",
               "| Columna | Tipo | PII | Descripción | Origen (linaje) |", "|---|---|---|---|---|"]
        md += [f"| `{c[0]}` | {c[1]} | {c[3]} | {c[2]} | {c[4]} |" for c in t["columnas"]]
        md.append("")
    with open(os.path.join(destino, "catalogo.md"), "w", encoding="utf-8") as f:
        f.write("\n".join(md))
    print(f"catalogo.md y catalogo.csv escritos en {destino}: {len(CATALOGO)} tablas, {len(filas)} columnas")


# --------------------------------------------------------------------------------------------------------------------
# Publicación dentro del lake (etapa "catalog" del pipeline)
# --------------------------------------------------------------------------------------------------------------------
def publish_catalog(spark, run_id: str) -> int:
    """Escribe ops.data_catalog (una fila por columna, con el tipo REAL leído del lake) y ops.data_lineage, y pone
    las propiedades de gobernanza en cada tabla Delta. Devuelve cuántas columnas quedaron catalogadas."""
    from delta.tables import DeltaTable
    from pyspark.sql.types import BooleanType, LongType, StringType, StructField, StructType, TimestampType

    from common.utils import get_logger, now_utc
    log = get_logger("catalog")

    cat_schema = StructType([StructField(n, t) for n, t in [
        ("run_id", StringType()), ("layer", StringType()), ("table_name", StringType()), ("path", StringType()),
        ("column_name", StringType()), ("data_type", StringType()), ("documented_type", StringType()),
        ("pii_level", StringType()), ("description", StringType()), ("column_lineage", StringType()),
        ("owner", StringType()), ("access", StringType()), ("table_rows", LongType()), ("delta_version", LongType()),
        ("last_operation", StringType()), ("in_lake", BooleanType()), ("documented", BooleanType()),
        ("cataloged_at", TimestampType())]])
    lin_schema = StructType([StructField(n, StringType()) for n in
                             ["run_id", "source", "target", "transformation", "script"]])

    filas, ahora = [], now_utc()
    for t in CATALOGO:
        if not DeltaTable.isDeltaTable(spark, t["ruta"]):
            log.warning("%s todavía no existe en el lake; se cataloga solo lo documentado", t["nombre"])
            reales, n, version, op = {}, None, None, None
        else:
            df = spark.read.format("delta").load(t["ruta"])
            reales = {f.name: f.dataType.simpleString() for f in df.schema.fields}
            n = df.count()
            h = DeltaTable.forPath(spark, t["ruta"]).history(1).collect()[0]
            version, op = int(h["version"]), h["operation"]
            _set_properties(spark, t, log)
        doc = {c[0]: c for c in t["columnas"]}
        for col in list(doc) + [c for c in reales if c not in doc]:  # documentadas + las que aparecieron sin documentar
            c = doc.get(col)
            filas.append((run_id, t["capa"], t["nombre"], t["ruta"], col, reales.get(col), c[1] if c else None,
                          c[3] if c else "SIN_CLASIFICAR", c[2] if c else None, c[4] if c else None, t["dueno"],
                          t["acceso"], n, version, op, col in reales, c is not None, ahora))

    spark.createDataFrame(filas, cat_schema).write.format("delta").mode("overwrite") \
        .option("overwriteSchema", "true").save(OPS_CATALOG)
    spark.createDataFrame([(run_id, *a) for a in linaje()], lin_schema).write.format("delta").mode("overwrite") \
        .option("overwriteSchema", "true").save(OPS_LINEAGE)
    sin_doc = [f"{r[2]}.{r[4]}" for r in filas if not r[16]]
    if sin_doc:
        log.warning("columnas en el lake SIN documentar en el catálogo: %s", sin_doc)
    log.info("catálogo publicado: %d columnas de %d tablas | linaje: %d aristas", len(filas), len(CATALOGO), len(linaje()))
    try:
        from gobernanza.report import build_report
        log.info("reporte de calidad y linaje: %s", build_report(spark))
    except Exception as e:  # noqa: BLE001 - el reporte es evidencia, no debe tumbar el pipeline
        log.warning("no se pudo generar el reporte: %s", str(e)[:300])
    return len(filas)


def _set_properties(spark, t: dict, log) -> None:
    """Propiedades de gobernanza en la tabla Delta (se ven con SHOW TBLPROPERTIES delta.`ruta`)."""
    pii = next(n for n in NIVELES_PII if n in {c[3] for c in t["columnas"]})
    props = {"comment": t["descripcion"], "gobernanza.capa": t["capa"], "gobernanza.dueno": t["dueno"],
             "gobernanza.pii_maximo": pii, "gobernanza.acceso": t["acceso"], "gobernanza.origen": ", ".join(t["origen"]),
             "gobernanza.script": t["script"]}
    sql_props = ", ".join(f"'{k}' = '{v.replace(chr(39), '')}'" for k, v in props.items())
    try:
        spark.sql(f"ALTER TABLE delta.`{t['ruta']}` SET TBLPROPERTIES ({sql_props})")
    except Exception as e:  # noqa: BLE001 - las propiedades son documentación: nunca deben tumbar el pipeline
        log.warning("no se pudieron poner las propiedades en %s: %s", t["nombre"], str(e)[:200])


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description="Catálogo de datos del lakehouse")
    ap.add_argument("--docs", action="store_true", help="regenera gobernanza/catalogo.md y catalogo.csv")
    args = ap.parse_args()
    if args.docs:
        export_docs()
    else:
        ap.print_help()
