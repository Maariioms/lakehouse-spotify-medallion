"""Capa BRONCE: los JSON de Spotify tal cual vienen, con esquema explícito y columnas de auditoría.

- Incremental: solo carga archivos que todavía no están en Bronce (se reconoce por _source_file), así que correrlo dos
  veces no duplica nada.
- Manejo de errores por archivo: si un archivo está dañado o vacío se registra en ops.ingestion_errors y se sigue con
  los demás (no se cae toda la ingesta por un archivo).
- Bronce conserva TODO el dato original (incluida la IP). Por eso su acceso se restringe; la anonimización ocurre en Plata.
"""
import glob
import os
import re
from functools import reduce

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType, TimestampType

from common import config
from common.utils import get_logger, new_id, now_utc
from ingesta.schemas import RAW_SCHEMA

log = get_logger("bronze")

ERRORS_SCHEMA = StructType([
    StructField("batch_id", StringType()), StructField("source_file", StringType()),
    StructField("error", StringType()), StructField("logged_at", TimestampType()),
])


def list_source_files(source_dir: str) -> list:
    return sorted(glob.glob(os.path.join(source_dir, "Streaming_History_*.json")))


def source_type(path: str) -> str:
    """Los archivos Streaming_History_Video_* son de video; los Streaming_History_Audio_* de audio."""
    return "video" if "Video" in os.path.basename(path) else "audio"


def already_ingested(spark: SparkSession) -> set:
    if not DeltaTable.isDeltaTable(spark, config.BRONZE_STREAMING):
        return set()
    return {r[0] for r in spark.read.format("delta").load(config.BRONZE_STREAMING).select("_source_file").distinct().collect()}


def _causa(error: Exception) -> str:
    """Las excepciones de Spark llegan envueltas en texto de Java; se conserva la causa real (líneas 'Caused by')."""
    texto = str(error)
    causas = re.findall(r"Caused by: ([^\n]{1,200})", texto)
    causas += re.findall(r"(Malformed records are detected[^\n]{0,80}|JsonParseException[^\n]{0,160}|Unexpected end-of-input[^\n]{0,100})", texto)
    if causas:
        return " | ".join(dict.fromkeys(c.strip() for c in causas))[:600]
    return texto.strip().splitlines()[0][:300] if texto.strip() else repr(error)


def _log_error(spark: SparkSession, batch_id: str, path: str, error: Exception) -> None:
    row = [(batch_id, os.path.basename(path), _causa(error)[:1500], now_utc())]
    spark.createDataFrame(row, ERRORS_SCHEMA).write.format("delta").mode("append").save(config.OPS_ERRORS)


def read_raw_file(spark: SparkSession, path: str, user_id: str, batch_id: str) -> DataFrame:
    """Lee un JSON con el esquema declarado. FAILFAST: un JSON roto o un tipo inesperado lanza excepción."""
    df = (
        spark.read.schema(RAW_SCHEMA).option("multiLine", True).option("mode", "FAILFAST").json(path)
        .withColumn("_source_file", F.lit(os.path.basename(path)))
        .withColumn("_source_type", F.lit(source_type(path)))
        .withColumn("_user_id", F.lit(user_id))
        .withColumn("_batch_id", F.lit(batch_id))
        .withColumn("_ingested_at", F.lit(now_utc()).cast("timestamp"))
    )
    return df


def ingest_bronze(spark: SparkSession, source_dir: str = config.SOURCE_DIR, user_id: str = config.USER_ID) -> int:
    """Carga los archivos nuevos a Bronce. Devuelve cuántas filas escribió en esta corrida."""
    batch_id = new_id()
    todos = list_source_files(source_dir)
    if not todos:
        raise FileNotFoundError(f"No hay archivos Streaming_History_*.json en {source_dir}")
    ya = already_ingested(spark)
    nuevos = [p for p in todos if os.path.basename(p) not in ya]
    log.info("archivos en origen: %d | ya en Bronce: %d | nuevos: %d", len(todos), len(ya), len(nuevos))
    if not nuevos:
        log.info("Bronce al día, no hay nada que cargar")
        return 0

    dfs, esperadas = [], 0
    for path in nuevos:
        try:
            df = read_raw_file(spark, path, user_id, batch_id)
            n = df.count()  # fuerza la lectura: aquí salta el error si el archivo está dañado
            if n == 0:
                raise ValueError("archivo sin registros")
            dfs.append(df)
            esperadas += n
            log.info("  ok  %-40s %7d filas", os.path.basename(path), n)
        except Exception as e:  # noqa: BLE001 - se registra y se continúa con el siguiente archivo
            log.error("  ERROR %s: %s", os.path.basename(path), _causa(e)[:200])
            _log_error(spark, batch_id, path, e)

    if not dfs:
        raise RuntimeError("Ningún archivo nuevo se pudo leer; revisa ops.ingestion_errors")

    union = reduce(lambda a, b: a.unionByName(b), dfs)
    union.write.format("delta").mode("append").save(config.BRONZE_STREAMING)

    # Conciliación: lo que se leyó debe ser exactamente lo que quedó escrito en esta corrida
    escritas = spark.read.format("delta").load(config.BRONZE_STREAMING).filter(F.col("_batch_id") == batch_id).count()
    if escritas != esperadas:
        raise RuntimeError(f"Conciliación fallida en Bronce: se leyeron {esperadas} y se escribieron {escritas}")
    log.info("Bronce: %d filas escritas (lote %s), conciliación OK", escritas, batch_id)
    return escritas
