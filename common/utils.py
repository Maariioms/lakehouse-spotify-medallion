"""Utilidades comunes: logging, bucket de MinIO y bitácora de corridas (tabla Delta ops.pipeline_runs)."""
import logging
import time
import uuid
from datetime import datetime, timezone

import boto3
from botocore.client import Config
from botocore.exceptions import ClientError, EndpointConnectionError
from pyspark.sql import SparkSession
from pyspark.sql.types import LongType, StringType, StructField, StructType, TimestampType

from common import config


def get_logger(name: str) -> logging.Logger:
    logger = logging.getLogger(name)
    if not logger.handlers:
        handler = logging.StreamHandler()
        handler.setFormatter(logging.Formatter("%(asctime)s | %(levelname)-7s | %(name)s | %(message)s", "%H:%M:%S"))
        logger.addHandler(handler)
        logger.setLevel(logging.INFO)
    return logger


log = get_logger("utils")


def now_utc() -> datetime:
    return datetime.now(timezone.utc).replace(tzinfo=None)


def new_id() -> str:
    return uuid.uuid4().hex[:12]


def ensure_bucket(retries: int = 10, wait_s: int = 3) -> None:
    """Crea el bucket del lakehouse si no existe. Reintenta porque MinIO tarda unos segundos en arrancar."""
    s3 = boto3.client(
        "s3", endpoint_url=config.MINIO_ENDPOINT, aws_access_key_id=config.MINIO_ACCESS_KEY,
        aws_secret_access_key=config.MINIO_SECRET_KEY, config=Config(signature_version="s3v4"), region_name="us-east-1",
    )
    for intento in range(1, retries + 1):
        try:
            try:
                s3.head_bucket(Bucket=config.BUCKET)
                log.info("bucket '%s' ya existe", config.BUCKET)
            except ClientError:
                s3.create_bucket(Bucket=config.BUCKET)
                log.info("bucket '%s' creado", config.BUCKET)
            return
        except (EndpointConnectionError, ClientError) as e:
            log.warning("MinIO no responde (intento %d/%d): %s", intento, retries, e)
            time.sleep(wait_s)
    raise RuntimeError(f"No se pudo conectar a MinIO en {config.MINIO_ENDPOINT}")


RUNS_SCHEMA = StructType([
    StructField("run_id", StringType()), StructField("stage", StringType()), StructField("status", StringType()),
    StructField("started_at", TimestampType()), StructField("finished_at", TimestampType()),
    StructField("rows_out", LongType()), StructField("detail", StringType()),
])


class StageRun:
    """Context manager: registra en ops.pipeline_runs cuándo empezó una etapa, cómo terminó y cuántas filas escribió.

        with StageRun(spark, run_id, "bronze") as run:
            run.rows_out = ingest_bronze(...)
    Si la etapa lanza una excepción queda registrada como FAILED y la excepción se vuelve a lanzar.
    """

    def __init__(self, spark: SparkSession, run_id: str, stage: str):
        self.spark, self.run_id, self.stage = spark, run_id, stage
        self.rows_out, self.detail, self.started = None, "", None

    def __enter__(self):
        self.started = now_utc()
        log.info("== etapa %s: inicio (run %s)", self.stage, self.run_id)
        return self

    def __exit__(self, exc_type, exc, tb):
        status = "FAILED" if exc_type else "SUCCESS"
        detail = f"{exc_type.__name__}: {exc}" if exc_type else self.detail
        row = [(self.run_id, self.stage, status, self.started, now_utc(), self.rows_out, detail[:2000])]
        try:
            self.spark.createDataFrame(row, RUNS_SCHEMA).write.format("delta").mode("append").save(config.OPS_RUNS)
        except Exception as e:  # la bitácora nunca debe tapar el error real de la etapa
            log.error("no se pudo escribir la bitácora: %s", e)
        log.info("== etapa %s: %s (%s filas)", self.stage, status, self.rows_out)
        return False  # no suprime la excepción
