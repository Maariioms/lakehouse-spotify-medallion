"""Mantenimiento de Delta (el "motor de almacenamiento" del lakehouse): compactar archivos pequeños y limpiar versiones viejas.

OPTIMIZE junta archivos chicos en archivos grandes (consultas más rápidas). VACUUM borra los archivos que ya ninguna
versión necesita; se respeta la retención por defecto de 7 días para no romper el time travel.
"""
from delta.tables import DeltaTable
from pyspark.sql import SparkSession

from common import config
from common.utils import get_logger

log = get_logger("maintenance")


def tablas() -> dict:
    return {
        "bronze.spotify_streaming": config.BRONZE_STREAMING,
        "silver.spotify_plays": config.SILVER_PLAYS,
        "silver.spotify_plays_rejected": config.SILVER_REJECTED,
        **{f"gold.{k}": v for k, v in config.GOLD.items()},
    }


def run_maintenance(spark: SparkSession) -> int:
    n = 0
    for nombre, ruta in tablas().items():
        spark.sql(f"OPTIMIZE delta.`{ruta}`")
        spark.sql(f"VACUUM delta.`{ruta}`")  # retención por defecto: 168 horas
        versiones = DeltaTable.forPath(spark, ruta).history().count()
        log.info("%-32s optimizada y limpiada | versiones en el historial: %d", nombre, versiones)
        n += 1
    return n


def show_history(spark: SparkSession, ruta: str, limite: int = 5) -> None:
    """Muestra el historial de una tabla (linaje de escrituras): útil para la demo de time travel."""
    DeltaTable.forPath(spark, ruta).history(limite).select("version", "timestamp", "operation", "operationMetrics").show(truncate=False)
