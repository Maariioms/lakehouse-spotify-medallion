"""Configuración central del pipeline. Todo sale de variables de entorno (ver docker-compose.yml) con valores por defecto."""
import os

# --- MinIO (almacenamiento de objetos compatible con S3) ---
MINIO_ENDPOINT = os.environ.get("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.environ.get("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.environ.get("MINIO_SECRET_KEY", "minioadmin123")
BUCKET = os.environ.get("LAKEHOUSE_BUCKET", "lakehouse")

# --- Entrada ---
SOURCE_DIR = os.environ.get("SOURCE_DIR", "/data/raw/spotify")
USER_ID = os.environ.get("USER_ID", "mario")           # identificador del dueño del historial (para sumar más usuarios)
IP_SALT = os.environ.get("IP_SALT", "cambia-esta-sal")  # sal para seudonimizar la IP (cambiarla en el entorno real)
TIMEZONE = os.environ.get("TIMEZONE", "America/Mexico_City")

# --- Reglas de negocio ---
STREAM_MIN_MS = 30_000  # Spotify cuenta una reproducción ("stream") a partir de 30 segundos

# --- Spark ---
SPARK_DRIVER_MEMORY = os.environ.get("SPARK_DRIVER_MEMORY", "3g")
SPARK_PACKAGES = "io.delta:delta-spark_2.12:3.1.0,org.apache.hadoop:hadoop-aws:3.3.4"


def lake_path(layer: str, table: str) -> str:
    """Ruta s3a de una tabla Delta: s3a://<bucket>/<capa>/<tabla>."""
    return f"s3a://{BUCKET}/{layer}/{table}"


# --- Capa Bronce (datos crudos tal cual vienen, más columnas de auditoría) ---
BRONZE_STREAMING = lake_path("bronze", "spotify_streaming")

# --- Capa Plata (limpio, tipado, deduplicado, sin PII) ---
SILVER_PLAYS = lake_path("silver", "spotify_plays")
SILVER_REJECTED = lake_path("silver", "spotify_plays_rejected")

# --- Capa Oro (tablas listas para BI y ML) ---
GOLD = {
    "monthly_summary": lake_path("gold", "monthly_summary"),
    "top_artists": lake_path("gold", "top_artists"),
    "top_tracks": lake_path("gold", "top_tracks"),
    "hour_dow_activity": lake_path("gold", "hour_dow_activity"),
    "platform_summary": lake_path("gold", "platform_summary"),
    "ml_skip_features": lake_path("gold", "ml_skip_features"),
}

# --- Operación y gobernanza (bitácora de corridas, pruebas de calidad, errores de ingesta) ---
OPS_RUNS = lake_path("ops", "pipeline_runs")
OPS_QUALITY = lake_path("ops", "quality_checks")
OPS_ERRORS = lake_path("ops", "ingestion_errors")
OPS_ML = lake_path("ops", "ml_model_runs")  # métricas de cada entrenamiento y si el modelo se promovió

# --- MLOps: registro de modelos dentro del mismo bucket y umbral mínimo para promover un modelo ---
MODEL_REGISTRY = "models/skip_model"    # s3://<bucket>/models/skip_model/<run_id>/ y .../latest/
ML_MIN_AUC = float(os.environ.get("ML_MIN_AUC", "0.60"))
