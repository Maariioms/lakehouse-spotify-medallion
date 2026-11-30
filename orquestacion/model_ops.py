"""Etapas de consumo de la capa Oro dentro del pipeline (MLOps): entrenar el modelo y exportar el tablero de BI.

ml_train  (Pablo hizo el modelo en ml/train.py; aquí se automatiza):
  1. Entrena y compara los 3 modelos de ml/train.py sobre gold/ml_skip_features (deja ml/artifacts/model.pkl y metrics.json).
  2. Compuerta de calidad del modelo: el ganador debe tener AUC-ROC >= ML_MIN_AUC (por defecto 0.60) y superar a la línea base.
  3. Registro de modelos en MinIO: s3://lakehouse/models/skip_model/<run_id>/ (siempre) y .../latest/ (solo si pasó).
  4. Bitácora de experimentos: una fila por entrenamiento en ops/ml_model_runs (métricas, umbral, promovido o no).
  Si el modelo no pasa la compuerta se lanza AssertionError: run_pipeline lo trata como error de DATOS (código 2), así
  Airflow no reintenta y manda la alerta. Con --no-strict solo queda un aviso y el modelo no se promueve.

bi_export (Queso hizo bi/export_gold.py; aquí se automatiza):
  Exporta las 5 tablas de Oro del tablero a bi/data/*.csv para que Power BI solo tenga que "Actualizar".

Ambas leen Oro con `deltalake` (sin Spark) y corren dentro del contenedor lh_spark, igual que las demás etapas.
"""
import json
import os
import subprocess
import sys
from pathlib import Path

from common import config
from common.utils import get_logger, now_utc

log = get_logger("model_ops")
REPO = Path(__file__).resolve().parent.parent
BI_EXPORT = REPO / "bi" / "export_gold.py"
BI_DATA = REPO / "bi" / "data"


class ModelQualityError(AssertionError):
    """El modelo entrenado no alcanzó el umbral: es un problema de los datos o del modelo, reintentar no lo arregla."""


def _s3():
    import boto3

    return boto3.client("s3", endpoint_url=config.MINIO_ENDPOINT, aws_access_key_id=config.MINIO_ACCESS_KEY,
                        aws_secret_access_key=config.MINIO_SECRET_KEY, region_name="us-east-1")


def _upload(files: list[Path], prefix: str) -> None:
    s3 = _s3()
    for f in files:
        s3.upload_file(str(f), config.BUCKET, f"{prefix}/{f.name}")
    log.info("modelo registrado en s3://%s/%s/", config.BUCKET, prefix)


def _log_ml_run(spark, row: dict) -> None:
    from pyspark.sql.types import (BooleanType, DoubleType, LongType, StringType, StructField, StructType,
                                   TimestampType)

    schema = StructType([
        StructField("run_id", StringType()), StructField("trained_at", TimestampType()),
        StructField("model_name", StringType()), StructField("auc_roc", DoubleType()),
        StructField("avg_precision", DoubleType()), StructField("accuracy", DoubleType()), StructField("f1", DoubleType()),
        StructField("baseline_accuracy", DoubleType()), StructField("n_train", LongType()), StructField("n_test", LongType()),
        StructField("min_auc", DoubleType()), StructField("promoted", BooleanType()), StructField("artifact_uri", StringType()),
    ])
    values = [tuple(row[f.name] for f in schema.fields)]
    spark.createDataFrame(values, schema).write.format("delta").mode("append").save(config.OPS_ML)


def run_ml_train(spark, run_id: str, strict: bool = True) -> int:
    """Entrena, valida, registra y deja bitácora. Devuelve el número de filas usadas (train + test)."""
    from ml import train as ml_train  # import diferido: scikit-learn solo se carga en esta etapa

    metrics = ml_train.train(endpoint=config.MINIO_ENDPOINT, access_key=config.MINIO_ACCESS_KEY,
                             secret_key=config.MINIO_SECRET_KEY)
    winner = metrics["winner"]
    test = metrics["models"][winner]["test"]
    baseline_acc = metrics["models"]["baseline"]["test"]["accuracy"]
    baseline_auc = metrics["models"]["baseline"]["test"]["auc_roc"]

    problemas = []
    if test["auc_roc"] < config.ML_MIN_AUC:
        problemas.append(f"AUC-ROC {test['auc_roc']:.4f} < mínimo {config.ML_MIN_AUC:.2f}")
    if test["auc_roc"] <= baseline_auc:
        problemas.append(f"AUC-ROC {test['auc_roc']:.4f} no supera a la línea base ({baseline_auc:.4f})")
    promoted = not problemas

    # Registro: cada corrida queda versionada por run_id; latest solo apunta a modelos que pasaron la compuerta
    artifacts = [ml_train.ARTIFACTS_DIR / "model.pkl", ml_train.ARTIFACTS_DIR / "metrics.json"]
    run_prefix = f"{config.MODEL_REGISTRY}/{run_id}"
    _upload(artifacts, run_prefix)
    if promoted:
        _upload(artifacts, f"{config.MODEL_REGISTRY}/latest")

    _log_ml_run(spark, {
        "run_id": run_id, "trained_at": now_utc(), "model_name": winner,
        "auc_roc": float(test["auc_roc"]), "avg_precision": float(test["avg_precision"]),
        "accuracy": float(test["accuracy"]), "f1": float(test["f1"]), "baseline_accuracy": float(baseline_acc),
        "n_train": int(metrics["n_train"]), "n_test": int(metrics["n_test"]), "min_auc": config.ML_MIN_AUC,
        "promoted": promoted, "artifact_uri": f"s3://{config.BUCKET}/{run_prefix}/",
    })
    log.info("modelo %s | AUC-ROC=%.4f | F1=%.4f | exactitud=%.4f (línea base %.4f) | promovido=%s",
             winner, test["auc_roc"], test["f1"], test["accuracy"], baseline_acc, promoted)

    if problemas:
        msg = "el modelo no pasó la compuerta de calidad: " + "; ".join(problemas)
        if strict:
            raise ModelQualityError(msg)
        log.warning("%s (strict=false: se continúa, pero no se promueve)", msg)
    return int(metrics["n_train"]) + int(metrics["n_test"])


def run_bi_export() -> int:
    """Corre bi/export_gold.py contra MinIO (desde dentro de la red de Docker). Devuelve las filas exportadas."""
    env = {**os.environ, "MINIO_ENDPOINT_HOST": config.MINIO_ENDPOINT}  # credenciales por entorno, no en la línea de comandos
    proc = subprocess.run([sys.executable, str(BI_EXPORT), "--lake", f"s3://{config.BUCKET}", "--salida", str(BI_DATA)],
                          env=env, cwd=REPO, capture_output=True, text=True)
    for line in (proc.stdout + proc.stderr).splitlines():
        log.info("[bi] %s", line)
    if proc.returncode != 0:
        raise RuntimeError(f"bi/export_gold.py terminó con código {proc.returncode}")
    filas = 0
    for csv in sorted(BI_DATA.glob("*.csv")):
        with open(csv, encoding="utf-8-sig") as f:
            filas += max(sum(1 for _ in f) - 1, 0)
    (BI_DATA / "_export.json").write_text(json.dumps({"exported_at": now_utc().isoformat(), "rows": filas}), encoding="utf-8")
    return filas
