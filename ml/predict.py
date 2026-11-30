"""Inferencia: predice si una canción se va a saltar usando el modelo entrenado.

Carga el artefacto guardado por `train.py` (`ml/artifacts/model.pkl`) y aplica
exactamente las mismas transformaciones de features que durante el entrenamiento.

Modos de uso
------------
1. Con un CSV de entrada (columnas crudas = las mismas que vienen del lakehouse):

       python -m ml.predict --input mis_reproducciones.csv --output predicciones.csv

2. Importando la función desde otro script / notebook:

       from ml.predict import predecir
       df_resultado = predecir(df_crudo)   # devuelve df con columnas prob_salta y pred_salta

Columnas requeridas en la entrada
----------------------------------
Las mismas que tiene la tabla `gold/ml_skip_features`, excepto `target_skipped`
(que es lo que se quiere predecir). Las columnas de identificación (play_id,
user_id, played_at_utc, etc.) se ignoran automáticamente.
"""
from __future__ import annotations

import argparse
import pathlib
import sys

import joblib
import pandas as pd

from ml.features import preparar_features

ML_DIR = pathlib.Path(__file__).parent
ARTIFACTS_DIR = ML_DIR / "artifacts"
MODEL_PATH = ARTIFACTS_DIR / "model.pkl"


def cargar_modelo() -> dict:
    """Carga el artefacto guardado por train.py."""
    if not MODEL_PATH.exists():
        raise FileNotFoundError(
            f"No se encontró el modelo en {MODEL_PATH}.\n"
            "Ejecuta primero: python -m ml.train"
        )
    return joblib.load(MODEL_PATH)


def predecir(df_crudo: pd.DataFrame) -> pd.DataFrame:
    """Aplica el modelo entrenado a un DataFrame crudo y devuelve las predicciones.

    Parámetros
    ----------
    df_crudo : DataFrame con las columnas de gold/ml_skip_features
               (sin necesidad de incluir target_skipped).

    Devuelve
    --------
    DataFrame original con dos columnas añadidas:
        - prob_salta  : probabilidad de saltar [0.0 – 1.0]
        - pred_salta  : predicción binaria (1 = salta, 0 = no salta)
    """
    artefacto = cargar_modelo()
    modelo = artefacto["model"]
    model_name = artefacto.get("model_name", "GradientBoosting")
    feature_names: list[str] = artefacto["feature_names"]

    # Transformar features igual que en entrenamiento
    X, _ = preparar_features(df_crudo)

    # Alinear columnas exactamente como las vio el modelo al entrenar
    X = X.reindex(columns=feature_names, fill_value=0)

    # Si el modelo guardado requiere scaler (Regresión Logística)
    if "scaler" in artefacto:
        X = artefacto["scaler"].transform(X)

    prob = modelo.predict_proba(X)[:, 1]
    pred = (prob >= 0.5).astype(int)

    resultado = df_crudo.copy()
    resultado["prob_salta"] = prob.round(4)
    resultado["pred_salta"] = pred

    n_salta = pred.sum()
    print(f"[predict] Modelo: {model_name}")
    print(f"[predict] Filas procesadas: {len(df_crudo):,}")
    print(f"[predict] Predicciones → salta: {n_salta:,} ({n_salta/len(df_crudo):.1%}), "
          f"no salta: {len(df_crudo)-n_salta:,}")

    return resultado


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Inferencia: predice si una canción se va a saltar")
    ap.add_argument("--input", default=None,
                    help="CSV de entrada con columnas de gold/ml_skip_features. Si no se indica, toma 10 filas de la capa Oro automáticamente.")
    ap.add_argument("--output", default="ml/predicciones.csv",
                    help="CSV de salida con prob_salta y pred_salta (default: ml/predicciones.csv)")
    ap.add_argument("--endpoint", default="http://minio:9000",
                    help="URL de MinIO si se lee de la capa Oro (default: http://minio:9000)")
    args = ap.parse_args(argv)

    try:
        if args.input:
            df = pd.read_csv(args.input)
            print(f"[predict] Leídas {len(df):,} filas de {args.input}")
        else:
            # Modo automático para exposición: lee una muestra representativa directo de la capa Oro en Delta
            print("[predict] No se proporcionó --input. Extrayendo muestra automática desde capa Oro (gold/ml_skip_features)...")
            try:
                from common.spark_session import get_spark
                spark = get_spark("ml_predict_sample")
                df = spark.read.format("delta").load("s3a://lakehouse/gold/ml_skip_features").limit(10).toPandas()
            except Exception:
                from deltalake import DeltaTable
                storage = {
                    "AWS_ENDPOINT_URL": args.endpoint,
                    "AWS_ACCESS_KEY_ID": "minioadmin",
                    "AWS_SECRET_ACCESS_KEY": "minioadmin123",
                    "AWS_ALLOW_HTTP": "true",
                    "AWS_REGION": "us-east-1",
                }
                dt = DeltaTable("s3://lakehouse/gold/ml_skip_features", storage_options=storage)
                import pyarrow.dataset as ds
                df = ds.dataset(dt.file_uris(), filesystem=dt._storage_options).to_table().to_pandas().head(10)

        resultado = predecir(df)
        resultado.to_csv(args.output, index=False)
        print(f"[predict] Predicciones guardadas en {args.output}\n")

        # Visualización elegante para terminal / presentación
        cols_presentacion = [
            c for c in ["artist_name", "platform_family", "reason_start", "shuffle", "minutes_since_prev", "prob_salta", "pred_salta"]
            if c in resultado.columns
        ]
        vista = resultado[cols_presentacion].copy()
        if "minutes_since_prev" in vista.columns:
            vista["minutes_since_prev"] = vista["minutes_since_prev"].round(1)
        vista["resultado"] = vista["pred_salta"].map({1: "⏭️  SALTA", 0: "🎧  ESCUCHA"})

        print("=" * 85)
        print("                     VISTA PREVIA DE PREDICCIONES (ML)")
        print("=" * 85)
        print(vista.to_string(index=False))
        print("=" * 85)
        return 0
    except Exception as e:  # noqa: BLE001
        print(f"[predict] ERROR: {e}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
