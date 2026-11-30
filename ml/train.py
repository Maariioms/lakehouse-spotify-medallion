"""Entrenamiento y comparación de modelos de ML: predecir si una canción se va a saltar.

Fuente de datos : tabla Delta `gold/ml_skip_features` (capa Oro del lakehouse).
Modelos         : compara 3 modelos en orden creciente de complejidad
                    1. Línea base   — siempre predice «no salta»
                    2. Regresión Logística — modelo lineal rápido
                    3. Gradient Boosting  — modelo de árboles (ganador esperado)
                  El mejor (mayor AUC-ROC en test) se guarda como artefacto.
Sin Spark       : lee los datos con deltalake → pandas; no requiere Spark local.
Artefactos      : ml/artifacts/model.pkl    — modelo ganador serializado con joblib.
                  ml/artifacts/metrics.json — métricas de los 3 modelos + parámetros.

Uso (dentro del contenedor Spark o en local con el entorno Python del lakehouse):

    # Dentro del contenedor (MinIO corriendo):
    docker compose exec spark python -m ml.train

    # Fuera del contenedor (MinIO expuesto en localhost:9010):
    python -m ml.train --endpoint http://localhost:9010

    # Parámetros opcionales:
    python -m ml.train --corte 0.8
"""
from __future__ import annotations

import argparse
import json
import os
import pathlib
import sys
import time

import joblib
import numpy as np
import pandas as pd
from sklearn.ensemble import GradientBoostingClassifier
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import (
    accuracy_score,
    average_precision_score,
    classification_report,
    f1_score,
    precision_score,
    recall_score,
    roc_auc_score,
)
from sklearn.preprocessing import MaxAbsScaler

from ml.features import TARGET, preparar_features, split_temporal

# ---------------------------------------------------------------------------
# Rutas de artefactos (relativas al paquete ml/)
# ---------------------------------------------------------------------------
ML_DIR = pathlib.Path(__file__).parent
ARTIFACTS_DIR = ML_DIR / "artifacts"


def _leer_datos(endpoint: str, access_key: str, secret_key: str) -> pd.DataFrame:
    """Lee ml_skip_features desde MinIO usando deltalake (sin Spark)."""
    try:
        from deltalake import DeltaTable
    except ImportError as e:
        raise ImportError(
            "Instala 'deltalake': pip install deltalake  (o usa requirements-ml.txt)"
        ) from e

    storage = {
        "AWS_ENDPOINT_URL": endpoint,
        "AWS_ACCESS_KEY_ID": access_key,
        "AWS_SECRET_ACCESS_KEY": secret_key,
        "AWS_ALLOW_HTTP": "true",
        "AWS_REGION": "us-east-1",
    }
    tabla = "s3://lakehouse/gold/ml_skip_features"
    print(f"[train] Leyendo {tabla} desde {endpoint} ...")
    t0 = time.time()
    try:
        # Intentar primero con Spark si estamos dentro del contenedor
        from common.spark_session import get_spark
        spark = get_spark("ml_train")
        df = spark.read.format("delta").load("s3a://lakehouse/gold/ml_skip_features").toPandas()
    except Exception as e:
        print(f"[train] Spark no disponible ({e}), intentando con deltalake...")
        try:
            from deltalake import DeltaTable
            dt = DeltaTable(tabla, storage_options=storage)
            # datafusion o rust engine
            try:
                import pyarrow.interchange as pai
                df = dt.to_pandas()
            except Exception:
                import pyarrow.dataset as ds
                df = ds.dataset(dt.file_uris(), filesystem=dt._storage_options).to_table().to_pandas()
        except ImportError as err:
            raise ImportError(
                "Instala 'deltalake': pip install deltalake  (o usa requirements-ml.txt)"
            ) from err
    print(f"[train] {len(df):,} filas leídas en {time.time() - t0:.1f}s")
    return df


def _metricas(y_true: pd.Series, y_pred: np.ndarray, y_proba: np.ndarray, nombre: str) -> dict:
    """Calcula y muestra un bloque de métricas para un modelo."""
    auc = roc_auc_score(y_true, y_proba)
    ap = average_precision_score(y_true, y_proba)
    acc = accuracy_score(y_true, y_pred)
    prec = precision_score(y_true, y_pred, zero_division=0)
    rec = recall_score(y_true, y_pred, zero_division=0)
    f1 = f1_score(y_true, y_pred, zero_division=0)

    print(f"\n{'='*60}")
    print(f"  Métricas — {nombre}")
    print(f"{'='*60}")
    print(f"  AUC-ROC          : {auc:.4f}")
    print(f"  Avg Precision    : {ap:.4f}")
    print(f"  Accuracy         : {acc:.4f}")
    print(f"  Precisión (pos)  : {prec:.4f}")
    print(f"  Recall    (pos)  : {rec:.4f}")
    print(f"  F1-score  (pos)  : {f1:.4f}")
    print(f"\nReporte detallado:\n{classification_report(y_true, y_pred, target_names=['no_salta', 'salta'])}")

    return dict(auc_roc=round(auc, 4), avg_precision=round(ap, 4),
                accuracy=round(acc, 4), precision=round(prec, 4),
                recall=round(rec, 4), f1=round(f1, 4))


def train(
    endpoint: str = "http://minio:9000",
    access_key: str = "minioadmin",
    secret_key: str = "minioadmin123",
    corte: float = 0.80,
    random_state: int = 42,
) -> dict:
    """Función principal: entrena 3 modelos, compara métricas y guarda el mejor.

    Modelos comparados (en orden de complejidad)
    --------------------------------------------
    1. Línea base          — siempre predice «no salta» (benchmark trivial).
    2. Regresión Logística — modelo lineal, rápido e interpretable.
    3. Gradient Boosting   — modelo de árboles potenciados (GBM).

    El modelo con mayor AUC-ROC en test se guarda como artefacto.

    Parámetros
    ----------
    endpoint : URL de MinIO (dentro: http://minio:9000; fuera: http://localhost:9010).
    corte    : Fracción temporal para train/test (0.80 → 80 % más antiguo es train).
    """
    # 1. Leer datos ----------------------------------------------------------
    df_raw = _leer_datos(endpoint, access_key, secret_key)

    # Filtrar solo registros donde el tracking de 'skipped' esté activo en Spotify
    # (Spotify no registraba el booleano 'skipped' antes de octubre de 2022 en este historial)
    if (df_raw[TARGET] == 1).sum() > 0:
        fecha_primer_salto = df_raw.loc[df_raw[TARGET] == 1, "played_at_utc"].min()
        filas_antes = len(df_raw)
        df_raw = df_raw[df_raw["played_at_utc"] >= fecha_primer_salto].copy()
        print(f"[train] Filtrado temporal de calidad: usando {len(df_raw):,} de {filas_antes:,} filas "
              f"(desde {fecha_primer_salto}, cuando Spotify empezó a registrar 'skipped')")

    # 2. Split temporal (siempre antes de cualquier transformación) ----------
    print(f"\n[train] Split temporal {corte:.0%} train / {1-corte:.0%} test …")
    df_train_raw, df_test_raw = split_temporal(df_raw, corte=corte)
    print(f"[train]   Train : {len(df_train_raw):>7,} filas  "
          f"({df_train_raw['played_at_utc'].min()} → {df_train_raw['played_at_utc'].max()})")
    print(f"[train]   Test  : {len(df_test_raw):>7,} filas  "
          f"({df_test_raw['played_at_utc'].min()} → {df_test_raw['played_at_utc'].max()})")

    # 3. Feature engineering -------------------------------------------------
    X_train, y_train = preparar_features(df_train_raw)
    X_test, y_test = preparar_features(df_test_raw)

    # Alinear columnas: test puede tener menos categorías que train
    X_test = X_test.reindex(columns=X_train.columns, fill_value=0)
    print(f"[train] Features: {X_train.shape[1]} columnas después de one-hot encoding")

    feature_names = list(X_train.columns)

    # Escalar para Regresión Logística (GBM no lo necesita)
    scaler = MaxAbsScaler()
    X_train_sc = scaler.fit_transform(X_train)
    X_test_sc = scaler.transform(X_test)

    # ===========================================================================
    # 4. MODELO 1 — Línea base (siempre predice «no salta»)
    # ===========================================================================
    tasa_positiva = float(y_train.mean())
    pred_base = np.zeros(len(y_test), dtype=int)
    proba_base = np.full(len(y_test), tasa_positiva)   # probabilidad constante = tasa de saltos
    acc_base = accuracy_score(y_test, pred_base)
    print(f"\n[train] ══ MODELO 1: Línea base (predice siempre «no salta») ══")
    print(f"[train]   Tasa de saltos en train : {tasa_positiva:.1%}")
    print(f"[train]   Accuracy               : {acc_base:.4f}")
    metricas_base = dict(
        auc_roc=round(roc_auc_score(y_test, proba_base), 4),
        avg_precision=round(average_precision_score(y_test, proba_base), 4),
        accuracy=round(acc_base, 4),
        precision=0.0,
        recall=0.0,
        f1=0.0,
    )

    # ===========================================================================
    # 5. MODELO 2 — Regresión Logística
    # ===========================================================================
    print(f"\n[train] ══ MODELO 2: Regresión Logística ══")
    t0 = time.time()
    lr = LogisticRegression(max_iter=500, solver="saga", random_state=random_state, n_jobs=-1)
    lr.fit(X_train_sc, y_train)
    print(f"[train]   Entrenado en {time.time() - t0:.1f}s")
    metricas_lr = _metricas(
        y_test, lr.predict(X_test_sc), lr.predict_proba(X_test_sc)[:, 1],
        "TEST — Regresión Logística",
    )

    # ===========================================================================
    # 6. MODELO 3 — Gradient Boosting
    # ===========================================================================
    print(f"\n[train] ══ MODELO 3: Gradient Boosting ══")
    t0 = time.time()
    gbm = GradientBoostingClassifier(
        n_estimators=200,
        max_depth=5,
        learning_rate=0.1,
        subsample=0.8,
        random_state=random_state,
        n_iter_no_change=10,
        validation_fraction=0.1,
        tol=1e-4,
    )
    gbm.fit(X_train, y_train)
    print(f"[train]   Entrenado en {time.time() - t0:.1f}s (n_iter={gbm.n_estimators_})")
    metricas_gbm = _metricas(
        y_test, gbm.predict(X_test), gbm.predict_proba(X_test)[:, 1],
        "TEST — Gradient Boosting",
    )

    # Importancia de variables del GBM (top 10) --------------------------------
    importancias = pd.Series(gbm.feature_importances_, index=feature_names)
    top10 = importancias.nlargest(10)
    print("\n[train] Top 10 variables más importantes (GBM):")
    for feat, imp in top10.items():
        bar = "█" * int(imp * 200)
        print(f"  {feat:<45s} {imp:.4f}  {bar}")

    # ===========================================================================
    # 7. Tabla comparativa
    # ===========================================================================
    print(f"\n{'='*70}")
    print(f"  Comparación de modelos en TEST")
    print(f"{'='*70}")
    print(f"  {'Métrica':30s} {'Línea base':>12s} {'Log. Reg.':>12s} {'GBM':>12s}")
    print(f"  {'-'*66}")
    for metrica in ("accuracy", "auc_roc", "f1", "recall", "precision"):
        v_base = metricas_base.get(metrica, 0.0)
        v_lr   = metricas_lr[metrica]
        v_gbm  = metricas_gbm[metrica]
        print(f"  {metrica:30s} {v_base:>12.4f} {v_lr:>12.4f} {v_gbm:>12.4f}")
    print(f"{'='*70}")

    # ===========================================================================
    # 8. Elegir y guardar el mejor modelo
    # ===========================================================================
    candidatos = {
        "LogisticRegression": (lr, metricas_lr, {"type": "LogisticRegression", "max_iter": 500}),
        "GradientBoosting":   (gbm, metricas_gbm, {
            "type": "GradientBoostingClassifier",
            "n_estimators": gbm.n_estimators_,
            "max_depth": 5,
            "learning_rate": 0.1,
            "subsample": 0.8,
        }),
    }
    mejor_nombre = max(candidatos, key=lambda k: candidatos[k][1]["auc_roc"])
    mejor_modelo, metricas_mejor, params_mejor = candidatos[mejor_nombre]

    print(f"\n[train] ✓ Modelo ganador: {mejor_nombre} "
          f"(AUC-ROC={metricas_mejor['auc_roc']:.4f})")

    ARTIFACTS_DIR.mkdir(parents=True, exist_ok=True)
    model_path = ARTIFACTS_DIR / "model.pkl"
    artefacto = {
        "model": mejor_modelo,
        "model_name": mejor_nombre,
        "feature_names": feature_names,
    }
    # Si el ganador es LogisticRegression, también guardamos el scaler
    if mejor_nombre == "LogisticRegression":
        artefacto["scaler"] = scaler
    joblib.dump(artefacto, model_path)
    print(f"[train] Modelo guardado en {model_path}")

    metrics_payload = {
        "split_corte": corte,
        "n_train": len(df_train_raw),
        "n_test": len(df_test_raw),
        "winner": mejor_nombre,
        "models": {
            "baseline":          {"params": {"type": "Baseline"}, "test": metricas_base},
            "LogisticRegression": {"params": {"type": "LogisticRegression", "max_iter": 500}, "test": metricas_lr},
            "GradientBoosting":  {"params": params_mejor, "test": metricas_gbm},
        },
        "top_features_gbm": top10.round(4).to_dict(),
    }
    metrics_path = ARTIFACTS_DIR / "metrics.json"
    metrics_path.write_text(json.dumps(metrics_payload, indent=2, default=str), encoding="utf-8")
    print(f"[train] Métricas guardadas en {metrics_path}")

    return metrics_payload


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Entrena y compara modelos de salto de canción")
    ap.add_argument("--endpoint", default=os.environ.get("MINIO_ENDPOINT", "http://minio:9000"))
    ap.add_argument("--access-key", default=os.environ.get("MINIO_ACCESS_KEY", "minioadmin"))
    ap.add_argument("--secret-key", default=os.environ.get("MINIO_SECRET_KEY", "minioadmin123"))
    ap.add_argument("--corte", type=float, default=0.80,
                    help="Fracción temporal para train (0.80 = 80%% más antiguo)")
    args = ap.parse_args(argv)

    try:
        train(
            endpoint=args.endpoint,
            access_key=args.access_key,
            secret_key=args.secret_key,
            corte=args.corte,
        )
        return 0
    except Exception as e:  # noqa: BLE001
        print(f"[train] ERROR: {e}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())

