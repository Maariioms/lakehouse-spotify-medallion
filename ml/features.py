"""Preparación de features: codificación, imputación y split temporal.

Esta lógica es compartida por train.py e infer.py para garantizar que ambos
apliquen exactamente la misma transformación a los datos.

El split es SIEMPRE temporal (entrenar con lo antiguo, evaluar con lo reciente)
para evitar fuga de información hacia el futuro.
"""
from __future__ import annotations

import pandas as pd

# ---------------------------------------------------------------------------
# Columnas
# ---------------------------------------------------------------------------
# Features categóricas con cardinalidad razonable (se usa one-hot encoding).
# artist_name y track_uri se excluyen: alta cardinalidad, no aportan
# generalización y dispararían la dimensionalidad.
CAT_COLS = ["platform_family", "country_code", "reason_start"]

# Features numéricas/booleanas (booleanos se tratan como 0/1 directamente).
NUM_COLS = [
    "year", "month", "day_of_week", "hour_local",
    "shuffle", "offline", "incognito_mode",
    "prev_skipped", "minutes_since_prev",
    "artist_plays_before", "track_plays_before",
]

TARGET = "target_skipped"

# Columnas que se descartan antes del preprocesamiento (identificadores / riesgo de fuga).
DROP_COLS = ["play_id", "user_id", "played_at_utc", "content_type", "artist_name", "track_uri"]


def preparar_features(df: pd.DataFrame) -> tuple[pd.DataFrame, pd.Series | None]:
    """Recibe un DataFrame crudo (como viene de la capa Oro) y devuelve (X, y).

    - y es None si el target no está presente (modo inferencia).
    - Imputa nulos: numéricas con 0 (la primera reproducción no tiene 'anterior'),
      categóricas con 'Desconocido'.
    - Convierte booleanos de Spark (pueden llegar como Python bool o como entero).
    - Aplica one-hot encoding a las columnas categóricas.
    """
    df = df.copy()

    # Separar target
    y: pd.Series | None = None
    if TARGET in df.columns:
        y = df[TARGET].astype(int)
        df = df.drop(columns=[TARGET])

    # Descartar columnas de identificación
    df = df.drop(columns=[c for c in DROP_COLS if c in df.columns])

    # Imputación de nulos
    for col in NUM_COLS:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0)

    for col in CAT_COLS:
        if col in df.columns:
            df[col] = df[col].fillna("Desconocido").astype(str)

    # One-hot encoding (drop_first para evitar multicolinealidad perfecta)
    df = pd.get_dummies(df, columns=[c for c in CAT_COLS if c in df.columns], drop_first=False)

    # Garantizar que todas las columnas numéricas sean numéricas
    for col in NUM_COLS:
        if col in df.columns:
            df[col] = df[col].astype(float)

    return df, y


def split_temporal(df: pd.DataFrame, corte: float = 0.8) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Divide df (ya ordenado por tiempo) en train/test según proporción temporal.

    Parámetros
    ----------
    df : DataFrame con columna 'played_at_utc' para ordenar.
    corte : fracción del tiempo para entrenamiento (default 0.80 → 80 % train).
    """
    df_sorted = df.sort_values("played_at_utc").reset_index(drop=True)
    n_train = int(len(df_sorted) * corte)
    return df_sorted.iloc[:n_train], df_sorted.iloc[n_train:]

