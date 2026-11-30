"""Etapas del pipeline en orden. Sin dependencias de Spark: lo importan el CLI, el DAG de Airflow y el monitoreo."""
# ml_train y bi_export consumen Oro: van al final, cuando Oro ya pasó las pruebas de calidad y quedó compactada.
ETAPAS: list[str] = ["bronze", "silver", "gold", "quality", "catalog", "maintenance", "ml_train", "bi_export"]
