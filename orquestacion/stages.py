"""Etapas del pipeline en orden. Sin dependencias de Spark: lo importan el CLI, el DAG de Airflow y el monitoreo."""
ETAPAS: list[str] = ["bronze", "silver", "gold", "quality", "catalog", "maintenance"]
