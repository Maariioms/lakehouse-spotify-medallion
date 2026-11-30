"""Orquestador del pipeline Bronce -> Plata -> Oro -> Calidad -> Catálogo -> Mantenimiento -> Modelo de ML -> Export BI.

Uso (dentro del contenedor):
    python -m orquestacion.run_pipeline                      # todo: bronze ... maintenance, ml_train, bi_export
    python -m orquestacion.run_pipeline --stage silver       # solo una etapa
    python -m orquestacion.run_pipeline --user-id ana --source-dir /data/raw/spotify_ana   # otro usuario

Cada etapa es una función independiente (bronze.ingest_bronze, silver.build_silver, gold.build_gold,
quality.run_quality_checks, maintenance.run_maintenance), así que Airflow, Dagster o Prefect pueden llamarlas como tareas.
Códigos de salida (Airflow los usa para decidir si reintenta):
    0 = todo bien
    1 = falla de infraestructura o de código (MinIO/Spark caídos, bug...): vale la pena reintentar
    2 = falla por DATOS (pruebas de calidad falladas, carpeta de origen sin JSON, modelo bajo el umbral de AUC):
        reintentar no lo arregla
"""
import argparse
import sys

from common import config
from common.spark_session import get_spark
from common.utils import StageRun, ensure_bucket, get_logger, new_id
from gobernanza import catalog, quality
from ingesta import bronze
from orquestacion.stages import ETAPAS
from transformacion import gold, maintenance, silver

log = get_logger("pipeline")
EXIT_OK, EXIT_FALLA, EXIT_DATOS = 0, 1, 2


def es_error_de_datos(etapa: str, e: Exception) -> bool:
    """Errores que dependen de los datos y no de la infraestructura: reintentar no los arregla."""
    return ((etapa in ("quality", "ml_train") and isinstance(e, AssertionError))
            or (etapa == "bronze" and isinstance(e, FileNotFoundError)))


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Pipeline Lakehouse de Spotify (Medallion sobre Delta Lake + MinIO)")
    ap.add_argument("--stage", default="all", choices=["all"] + ETAPAS)
    ap.add_argument("--source-dir", default=config.SOURCE_DIR, help="carpeta con los Streaming_History_*.json")
    ap.add_argument("--user-id", default=config.USER_ID, help="identificador del dueño del historial")
    ap.add_argument("--no-strict", action="store_true", help="las pruebas de calidad falladas (y un modelo bajo el umbral) no detienen el pipeline")
    ap.add_argument("--run-id", default=None, help="id de corrida compartido entre etapas (Airflow pasa el suyo)")
    args = ap.parse_args(argv)

    etapas = ETAPAS if args.stage == "all" else [args.stage]
    run_id = args.run_id or new_id()
    log.info("run_id=%s | etapas=%s | usuario=%s | origen=%s", run_id, etapas, args.user_id, args.source_dir)

    ensure_bucket()
    spark = get_spark()
    etapa = etapas[0]
    try:
        for etapa in etapas:
            with StageRun(spark, run_id, etapa) as run:
                if etapa == "bronze":
                    run.rows_out = bronze.ingest_bronze(spark, args.source_dir, args.user_id)
                elif etapa == "silver":
                    run.rows_out = silver.build_silver(spark)
                elif etapa == "gold":
                    run.rows_out = sum(gold.build_gold(spark).values())
                elif etapa == "quality":
                    run.rows_out = len(quality.run_quality_checks(spark, run_id, strict=not args.no_strict))
                elif etapa == "catalog":
                    run.rows_out = catalog.publish_catalog(spark, run_id)
                elif etapa == "maintenance":
                    run.rows_out = maintenance.run_maintenance(spark)
                elif etapa == "ml_train":
                    from orquestacion import model_ops  # import diferido: scikit-learn y deltalake solo aquí
                    run.rows_out = model_ops.run_ml_train(spark, run_id, strict=not args.no_strict)
                elif etapa == "bi_export":
                    from orquestacion import model_ops
                    run.rows_out = model_ops.run_bi_export()
    except Exception as e:  # noqa: BLE001 - StageRun ya dejó la etapa como FAILED en la bitácora
        if es_error_de_datos(etapa, e):
            log.error("el pipeline se detuvo por los DATOS en la etapa %s: %s", etapa, e)
            return EXIT_DATOS
        log.error("el pipeline se detuvo en la etapa %s: %s", etapa, e)
        return EXIT_FALLA
    finally:
        spark.stop()
    log.info("pipeline terminado correctamente (run %s)", run_id)
    return EXIT_OK


if __name__ == "__main__":
    sys.exit(main())
