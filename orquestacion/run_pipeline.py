"""Orquestador del pipeline Bronce -> Plata -> Oro -> Calidad (-> Mantenimiento).

Uso (dentro del contenedor):
    python -m orquestacion.run_pipeline                      # todo: bronze, silver, gold, quality, maintenance
    python -m orquestacion.run_pipeline --stage silver       # solo una etapa
    python -m orquestacion.run_pipeline --user-id ana --source-dir /data/raw/spotify_ana   # otro usuario

Cada etapa es una función independiente (bronze.ingest_bronze, silver.build_silver, gold.build_gold,
quality.run_quality_checks, maintenance.run_maintenance), así que Airflow, Dagster o Prefect pueden llamarlas como tareas.
Código de salida: 0 = todo bien; 1 = falló alguna etapa (el orquestador lo usa para reintentar o avisar).
"""
import argparse
import sys

from common import config
from common.spark_session import get_spark
from common.utils import StageRun, ensure_bucket, get_logger, new_id
from gobernanza import catalog, quality
from ingesta import bronze
from transformacion import gold, maintenance, silver

log = get_logger("pipeline")
ETAPAS = ["bronze", "silver", "gold", "quality", "catalog", "maintenance"]

def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description="Pipeline Lakehouse de Spotify (Medallion sobre Delta Lake + MinIO)")
    ap.add_argument("--stage", default="all", choices=["all"] + ETAPAS)
    ap.add_argument("--source-dir", default=config.SOURCE_DIR, help="carpeta con los Streaming_History_*.json")
    ap.add_argument("--user-id", default=config.USER_ID, help="identificador del dueño del historial")
    ap.add_argument("--no-strict", action="store_true", help="las pruebas de calidad falladas no detienen el pipeline")
    args = ap.parse_args(argv)

    etapas = ETAPAS if args.stage == "all" else [args.stage]
    run_id = new_id()
    log.info("run_id=%s | etapas=%s | usuario=%s | origen=%s", run_id, etapas, args.user_id, args.source_dir)

    ensure_bucket()
    spark = get_spark()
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
    except Exception as e:  # noqa: BLE001 - StageRun ya dejó la etapa como FAILED en la bitácora
        log.error("el pipeline se detuvo: %s", e)
        return 1
    finally:
        spark.stop()
    log.info("pipeline terminado correctamente (run %s)", run_id)
    return 0


if __name__ == "__main__":
    sys.exit(main())
