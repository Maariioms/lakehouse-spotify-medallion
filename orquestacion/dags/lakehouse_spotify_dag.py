"""DAG de Airflow 3: pipeline Medallion del Lakehouse de Spotify, de punta a punta y sin ejecuciones manuales.

    bronze -> silver -> gold -> quality -> catalog -> maintenance -> ml_train -> bi_export -> health_check

Cada etapa corre `python -m orquestacion.run_pipeline --stage <etapa>` DENTRO del contenedor de Spark (lh_spark), por el
socket de Docker. Ahí ya están Spark, Delta Lake, los JAR de S3A y los JSON de Spotify, así que Airflow no duplica nada de eso.
Todas las etapas comparten el run_id de Airflow, así que en ops/pipeline_runs una corrida del DAG queda como una sola corrida.

Política de fallos:
  - Infraestructura (código de salida 1: MinIO o Spark caídos, contenedor detenido, timeout): se reintenta con backoff exponencial.
  - Datos (código de salida 2: pruebas de calidad falladas, carpeta de origen sin JSON, modelo con AUC bajo el umbral):
    la tarea FALLA sin reintentar,
    se manda la alerta y las etapas siguientes quedan en upstream_failed (no se publica un catálogo ni se compacta un lake
    con datos malos). Para continuar aunque falle una prueba, dispara el DAG con el parámetro strict=false.
  - Bronce sin archivos nuevos NO es un fallo: registra 0 filas y el resto se reconstruye igual (todo es idempotente).
  - health_check corre siempre (trigger_rule=all_done), deja el reporte en JSON y falla si el estado es ERROR.

Todo es configurable por variables de entorno (ver infra/.env.example); nada de rutas ni credenciales en el código.
"""
import logging
import os
from datetime import timedelta
from typing import Any

import pendulum
from airflow.sdk import DAG, Param, get_current_context, task
from airflow.sdk.exceptions import AirflowFailException

from orquestacion import alerts
from orquestacion.stages import ETAPAS

log = logging.getLogger("lakehouse.dag")

SPARK_CONTAINER = os.environ.get("SPARK_CONTAINER", "lh_spark")
SCHEDULE = os.environ.get("PIPELINE_SCHEDULE", "0 3 * * *")   # todos los días a las 03:00 (hora de TIMEZONE)
TIMEZONE = os.environ.get("TIMEZONE", "America/Mexico_City")
SOURCE_DIR = os.environ.get("PIPELINE_SOURCE_DIR", "/data/raw/spotify")  # ruta DENTRO del contenedor de Spark
USER_ID = os.environ.get("PIPELINE_USER_ID", "mario")
RETRIES = int(os.environ.get("PIPELINE_RETRIES", "3"))
STAGE_TIMEOUT_MIN = int(os.environ.get("PIPELINE_STAGE_TIMEOUT_MIN", "60"))
HEALTH_REPORT_PATH = os.environ.get("HEALTH_REPORT_PATH", "/opt/airflow/logs/health/latest.json")

EXIT_DATOS = 2  # mismo código que orquestacion/run_pipeline.py

default_args: dict[str, Any] = {
    "owner": "ceci",
    "retries": RETRIES,
    "retry_delay": timedelta(minutes=1),
    "retry_exponential_backoff": True,          # 1 min, ~2 min, ~4 min...
    "max_retry_delay": timedelta(minutes=15),
    "execution_timeout": timedelta(minutes=STAGE_TIMEOUT_MIN),
    "on_failure_callback": alerts.on_failure_callback,
    "on_retry_callback": alerts.on_retry_callback,
}


def run_stage_in_spark(stage: str, run_id: str, source_dir: str, user_id: str, strict: bool) -> None:
    """Ejecuta una etapa en el contenedor de Spark y transmite su salida al log de la tarea."""
    import docker  # import diferido: el DAG se parsea rápido y sin depender de Docker

    client = docker.from_env()
    container = client.containers.get(SPARK_CONTAINER)  # NotFound -> error de infraestructura -> reintento
    if container.status != "running":
        raise RuntimeError(f"el contenedor {SPARK_CONTAINER} está en estado '{container.status}'")

    cmd = ["python", "-m", "orquestacion.run_pipeline", "--stage", stage, "--run-id", run_id,
           "--source-dir", source_dir, "--user-id", user_id]
    if not strict:
        cmd.append("--no-strict")
    log.info("docker exec %s %s", SPARK_CONTAINER, " ".join(cmd))

    exec_id = client.api.exec_create(container.id, cmd)["Id"]
    buffer = ""
    for chunk in client.api.exec_start(exec_id, stream=True):
        buffer += chunk.decode("utf-8", errors="replace")
        *lines, buffer = buffer.split("\n")
        for line in lines:
            log.info("[spark] %s", line)
    if buffer:
        log.info("[spark] %s", buffer)

    exit_code = client.api.exec_inspect(exec_id)["ExitCode"]
    if exit_code == EXIT_DATOS:
        raise AirflowFailException(f"la etapa {stage} falló por los datos (código {exit_code}); no se reintenta")
    if exit_code != 0:
        raise RuntimeError(f"la etapa {stage} terminó con código {exit_code}")
    log.info("etapa %s terminada correctamente", stage)


def make_stage_task(stage: str) -> Any:
    @task(task_id=stage, doc_md=f"Corre la etapa **{stage}** de `orquestacion/run_pipeline.py` en `{SPARK_CONTAINER}`.")
    def _stage() -> None:
        ctx = get_current_context()
        p = ctx["params"]
        run_stage_in_spark(stage, ctx["run_id"], p["source_dir"], p["user_id"], bool(p["strict"]))

    return _stage()


with DAG(
    dag_id="lakehouse_spotify_medallion",
    description="Bronce -> Plata -> Oro -> Calidad -> Catálogo -> Mantenimiento -> ML -> BI -> Salud",
    schedule=SCHEDULE,
    start_date=pendulum.datetime(2026, 11, 1, tz=TIMEZONE),
    catchup=False,
    max_active_runs=1,      # Spark corre en modo local y Delta reescribe Plata/Oro: una corrida a la vez
    default_args=default_args,
    params={
        "source_dir": Param(SOURCE_DIR, type="string", description="Carpeta de los JSON dentro del contenedor de Spark"),
        "user_id": Param(USER_ID, type="string", description="Dueño del historial"),
        "strict": Param(True, type="boolean", description="Si es false, una prueba de calidad fallida o un modelo bajo el umbral no detienen el pipeline"),
    },
    tags=["lakehouse", "spotify", "medallion", "delta", "mlops"],
    doc_md=__doc__,
) as dag:

    @task(task_id="health_check", trigger_rule="all_done", retries=0)
    def health_check() -> dict[str, Any]:
        """Reporte de salud (bitácora + almacenamiento). Corre aunque falle una etapa, para dejar evidencia."""
        from orquestacion import health_check as hc

        report = hc.build_report()
        hc.log_report(report)
        hc.write_json(report, HEALTH_REPORT_PATH)
        if report.status == hc.ERROR:
            errores = "; ".join(i["message"] for i in report.issues if i["level"] == hc.ERROR)
            raise AirflowFailException(f"estado de salud ERROR: {errores}")
        return {"status": report.status, "issues": report.issues}

    previous = None
    for etapa in ETAPAS:
        current = make_stage_task(etapa)
        if previous is not None:
            previous >> current
        previous = current
    previous >> health_check()
