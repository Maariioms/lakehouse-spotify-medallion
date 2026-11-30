"""El DAG se importa sin errores y tiene las etapas, dependencias, cron y reintentos esperados."""
import importlib.util
import os

import pytest

pytest.importorskip("airflow")
from orquestacion.stages import ETAPAS  # noqa: E402

DAG_FILE = os.path.join(os.path.dirname(__file__), "..", "dags", "lakehouse_spotify_dag.py")


@pytest.fixture(scope="module")
def dag():
    """Importa el archivo del DAG igual que lo hace el dag-processor: si tiene un error, la prueba falla aquí."""
    spec = importlib.util.spec_from_file_location("lakehouse_spotify_dag", DAG_FILE)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.dag


def test_dag_existe(dag) -> None:
    assert dag.dag_id == "lakehouse_spotify_medallion"


def test_tareas_y_dependencias(dag) -> None:
    orden = ETAPAS + ["health_check"]
    assert set(dag.task_ids) == set(orden)
    for upstream, downstream in zip(orden, orden[1:]):
        assert dag.get_task(downstream).upstream_task_ids == {upstream}


def test_programacion_y_reintentos(dag) -> None:
    assert dag.schedule == os.environ.get("PIPELINE_SCHEDULE", "0 3 * * *")
    assert dag.catchup is False
    assert dag.max_active_runs == 1
    for etapa in ETAPAS:
        t = dag.get_task(etapa)
        assert t.retries == 3
        assert t.retry_exponential_backoff
        assert t.on_failure_callback
    health = dag.get_task("health_check")
    assert health.trigger_rule == "all_done"
    assert health.retries == 0
