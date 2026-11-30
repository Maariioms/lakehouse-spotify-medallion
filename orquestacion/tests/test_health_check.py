"""Reporte de salud contra un lake de juguete en una carpeta local (sin MinIO ni Spark)."""
from datetime import datetime, timedelta, timezone

import pytest

pa = pytest.importorskip("pyarrow")
deltalake = pytest.importorskip("deltalake")

from common import config  # noqa: E402
from orquestacion import health_check as hc  # noqa: E402
from orquestacion.stages import ETAPAS  # noqa: E402


def _write(root, rel: str, table) -> None:
    deltalake.write_deltalake(f"{root}/{rel}", table, mode="overwrite")


def _runs(status_por_etapa: dict[str, str], hace_horas: float = 1) -> "pa.Table":
    inicio = datetime.now(timezone.utc) - timedelta(hours=hace_horas)
    filas = []
    for i, etapa in enumerate(ETAPAS):
        if etapa not in status_por_etapa:
            continue
        ini = inicio + timedelta(minutes=i)
        filas.append({"run_id": "r1", "stage": etapa, "status": status_por_etapa[etapa], "started_at": ini,
                      "finished_at": ini + timedelta(seconds=30), "rows_out": 10, "detail": ""})
    return pa.Table.from_pylist(filas)


def _ml_run(promoted: bool, auc: float = 0.8) -> "pa.Table":
    return pa.Table.from_pylist([{
        "run_id": "r1", "trained_at": datetime.now(timezone.utc), "model_name": "GradientBoosting", "auc_roc": auc,
        "avg_precision": 0.7, "accuracy": 0.8, "f1": 0.7, "baseline_accuracy": 0.666, "n_train": 80, "n_test": 20,
        "min_auc": 0.6, "promoted": promoted, "artifact_uri": "s3://lakehouse/models/skip_model/r1/",
    }])


@pytest.fixture
def lake(tmp_path):
    datos = pa.table({"x": [1, 2, 3]})
    for tablas in hc.LAYER_TABLES.values():
        for path, _ in tablas:
            _write(tmp_path, hc._rel(path), datos)
    _write(tmp_path, hc._rel(config.OPS_ML), _ml_run(promoted=True))
    return tmp_path


def _settings(root) -> hc.Settings:
    s = hc.Settings.from_env()
    s.lake_root = str(root)
    s.minio_data_path = "/no/existe"
    s.min_free_gb = 0
    return s


def test_todo_ok(lake) -> None:
    _write(lake, hc._rel(config.OPS_RUNS), _runs({e: "SUCCESS" for e in ETAPAS}))
    report = hc.build_report(_settings(lake))
    assert report.status == hc.OK, report.issues
    assert [s["status"] for s in report.last_run["stages"]] == ["SUCCESS"] * len(ETAPAS)
    assert all(t["exists"] and t["rows"] == 3 for t in report.tables)
    assert set(report.storage["layers_mb"]) >= {"bronze", "silver", "gold", "ops"}


def test_etapa_fallida_es_error(lake) -> None:
    _write(lake, hc._rel(config.OPS_RUNS), _runs({"bronze": "SUCCESS", "silver": "SUCCESS", "gold": "SUCCESS",
                                                  "quality": "FAILED"}))
    report = hc.build_report(_settings(lake))
    assert report.status == hc.ERROR
    assert any("quality" in i["message"] for i in report.issues)
    assert len(report.recent_failures) == 1


def test_oro_viejo_es_aviso(lake) -> None:
    _write(lake, hc._rel(config.OPS_RUNS), _runs({e: "SUCCESS" for e in ETAPAS}, hace_horas=100))
    report = hc.build_report(_settings(lake))
    assert report.status == hc.WARN
    assert any("sin actualizarse" in i["message"] for i in report.issues)


def test_tabla_vacia_o_faltante_es_error(lake) -> None:
    _write(lake, hc._rel(config.OPS_RUNS), _runs({e: "SUCCESS" for e in ETAPAS}))
    _write(lake, hc._rel(config.GOLD["top_tracks"]), pa.table({"x": pa.array([], pa.int64())}))
    # Plata rechazadas vacía NO es error (puede no haber rechazos)
    _write(lake, hc._rel(config.SILVER_REJECTED), pa.table({"x": pa.array([], pa.int64())}))
    report = hc.build_report(_settings(lake))
    assert report.status == hc.ERROR
    mensajes = [i["message"] for i in report.issues]
    assert any("gold/top_tracks está vacía" in m for m in mensajes)
    assert not any("spotify_plays_rejected" in m for m in mensajes)


def test_sin_bitacora_es_error(lake) -> None:
    report = hc.build_report(_settings(lake))
    assert report.status == hc.ERROR
    assert any("pipeline_runs" in i["message"] for i in report.issues)


def test_modelo_reportado(lake) -> None:
    _write(lake, hc._rel(config.OPS_RUNS), _runs({e: "SUCCESS" for e in ETAPAS}))
    report = hc.build_report(_settings(lake))
    assert report.model["model_name"] == "GradientBoosting"
    assert report.model["promoted"] is True


def test_modelo_no_promovido_es_aviso(lake) -> None:
    _write(lake, hc._rel(config.OPS_RUNS), _runs({e: "SUCCESS" for e in ETAPAS}))
    _write(lake, hc._rel(config.OPS_ML), _ml_run(promoted=False, auc=0.55))
    report = hc.build_report(_settings(lake))
    assert report.status == hc.WARN
    assert any("no pasó la compuerta" in i["message"] for i in report.issues)
