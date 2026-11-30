"""Reporte de salud del pipeline y del almacenamiento del lakehouse (sin Spark: usa la librería `deltalake`).

Revisa:
  1. Bitácora ops/pipeline_runs: última corrida, estado y duración de cada etapa, fallos recientes y antigüedad de los datos.
  2. Almacenamiento: espacio libre del volumen de MinIO, tamaño de cada capa en el bucket, y que las tablas de
     Bronce, Plata y Oro existan y no estén vacías.
  3. Modelo de ML: último entrenamiento en ops/ml_model_runs, sus métricas y si quedó promovido en el registro.

Estado global: OK, WARN (avisos) o ERROR (algo está roto). Con ERROR el comando sale con código 1 y deja una alerta.

Uso:
    python -m orquestacion.health_check                       # dentro de Airflow (lo corre la última tarea del DAG)
    python -m orquestacion.health_check --json reporte.json   # también guarda el reporte en JSON
    MINIO_ENDPOINT=http://localhost:9010 python -m orquestacion.health_check   # desde tu máquina

Variables de entorno: MINIO_ENDPOINT, MINIO_ACCESS_KEY, MINIO_SECRET_KEY, LAKEHOUSE_BUCKET (las mismas de common/config.py),
LAKE_ROOT (raíz alternativa, por ejemplo una carpeta local en las pruebas), MINIO_DATA_PATH (volumen de MinIO montado),
MIN_FREE_GB, MAX_STALENESS_HOURS, FAILURE_LOOKBACK_DAYS, HEALTH_REPORT_PATH.
"""
import argparse
import json
import logging
import os
import shutil
import sys
from dataclasses import asdict, dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any

from common import config
from orquestacion.alerts import send_alert
from orquestacion.stages import ETAPAS

log = logging.getLogger("lakehouse.health")

OK, WARN, ERROR = "OK", "WARN", "ERROR"
_ORDEN = {OK: 0, WARN: 1, ERROR: 2}

# Tablas que deben existir. allow_empty: puede quedar vacía sin que sea un problema (si no hubo rechazos, no hay filas).
LAYER_TABLES: dict[str, list[tuple[str, bool]]] = {
    "bronze": [(config.BRONZE_STREAMING, False)],
    "silver": [(config.SILVER_PLAYS, False), (config.SILVER_REJECTED, True)],
    "gold": [(path, False) for path in config.GOLD.values()],
}


@dataclass
class Settings:
    lake_root: str
    storage_options: dict[str, str]
    minio_data_path: str
    min_free_gb: float
    max_staleness_hours: float
    failure_lookback_days: int

    @classmethod
    def from_env(cls) -> "Settings":
        return cls(
            lake_root=os.environ.get("LAKE_ROOT", f"s3://{config.BUCKET}").rstrip("/"),
            storage_options={
                "AWS_ENDPOINT_URL": config.MINIO_ENDPOINT,
                "AWS_ACCESS_KEY_ID": config.MINIO_ACCESS_KEY,
                "AWS_SECRET_ACCESS_KEY": config.MINIO_SECRET_KEY,
                "AWS_REGION": os.environ.get("AWS_REGION", "us-east-1"),
                "AWS_ALLOW_HTTP": "true",
            },
            minio_data_path=os.environ.get("MINIO_DATA_PATH", "/minio_data"),
            min_free_gb=float(os.environ.get("MIN_FREE_GB", "2")),
            max_staleness_hours=float(os.environ.get("MAX_STALENESS_HOURS", "30")),
            failure_lookback_days=int(os.environ.get("FAILURE_LOOKBACK_DAYS", "7")),
        )

    @property
    def is_s3(self) -> bool:
        return self.lake_root.startswith("s3://")


@dataclass
class Report:
    status: str = OK
    generated_at: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat(timespec="seconds"))
    last_run: dict[str, Any] = field(default_factory=dict)
    recent_failures: list[dict[str, Any]] = field(default_factory=list)
    storage: dict[str, Any] = field(default_factory=dict)
    tables: list[dict[str, Any]] = field(default_factory=list)
    model: dict[str, Any] = field(default_factory=dict)
    issues: list[dict[str, str]] = field(default_factory=list)

    def add(self, level: str, message: str) -> None:
        self.issues.append({"level": level, "message": message})
        if _ORDEN[level] > _ORDEN[self.status]:
            self.status = level


def _rel(path: str) -> str:
    """s3a://lakehouse/gold/top_tracks -> gold/top_tracks"""
    return path.split(f"{config.BUCKET}/", 1)[-1]


def _uri(settings: Settings, rel: str) -> str:
    return f"{settings.lake_root}/{rel}"


def _open_table(settings: Settings, rel: str) -> Any:
    from deltalake import DeltaTable  # import diferido: el DAG se importa sin cargar deltalake

    return DeltaTable(_uri(settings, rel), storage_options=settings.storage_options if settings.is_s3 else None)


# ----------------------------------------------------------------------------- bitácora de corridas
def check_pipeline_runs(settings: Settings, report: Report) -> None:
    import pandas as pd

    try:
        runs = _open_table(settings, _rel(config.OPS_RUNS)).to_pyarrow_dataset().to_table().to_pandas()
    except Exception as e:  # noqa: BLE001 - tabla inexistente o MinIO caído: se reporta, no se revienta
        report.add(ERROR, f"no se pudo leer ops/pipeline_runs: {type(e).__name__}: {str(e)[:200]}")
        return
    if runs.empty:
        report.add(ERROR, "ops/pipeline_runs está vacía: el pipeline nunca ha corrido")
        return

    for col in ("started_at", "finished_at"):
        runs[col] = pd.to_datetime(runs[col], utc=True)
    runs["duration_s"] = (runs["finished_at"] - runs["started_at"]).dt.total_seconds().round(1)

    # Última corrida = el run_id que empezó más recientemente. Si Airflow reintentó una etapa hay varias filas: manda la última.
    last_run_id = runs.loc[runs["started_at"].idxmax(), "run_id"]
    last = runs[runs["run_id"] == last_run_id].sort_values("started_at")
    attempts = last.groupby("stage").size()
    latest = last.groupby("stage").tail(1).set_index("stage")

    stages = []
    for stage in ETAPAS:
        if stage not in latest.index:
            stages.append({"stage": stage, "status": "NOT_RUN"})
            continue
        row = latest.loc[stage]
        stages.append({
            "stage": stage, "status": row["status"], "duration_s": float(row["duration_s"]),
            "rows_out": None if pd.isna(row["rows_out"]) else int(row["rows_out"]),
            "attempts": int(attempts[stage]), "detail": (row["detail"] or "")[:300],
        })
    report.last_run = {
        "run_id": str(last_run_id),
        "started_at": last["started_at"].min().isoformat(),
        "finished_at": last["finished_at"].max().isoformat(),
        "duration_s": round((last["finished_at"].max() - last["started_at"].min()).total_seconds(), 1),
        "stages": stages,
    }

    failed = [s["stage"] for s in stages if s["status"] == "FAILED"]
    not_run = [s["stage"] for s in stages if s["status"] == "NOT_RUN"]
    if failed:
        report.add(ERROR, f"última corrida {last_run_id}: falló {', '.join(failed)}")
    if not_run:
        report.add(WARN, f"última corrida {last_run_id}: no corrió {', '.join(not_run)}")

    since = datetime.now(timezone.utc) - timedelta(days=settings.failure_lookback_days)
    recent = runs[(runs["status"] == "FAILED") & (runs["started_at"] >= since)].sort_values("started_at", ascending=False)
    report.recent_failures = [
        {"run_id": r.run_id, "stage": r.stage, "started_at": r.started_at.isoformat(), "detail": (r.detail or "")[:300]}
        for r in recent.head(20).itertuples()
    ]

    # Frescura: cuándo se reconstruyó Oro con éxito por última vez
    gold_ok = runs[(runs["stage"] == "gold") & (runs["status"] == "SUCCESS")]
    if gold_ok.empty:
        report.add(ERROR, "la capa Oro nunca se ha construido con éxito")
    else:
        age_h = (datetime.now(timezone.utc) - gold_ok["finished_at"].max()).total_seconds() / 3600
        report.last_run["gold_age_hours"] = round(age_h, 1)
        if age_h > settings.max_staleness_hours:
            report.add(WARN, f"Oro tiene {age_h:.1f} h sin actualizarse (máximo {settings.max_staleness_hours:g} h)")


# ----------------------------------------------------------------------------- almacenamiento
def _layer_bytes(settings: Settings) -> dict[str, int]:
    """Bytes por prefijo de primer nivel (bronze, silver, gold, ops) en el bucket o en la carpeta local."""
    sizes: dict[str, int] = {}
    if settings.is_s3:
        import boto3

        s3 = boto3.client(
            "s3", endpoint_url=config.MINIO_ENDPOINT, aws_access_key_id=config.MINIO_ACCESS_KEY,
            aws_secret_access_key=config.MINIO_SECRET_KEY, region_name=settings.storage_options["AWS_REGION"],
        )
        bucket = settings.lake_root.removeprefix("s3://").split("/", 1)[0]
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket):
            for obj in page.get("Contents", []):
                top = obj["Key"].split("/", 1)[0]
                sizes[top] = sizes.get(top, 0) + obj["Size"]
    else:
        for top in sorted(os.listdir(settings.lake_root)):
            total = 0
            for dirpath, _, files in os.walk(os.path.join(settings.lake_root, top)):
                total += sum(os.path.getsize(os.path.join(dirpath, f)) for f in files)
            sizes[top] = total
    return sizes


def check_storage(settings: Settings, report: Report) -> None:
    # Espacio libre del volumen donde MinIO guarda los objetos (montado en solo lectura en el contenedor de Airflow)
    disk_path = settings.minio_data_path if os.path.isdir(settings.minio_data_path) else (
        None if settings.is_s3 else settings.lake_root)
    if disk_path:
        usage = shutil.disk_usage(disk_path)
        free_gb = usage.free / 1024**3
        report.storage["volume"] = {
            "path": disk_path, "total_gb": round(usage.total / 1024**3, 2), "free_gb": round(free_gb, 2),
            "used_pct": round(100 * usage.used / usage.total, 1),
        }
        if free_gb < settings.min_free_gb:
            report.add(ERROR, f"quedan {free_gb:.2f} GB libres en {disk_path} (mínimo {settings.min_free_gb:g} GB)")
    else:
        report.add(WARN, f"no se pudo medir el espacio libre: {settings.minio_data_path} no está montado")

    try:
        sizes = _layer_bytes(settings)
        report.storage["layers_mb"] = {k: round(v / 1024**2, 2) for k, v in sorted(sizes.items())}
    except Exception as e:  # noqa: BLE001
        report.add(ERROR, f"no se pudo listar el bucket: {type(e).__name__}: {str(e)[:200]}")


def check_tables(settings: Settings, report: Report) -> None:
    for layer, tables in LAYER_TABLES.items():
        non_empty = 0
        for path, allow_empty in tables:
            rel = _rel(path)
            entry: dict[str, Any] = {"layer": layer, "table": rel}
            try:
                dt = _open_table(settings, rel)
                entry.update(exists=True, version=dt.version(), files=len(dt.file_uris()),
                             rows=dt.to_pyarrow_dataset().count_rows())
            except Exception as e:  # noqa: BLE001 - TableNotFoundError, credenciales, red...
                entry.update(exists=False, rows=0, error=f"{type(e).__name__}: {str(e)[:200]}")
                report.add(ERROR, f"la tabla {rel} no existe o no se puede leer")
            else:
                if entry["rows"] > 0:
                    non_empty += 1
                elif not allow_empty:
                    report.add(ERROR, f"la tabla {rel} está vacía")
            report.tables.append(entry)
        if non_empty == 0:
            report.add(ERROR, f"la capa {layer} no tiene datos")


# ----------------------------------------------------------------------------- modelo de ML
def check_model(settings: Settings, report: Report) -> None:
    try:
        runs = _open_table(settings, _rel(config.OPS_ML)).to_pyarrow_dataset().to_table().to_pandas()
    except Exception:  # noqa: BLE001 - la tabla aparece después del primer ml_train
        report.add(WARN, "no hay modelo entrenado todavía (ops/ml_model_runs no existe)")
        return
    if runs.empty:
        report.add(WARN, "ops/ml_model_runs está vacía: no hay modelo entrenado")
        return
    last = runs.sort_values("trained_at").iloc[-1]
    report.model = {k: (v.isoformat() if hasattr(v, "isoformat") else v.item() if hasattr(v, "item") else v)
                    for k, v in last.to_dict().items()}
    report.model["trainings"] = int(len(runs))
    if not bool(last["promoted"]):
        report.add(WARN, f"el último modelo ({last['model_name']}, AUC-ROC {last['auc_roc']:.4f}) no pasó la compuerta "
                         f"(mínimo {last['min_auc']:.2f}); latest sigue apuntando al anterior")


# ----------------------------------------------------------------------------- reporte
def build_report(settings: Settings | None = None) -> Report:
    settings = settings or Settings.from_env()
    report = Report()
    check_pipeline_runs(settings, report)
    check_storage(settings, report)
    check_tables(settings, report)
    check_model(settings, report)
    return report


def log_report(report: Report) -> None:
    lr = report.last_run
    if lr:
        log.info("última corrida %s | inicio %s | duración %ss", lr["run_id"], lr["started_at"], lr["duration_s"])
        for s in lr["stages"]:
            log.info("  %-12s %-8s %8ss  filas=%-9s intentos=%s", s["stage"], s["status"], s.get("duration_s", "-"),
                     s.get("rows_out", "-"), s.get("attempts", 0))
    log.info("fallos en los últimos días: %d", len(report.recent_failures))
    if "volume" in report.storage:
        v = report.storage["volume"]
        log.info("volumen %s: %.2f GB libres de %.2f GB (%.1f%% usado)", v["path"], v["free_gb"], v["total_gb"], v["used_pct"])
    for layer, mb in report.storage.get("layers_mb", {}).items():
        log.info("  capa %-8s %10.2f MB", layer, mb)
    for t in report.tables:
        log.info("  tabla %-32s %s filas=%s", t["table"], "ok " if t["exists"] else "NO ", t["rows"])
    if report.model:
        m = report.model
        log.info("modelo %s | AUC-ROC=%.4f | F1=%.4f | promovido=%s | %s", m["model_name"], m["auc_roc"], m["f1"],
                 m["promoted"], m["artifact_uri"])
    for issue in report.issues:
        log.log(logging.ERROR if issue["level"] == ERROR else logging.WARNING, "%s: %s", issue["level"], issue["message"])
    log.log(logging.ERROR if report.status == ERROR else logging.INFO, "ESTADO GLOBAL: %s", report.status)


def write_json(report: Report, path: str) -> None:
    os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
    with open(path, "w", encoding="utf-8") as f:
        json.dump(asdict(report), f, ensure_ascii=False, indent=2, default=str)
    log.info("reporte guardado en %s", path)


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)-7s | %(name)s | %(message)s")
    ap = argparse.ArgumentParser(description="Reporte de salud del pipeline y del almacenamiento del lakehouse")
    ap.add_argument("--json", default=os.environ.get("HEALTH_REPORT_PATH"), help="ruta para guardar el reporte en JSON")
    ap.add_argument("--no-fail", action="store_true", help="sale con 0 aunque el estado sea ERROR")
    args = ap.parse_args(argv)

    report = build_report()
    log_report(report)
    if args.json:
        write_json(report, args.json)
    if report.status == ERROR:
        send_alert("Reporte de salud en ERROR", [i["message"] for i in report.issues if i["level"] == ERROR])
        return 0 if args.no_fail else 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
