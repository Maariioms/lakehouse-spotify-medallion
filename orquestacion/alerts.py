"""Alertas del orquestador: log con nivel ERROR y, opcionalmente, un mensaje a un webhook.

El webhook es opcional y no trae credenciales: si la variable ALERT_WEBHOOK_URL está vacía solo se escribe en el log.
Acepta cualquier webhook que reciba JSON con un campo "text" (Slack, Discord con /slack al final, Google Chat, Teams).

Se usa desde el DAG como callback:
    default_args = {"on_failure_callback": alerts.on_failure_callback, "on_retry_callback": alerts.on_retry_callback}
"""
import json
import logging
import os
import urllib.request
from typing import Any

log = logging.getLogger("lakehouse.alerts")

WEBHOOK_TIMEOUT_S = 10


def send_alert(title: str, lines: list[str], level: int = logging.ERROR) -> None:
    """Escribe la alerta en el log y, si hay ALERT_WEBHOOK_URL, la manda al canal. Nunca lanza excepción."""
    text = f"[lakehouse-spotify] {title}\n" + "\n".join(f"- {line}" for line in lines)
    log.log(level, text)
    url = os.environ.get("ALERT_WEBHOOK_URL", "").strip()
    if not url:
        return
    try:
        req = urllib.request.Request(
            url, data=json.dumps({"text": text}).encode("utf-8"), headers={"Content-Type": "application/json"}, method="POST",
        )
        with urllib.request.urlopen(req, timeout=WEBHOOK_TIMEOUT_S) as resp:  # noqa: S310 - URL configurada por el equipo
            log.info("alerta enviada al webhook (HTTP %s)", resp.status)
    except Exception as e:  # noqa: BLE001 - una alerta fallida no debe tumbar la tarea ni el callback
        log.error("no se pudo enviar la alerta al webhook: %s", e)


def _describe(context: dict[str, Any]) -> list[str]:
    ti = context.get("task_instance") or context.get("ti")
    dag_run = context.get("dag_run")
    lines = [
        f"DAG: {getattr(ti, 'dag_id', '?')}",
        f"tarea: {getattr(ti, 'task_id', '?')} (intento {getattr(ti, 'try_number', '?')})",
        f"run_id: {getattr(dag_run, 'run_id', context.get('run_id', '?'))}",
    ]
    exc = context.get("exception")
    if exc is not None:
        lines.append(f"error: {type(exc).__name__}: {str(exc)[:500]}")
    log_url = getattr(ti, "log_url", None)
    if log_url:
        lines.append(f"log: {log_url}")
    return lines


def on_failure_callback(context: dict[str, Any]) -> None:
    """Callback de Airflow: la tarea falló definitivamente (ya sin reintentos)."""
    send_alert("FALLÓ una tarea del pipeline", _describe(context), logging.ERROR)


def on_retry_callback(context: dict[str, Any]) -> None:
    """Callback de Airflow: la tarea falló pero se va a reintentar (solo log de advertencia, sin webhook)."""
    log.warning("[lakehouse-spotify] reintento programado | %s", " | ".join(_describe(context)))

