"""Callbacks Airflow vers le journal structuré partagé du projet."""

import logging
from pathlib import Path
from typing import Any

from src.config import PROJECT_ROOT
from src.logger import configure_logging, log_event


def _event(status: str, context: dict[str, Any], level: int = logging.INFO) -> None:
    task_instance = context.get("task_instance")
    dag_run = context.get("dag_run")
    dag_id = getattr(task_instance, "dag_id", None) or context.get("dag").dag_id
    task_id = getattr(task_instance, "task_id", None) or "-"
    run_id = context.get("run_id") or getattr(dag_run, "run_id", "-")
    exception = context.get("exception")
    message = f"task lifecycle event; try_number={getattr(task_instance, 'try_number', '-')}"
    if exception is not None:
        message += f"; error_type={type(exception).__name__}"
    logger = configure_logging(Path(PROJECT_ROOT) / "logs")
    log_event(
        logger,
        dag_id=dag_id,
        task_id=task_id,
        run_id=run_id,
        status=status,
        message=message,
        level=level,
    )


def task_started(context: dict[str, Any]) -> None:
    dag_run = context.get("dag_run")
    run_type = str(getattr(dag_run, "run_type", "")).lower()
    status = "BACKFILL" if "backfill" in run_type else "START"
    _event(status, context)


def task_succeeded(context: dict[str, Any]) -> None:
    _event("SUCCESS", context)


def task_retrying(context: dict[str, Any]) -> None:
    _event("RETRY", context, logging.WARNING)


def task_failed(context: dict[str, Any]) -> None:
    exception = context.get("exception")
    status = (
        "TIMEOUT"
        if exception is not None and "timeout" in type(exception).__name__.lower()
        else "ERROR"
    )
    _event(status, context, logging.ERROR)


def task_log_callbacks() -> dict[str, Any]:
    """Airflow task lifecycle hooks, shared by every project DAG."""
    return {
        "on_execute_callback": task_started,
        "on_success_callback": task_succeeded,
        "on_retry_callback": task_retrying,
        "on_failure_callback": task_failed,
    }
