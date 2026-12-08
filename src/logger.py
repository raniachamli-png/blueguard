"""Journalisation console et fichier avec contexte de tâche Airflow."""

import logging
from logging.handlers import RotatingFileHandler
from pathlib import Path


class _ContextDefaults(logging.Filter):
    def filter(self, record: logging.LogRecord) -> bool:
        for field in ("dag_id", "task_id", "run_id", "status"):
            if not hasattr(record, field):
                setattr(record, field, "-")
        return True


def configure_logging(
    log_dir: Path,
    level: int = logging.INFO,
    logger_name: str = "marsh_pipeline",
) -> logging.Logger:
    log_dir.mkdir(parents=True, exist_ok=True)
    formatter = logging.Formatter(
        "%(asctime)s %(levelname)s dag_id=%(dag_id)s task_id=%(task_id)s "
        "run_id=%(run_id)s status=%(status)s %(message)s"
    )
    context_filter = _ContextDefaults()
    logger = logging.getLogger(logger_name)
    logger.setLevel(level)
    logger.propagate = True
    log_path = (log_dir / "pipeline.log").resolve()
    if any(
        isinstance(handler, RotatingFileHandler)
        and Path(handler.baseFilename) == log_path
        for handler in logger.handlers
    ):
        return logger

    rotating = RotatingFileHandler(
        log_path,
        maxBytes=5_000_000,
        backupCount=5,
        encoding="utf-8",
    )
    rotating.setFormatter(formatter)
    rotating.addFilter(context_filter)
    logger.addHandler(rotating)
    return logger


def log_event(
    logger: logging.Logger,
    *,
    dag_id: str,
    task_id: str,
    run_id: str,
    status: str,
    message: str,
    level: int = logging.INFO,
) -> None:
    logger.log(
        level,
        message,
        extra={
            "dag_id": dag_id,
            "task_id": task_id,
            "run_id": run_id,
            "status": status,
        },
    )
