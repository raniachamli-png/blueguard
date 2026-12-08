"""Démonstration quotidienne de backfill idempotent par partition UTC."""

from datetime import timedelta
import logging
from pathlib import Path
from typing import Any

import pendulum
from airflow.sdk import dag, get_current_context, task
from airflow.timetables.interval import CronDataIntervalTimetable

from src.airflow_logging import task_log_callbacks
from src.config import PROJECT_ROOT, Settings
from src.db import create_marsh_engine
from src.logger import configure_logging, log_event
from src.pipeline_runs import finish_run, start_run
from src.tasks.pipeline import (
    aggregate_task,
    clean_csv_task,
    etl_task,
    extract_partition_task,
    validate_csv_task,
)

LOGGER = logging.getLogger(__name__)


def mark_failed_run(context: dict[str, Any]) -> None:
    dag_run = context.get("dag_run")
    run_id = context.get("run_id") or getattr(dag_run, "run_id", None)
    if not isinstance(run_id, str):
        raise ValueError("run_id absent du contexte d'échec Airflow")

    task_instance = context.get("task_instance")
    loaded = (
        task_instance.xcom_pull(task_ids="load_etl")
        if task_instance is not None
        else None
    )
    rows_processed = loaded.get("rows_loaded", 0) if isinstance(loaded, dict) else 0
    if not isinstance(rows_processed, int) or rows_processed < 0:
        raise ValueError("rows_loaded invalide dans le contexte d'échec Airflow")

    settings = Settings.load()
    engine = create_marsh_engine(settings)
    try:
        try:
            finish_run(engine, run_id, "FAILED", rows_processed)
            message = f"pipeline run marked FAILED; rows_processed={rows_processed}"
        except LookupError:
            message = "pipeline run failed before its tracking row was created"
    finally:
        engine.dispose()

    log_event(
        configure_logging(Path(PROJECT_ROOT) / "logs"),
        dag_id="dag_backfill_demo",
        task_id="-",
        run_id=run_id,
        status="ERROR",
        message=message,
        level=logging.ERROR,
    )


@dag(
    dag_id="dag_backfill_demo",
    schedule=CronDataIntervalTimetable("@daily", timezone="UTC"),
    start_date=pendulum.datetime(2021, 6, 29, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=True,
    dagrun_timeout=timedelta(hours=1),
    on_failure_callback=mark_failed_run,
    default_args=task_log_callbacks(),
    tags=["demo", "backfill"],
)
def backfill_demo():
    @task
    def begin_run() -> dict:
        context = get_current_context()
        settings = Settings.load()
        engine = create_marsh_engine(settings)
        try:
            start_run(engine, context["run_id"], context["dag"].dag_id)
        finally:
            engine.dispose()
        start = context["data_interval_start"].in_timezone("UTC")
        end = context["data_interval_end"].in_timezone("UTC")
        return {
            "start": start.isoformat(),
            "end": end.isoformat(),
            "run_id": context["run_id"],
        }

    @task
    def extract_partition(interval: dict) -> dict:
        return extract_partition_task(
            Settings.load(),
            pendulum.parse(interval["start"]),
            pendulum.parse(interval["end"]),
        )

    @task
    def clean(staged: dict) -> dict:
        return clean_csv_task(Settings.load(), staged["path"])

    @task
    def validate(cleaned: dict) -> dict:
        return validate_csv_task(cleaned["path"])

    @task
    def load_etl(validated: dict) -> dict:
        return etl_task(Settings.load(), validated["path"])

    @task
    def aggregate(interval: dict, loaded: dict) -> dict:
        result = aggregate_task(
            Settings.load(),
            pendulum.parse(interval["start"]),
            pendulum.parse(interval["end"]),
        )
        return {**result, "rows_loaded": loaded["rows_loaded"]}

    @task
    def finish(interval: dict, aggregate_result: dict) -> None:
        settings = Settings.load()
        engine = create_marsh_engine(settings)
        try:
            finish_run(
                engine,
                interval["run_id"],
                "SUCCESS",
                aggregate_result["rows_loaded"],
            )
        finally:
            engine.dispose()
        LOGGER.info(
            "status=SUCCESS run_id=%s rows=%s",
            interval["run_id"],
            aggregate_result["rows_loaded"],
        )

    interval = begin_run()
    staged = extract_partition(interval)
    cleaned = clean(staged)
    validated = validate(cleaned)
    loaded = load_etl(validated)
    aggregate_result = aggregate(interval, loaded)
    finish(interval, aggregate_result)


backfill_demo()
