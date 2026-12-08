"""Panne déterministe avant chargement, retry puis vérification d'idempotence."""

from datetime import timedelta

import pendulum
from airflow.sdk import dag, get_current_context, task
from sqlalchemy import text

from src.airflow_logging import task_log_callbacks
from src.clean.csv_cleaner import clean_csv
from src.config import Settings
from src.contracts import validate_csv_contract
from src.db import create_marsh_engine
from src.extract.csv_extractor import stage_csv
from src.resilience import increment_demo_attempt, should_inject_failure
from src.tasks.pipeline import etl_task


@dag(
    dag_id="dag_failure_recovery_demo",
    schedule=None,
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=2),
    default_args=task_log_callbacks(),
    tags=["demo", "failure", "recovery", "idempotence"],
)
def failure_recovery_demo():
    @task
    def stage_and_clean() -> dict:
        settings = Settings.load()
        source = settings.raw_data_dir / "971943_v1_marsh_channel_monitoring.csv"
        staged, rows, _ = stage_csv(source, settings.staging_data_dir)
        report = clean_csv(staged, settings.staging_data_dir)
        if report.rows_written != rows or report.rows_rejected:
            raise ValueError("Le CSV préparé ne respecte pas le contrat avant chargement")
        return {"path": str(report.output), "rows": report.rows_written}

    @task(retries=1, retry_delay=timedelta(seconds=5))
    def fail_once_then_load(prepared: dict) -> dict:
        context = get_current_context()
        conf = context["dag_run"].conf or {}
        fail_once = conf.get("fail_once", False)
        if not isinstance(fail_once, bool):
            raise ValueError("fail_once doit être un booléen dans la configuration du run")
        settings = Settings.load()
        engine = create_marsh_engine(settings)
        try:
            attempt = increment_demo_attempt(
                engine, f"recovery-demo:{context['run_id']}"
            )
        finally:
            engine.dispose()
        if should_inject_failure(fail_once, attempt):
            raise RuntimeError(
                "Panne déterministe injectée avant UPSERT; retry attendu"
            )
        result = etl_task(settings, prepared["path"])
        return {**result, "attempt": attempt, "source_rows": prepared["rows"]}

    @task
    def verify_unique_keys(loaded: dict) -> dict:
        settings = Settings.load()
        engine = create_marsh_engine(settings)
        try:
            with engine.connect() as connection:
                duplicate_keys = connection.execute(
                    text(
                        "SELECT count(*) FROM ("
                        "SELECT datetime_utc, site FROM marsh_measurements "
                        "GROUP BY datetime_utc, site HAVING count(*) > 1"
                        ") duplicates"
                    )
                ).scalar_one()
                target_rows = connection.execute(
                    text("SELECT count(*) FROM marsh_measurements")
                ).scalar_one()
        finally:
            engine.dispose()
        if duplicate_keys:
            raise ValueError(f"Clés métier dupliquées après reprise : {duplicate_keys}")
        return {
            "attempt": loaded["attempt"],
            "source_rows": loaded["source_rows"],
            "target_rows": target_rows,
            "duplicate_keys": duplicate_keys,
        }

    verify_unique_keys(fail_once_then_load(stage_and_clean()))


failure_recovery_demo()
