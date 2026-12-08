"""Vérification quotidienne du contrat CSV, sans écriture en base."""

from datetime import timedelta

import pendulum
from airflow.sdk import dag, task

from src.airflow_logging import task_log_callbacks
from src.config import Settings
from src.contracts import validate_csv_contract


@dag(
    dag_id="dag_scheduled_quality_check",
    schedule="0 6 * * *",
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    catchup=False,
    is_paused_upon_creation=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=30),
    default_args=task_log_callbacks(),
    tags=["marsh", "schedule", "quality"],
)
def scheduled_quality_check():
    @task(execution_timeout=timedelta(minutes=20))
    def validate_daily_source() -> dict:
        settings = Settings.load()
        source = settings.raw_data_dir / "971943_v1_marsh_channel_monitoring.csv"
        rows = validate_csv_contract(source)
        return {"source": source.name, "rows": rows}

    validate_daily_source()


scheduled_quality_check()
