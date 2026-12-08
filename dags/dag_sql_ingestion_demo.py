"""Extrait une partition de PostgreSQL brut, puis la charge après validation."""

from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.sdk import dag, get_current_context, task

from src.airflow_logging import task_log_callbacks
from src.clean.csv_cleaner import clean_csv
from src.config import Settings
from src.contracts import validate_csv_contract
from src.tasks.pipeline import (
    commit_sql_watermark_task,
    etl_task,
    extract_sql_task,
)


@dag(
    dag_id="dag_sql_ingestion_demo",
    schedule=None,
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=1),
    default_args={
        **task_log_callbacks(),
        "retries": 1,
        "retry_delay": timedelta(seconds=10),
        "execution_timeout": timedelta(minutes=45),
    },
    tags=["demo", "sql", "ingestion"],
)
def sql_ingestion_demo():
    @task
    def extract() -> dict:
        context = get_current_context()
        conf = context["dag_run"].conf or {}
        raw_start = conf.get("partition_start")
        raw_end = conf.get("partition_end")
        if not isinstance(raw_start, str) or not isinstance(raw_end, str):
            raise ValueError(
                "Fournir partition_start et partition_end ISO-8601 dans la configuration du run"
            )
        start = pendulum.parse(raw_start)
        end = pendulum.parse(raw_end)
        extracted = extract_sql_task(Settings.load(), start, end)
        return {
            **extracted,
            "partition_start": start.isoformat(),
            "partition_end": end.isoformat(),
        }

    @task
    def clean(extracted: dict) -> dict:
        settings = Settings.load()
        report = clean_csv(
            Path(extracted["path"]),
            settings.staging_data_dir,
        )
        return {
            "path": str(report.output),
            "rows_read": report.rows_read,
            "rows_written": report.rows_written,
            "rows_rejected": report.rows_rejected,
            "extracted": extracted,
        }

    @task
    def validate(cleaned: dict) -> dict:
        rows = validate_csv_contract(Path(cleaned["path"]))
        if rows != cleaned["rows_written"] or cleaned["rows_rejected"] != 0:
            raise ValueError("La partition SQL nettoyée ne respecte pas le contrat")
        return {"path": cleaned["path"], "rows": rows, "extracted": cleaned["extracted"]}

    @task
    def load(validated: dict) -> dict:
        return etl_task(Settings.load(), validated["path"])

    @task
    def commit_watermark(validated: dict, loaded: dict) -> dict:
        return commit_sql_watermark_task(
            Settings.load(),
            validated["extracted"],
        )

    validated = validate(clean(extract()))
    loaded = load(validated)
    commit_watermark(validated, loaded)


sql_ingestion_demo()
