"""Ingestion paginée via l'API dataset locale simulée."""

from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.sdk import dag, task

from src.airflow_logging import task_log_callbacks
from src.clean.csv_cleaner import clean_csv
from src.config import Settings
from src.contracts import validate_csv_contract
from src.tasks.pipeline import etl_task, extract_api_task


@dag(
    dag_id="dag_api_ingestion_demo",
    schedule=None,
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=2),
    default_args={
        **task_log_callbacks(),
        "retries": 2,
        "retry_delay": timedelta(seconds=10),
        "execution_timeout": timedelta(hours=1),
    },
    tags=["demo", "api", "ingestion"],
)
def api_ingestion_demo():
    @task
    def extract() -> dict:
        return extract_api_task(Settings.load())

    @task
    def clean(extracted: dict) -> dict:
        settings = Settings.load()
        report = clean_csv(Path(extracted["path"]), settings.staging_data_dir)
        return {
            "path": str(report.output),
            "rows_read": report.rows_read,
            "rows_written": report.rows_written,
            "rows_rejected": report.rows_rejected,
            "pages": extracted["pages"],
        }

    @task
    def validate(cleaned: dict) -> dict:
        rows = validate_csv_contract(Path(cleaned["path"]))
        if rows != cleaned["rows_written"] or cleaned["rows_rejected"] != 0:
            raise ValueError("Le résultat API nettoyé ne respecte pas le contrat attendu")
        return {"path": cleaned["path"], "rows": rows, "pages": cleaned["pages"]}

    @task
    def load(validated: dict) -> dict:
        return etl_task(Settings.load(), validated["path"])

    load(validate(clean(extract())))


api_ingestion_demo()
