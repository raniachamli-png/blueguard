"""Démontre deux sources indépendantes vers le staging puis le nettoyage."""

from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.sdk import dag, task

from src.airflow_logging import task_log_callbacks
from src.clean.csv_cleaner import clean_csv
from src.config import PROJECT_ROOT, Settings
from src.extract.csv_extractor import stage_csv
from src.extract.flat_file_extractor import stage_flat_file


@dag(
    dag_id="dag_source_decoupling_demo",
    schedule=None,
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=1),
    default_args=task_log_callbacks(),
    tags=["demo", "decoupling", "flat-file"],
)
def source_decoupling_demo():
    @task
    def extract_csv_source() -> dict:
        settings = Settings.load()
        path, rows, digest = stage_csv(
            settings.raw_data_dir / "971943_v1_marsh_channel_monitoring.csv",
            settings.staging_data_dir,
        )
        return {"path": str(path), "rows": rows, "sha256": digest}

    @task
    def clean_csv_source(extracted: dict) -> dict:
        settings = Settings.load()
        report = clean_csv(Path(extracted["path"]), settings.staging_data_dir)
        return {"path": str(report.output), "rows": report.rows_written}

    @task
    def extract_flat_source() -> dict:
        settings = Settings.load()
        flat_file = (
            PROJECT_ROOT
            / "data/simulated/971943_v1_marsh_channel_monitoring.simulated.psv"
        )
        path, rows = stage_flat_file(flat_file, settings.staging_data_dir)
        return {"path": str(path), "rows": rows, "simulated": True}

    @task
    def clean_flat_source(extracted: dict) -> dict:
        settings = Settings.load()
        report = clean_csv(Path(extracted["path"]), settings.staging_data_dir)
        return {
            "path": str(report.output),
            "rows": report.rows_written,
            "simulated": extracted["simulated"],
        }

    @task
    def compare_branches(csv_result: dict, flat_result: dict) -> dict:
        if csv_result["rows"] != flat_result["rows"]:
            raise ValueError("Les deux branches de staging ne contiennent pas le même nombre de lignes")
        return {
            "csv_rows": csv_result["rows"],
            "flat_rows": flat_result["rows"],
            "flat_file_is_simulated": flat_result["simulated"],
        }

    csv_result = clean_csv_source(extract_csv_source())
    flat_result = clean_flat_source(extract_flat_source())
    compare_branches(csv_result, flat_result)


source_decoupling_demo()
