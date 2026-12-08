"""Pipeline métier complet : CSV, fichier plat, API, SQL, ETL et ELT."""

from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.sdk import dag, task

from src.airflow_logging import task_log_callbacks
from src.clean.csv_cleaner import clean_csv
from src.config import PROJECT_ROOT, Settings
from src.contracts import validate_csv_contract
from src.extract.flat_file_extractor import stage_flat_file
from src.tasks.pipeline import (
    aggregate_all_task,
    clean_csv_task,
    commit_sql_watermark_task,
    elt_task,
    etl_task,
    extract_api_task,
    extract_csv_task,
    extract_sql_task,
    load_raw_task,
    quality_check_task,
    sql_partition_bounds_task,
    stream_csv_task,
    validate_csv_task,
)


@dag(
    dag_id="marsh_channel_pipeline",
    schedule=None,
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=4),
    default_args={
        **task_log_callbacks(),
        "retries": 2,
        "retry_delay": timedelta(minutes=1),
        "execution_timeout": timedelta(hours=2),
    },
    tags=["marsh", "etl", "elt", "api", "sql", "micro-batch"],
)
def marsh_channel_pipeline():
    @task
    def extract_csv() -> dict:
        return extract_csv_task(Settings.load())

    @task
    def clean_csv_stage(extracted: dict) -> dict:
        return clean_csv_task(Settings.load(), extracted["path"])

    @task
    def validate_csv_stage(cleaned: dict) -> dict:
        result = validate_csv_task(cleaned["path"])
        if result["rows"] != cleaned["rows_written"]:
            raise ValueError(
                "Le nombre de lignes validées diffère du nombre de lignes nettoyées"
            )
        return result

    @task
    def load_raw(extracted: dict, validated: dict) -> dict:
        if extracted["rows"] != validated["rows"]:
            raise ValueError("Le CSV brut et le CSV validé ont des volumes différents")
        return load_raw_task(Settings.load(), extracted["path"])

    @task
    def load_etl(validated: dict, raw_loaded: dict) -> dict:
        if raw_loaded["rows_loaded"] != validated["rows"]:
            raise ValueError("Le chargement brut ne correspond pas au CSV validé")
        return etl_task(Settings.load(), validated["path"])

    @task
    def extract_flat() -> dict:
        settings = Settings.load()
        source = (
            PROJECT_ROOT
            / "data/simulated/971943_v1_marsh_channel_monitoring.simulated.psv"
        )
        path, rows = stage_flat_file(source, settings.staging_data_dir)
        return {"path": str(path), "rows": rows, "simulated": True}

    @task
    def clean_flat(extracted: dict) -> dict:
        settings = Settings.load()
        report = clean_csv(Path(extracted["path"]), settings.staging_data_dir)
        return {
            "path": str(report.output),
            "rows_written": report.rows_written,
            "rows_rejected": report.rows_rejected,
            "simulated": extracted["simulated"],
        }

    @task
    def validate_flat(cleaned: dict) -> dict:
        rows = validate_csv_contract(Path(cleaned["path"]))
        if rows != cleaned["rows_written"] or cleaned["rows_rejected"] != 0:
            raise ValueError("Le fichier plat nettoyé ne respecte pas le contrat")
        return {"rows": rows, "simulated": cleaned["simulated"]}

    @task
    def compare_flat(csv_result: dict, flat_result: dict) -> dict:
        if csv_result["rows"] != flat_result["rows"]:
            raise ValueError(
                "Les branches CSV et fichier plat n'ont pas le même nombre de lignes"
            )
        return {
            "csv_rows": csv_result["rows"],
            "flat_rows": flat_result["rows"],
            "flat_file_is_simulated": flat_result["simulated"],
        }

    @task
    def stream_data(extracted: dict, validated: dict) -> dict:
        result = stream_csv_task(Settings.load(), extracted["path"])
        if result["rows"] != validated["rows"]:
            raise ValueError("Le micro-batch n'a pas traité toutes les lignes validées")
        return result

    @task
    def extract_api(streamed: dict) -> dict:
        result = extract_api_task(Settings.load())
        return {**result, "streamed_rows": streamed["rows"]}

    @task
    def clean_api(extracted: dict) -> dict:
        settings = Settings.load()
        report = clean_csv(Path(extracted["path"]), settings.staging_data_dir)
        return {
            "path": str(report.output),
            "rows_written": report.rows_written,
            "rows_rejected": report.rows_rejected,
            "pages": extracted["pages"],
            "streamed_rows": extracted["streamed_rows"],
        }

    @task
    def validate_api(cleaned: dict) -> dict:
        rows = validate_csv_contract(Path(cleaned["path"]))
        if rows != cleaned["rows_written"] or cleaned["rows_rejected"] != 0:
            raise ValueError("Le résultat API nettoyé ne respecte pas le contrat")
        return {
            "path": cleaned["path"],
            "rows": rows,
            "pages": cleaned["pages"],
            "streamed_rows": cleaned["streamed_rows"],
        }

    @task
    def load_api(validated: dict) -> dict:
        return etl_task(Settings.load(), validated["path"])

    @task
    def get_sql_bounds(raw_loaded: dict, api_loaded: dict) -> dict:
        if raw_loaded["rows_loaded"] != api_loaded["rows_loaded"]:
            raise ValueError("Les chargements brut et API ont des volumes différents")
        return {
            **sql_partition_bounds_task(Settings.load()),
            "api_rows": api_loaded["rows_loaded"],
        }

    @task
    def extract_sql(bounds: dict) -> dict:
        result = extract_sql_task(
            Settings.load(),
            pendulum.parse(bounds["partition_start"]),
            pendulum.parse(bounds["partition_end"]),
        )
        return {
            **result,
            "partition_start": bounds["partition_start"],
            "partition_end": bounds["partition_end"],
            "api_rows": bounds["api_rows"],
        }

    @task
    def clean_sql(extracted: dict) -> dict:
        settings = Settings.load()
        report = clean_csv(Path(extracted["path"]), settings.staging_data_dir)
        return {
            "path": str(report.output),
            "rows_written": report.rows_written,
            "rows_rejected": report.rows_rejected,
            "extracted": extracted,
        }

    @task
    def validate_sql(cleaned: dict) -> dict:
        rows = validate_csv_contract(Path(cleaned["path"]))
        if rows != cleaned["rows_written"] or cleaned["rows_rejected"] != 0:
            raise ValueError("La partition SQL nettoyée ne respecte pas le contrat")
        return {
            "path": cleaned["path"],
            "rows": rows,
            "extracted": cleaned["extracted"],
        }

    @task
    def load_sql(validated: dict) -> dict:
        return etl_task(Settings.load(), validated["path"])

    @task
    def commit_watermark(validated: dict, loaded: dict) -> dict:
        if loaded["rows_loaded"] != validated["rows"]:
            raise ValueError("Le chargement SQL diffère du volume validé")
        return commit_sql_watermark_task(
            Settings.load(),
            validated["extracted"],
        )

    @task
    def transform_elt(
        extracted: dict,
        bounds: dict,
        watermark: dict,
    ) -> dict:
        settings = Settings.load()
        result = elt_task(
            settings,
            extracted["path"],
            pendulum.parse(bounds["partition_start"]),
            pendulum.parse(bounds["partition_end"]),
        )
        return {
            "raw_rows": result["raw_rows"],
            "transformed_rows": result["transformed_rows"],
            "elapsed_seconds": result["elapsed_seconds"],
            "watermark_saved": watermark["watermark_saved"],
        }

    @task
    def aggregate_daily(
        etl_loaded: dict,
        streamed: dict,
        api_loaded: dict,
        sql_loaded: dict,
        elt_result: dict,
    ) -> dict:
        return {
            **aggregate_all_task(Settings.load()),
            "etl_rows": etl_loaded["rows_loaded"],
            "streamed_rows": streamed["rows"],
            "api_rows": api_loaded["rows_loaded"],
            "sql_rows": sql_loaded["rows_loaded"],
            "elt_rows": elt_result["transformed_rows"],
        }

    @task
    def quality_check(
        csv_result: dict,
        raw_loaded: dict,
        etl_loaded: dict,
        flat_result: dict,
        streamed: dict,
        api_result: dict,
        api_loaded: dict,
        sql_result: dict,
        sql_loaded: dict,
        elt_result: dict,
        aggregate_result: dict,
    ) -> dict:
        expected_rows = csv_result["rows"]
        row_counts = {
            "raw": raw_loaded["rows_loaded"],
            "etl": etl_loaded["rows_loaded"],
            "flat": flat_result["flat_rows"],
            "streaming": streamed["rows"],
            "api": api_result["rows"],
            "api_loaded": api_loaded["rows_loaded"],
            "elt": elt_result["transformed_rows"],
        }
        mismatches = {
            name: count
            for name, count in row_counts.items()
            if count != expected_rows
        }
        if mismatches:
            raise ValueError(
                f"Contrôle des sources échoué : {mismatches}, "
                f"{expected_rows} lignes CSV attendues"
            )
        if sql_loaded["rows_loaded"] != sql_result["rows"]:
            raise ValueError("Le chargement SQL diffère du nombre de lignes validées")
        if aggregate_result["elt_rows"] != expected_rows:
            raise ValueError("L'agrégation n'a pas reçu toutes les lignes ELT")
        result = quality_check_task(Settings.load(), expected_rows)
        return {
            **result,
            "source_rows": row_counts,
            "sql_rows_this_run": sql_result["rows"],
            "aggregate_rows_inserted_or_updated": (
                aggregate_result["aggregate_rows_inserted_or_updated"]
            ),
        }

    extracted_csv = extract_csv()
    cleaned_csv = clean_csv_stage(extracted_csv)
    validated_csv = validate_csv_stage(cleaned_csv)
    raw_loaded = load_raw(extracted_csv, validated_csv)
    etl_loaded = load_etl(validated_csv, raw_loaded)

    flat_result = validate_flat(clean_flat(extract_flat()))
    flat_comparison = compare_flat(validated_csv, flat_result)

    streamed = stream_data(extracted_csv, validated_csv)
    api_result = validate_api(clean_api(extract_api(streamed)))
    api_loaded = load_api(api_result)

    bounds = get_sql_bounds(raw_loaded, api_loaded)
    sql_result = validate_sql(clean_sql(extract_sql(bounds)))
    sql_loaded = load_sql(sql_result)
    watermark = commit_watermark(sql_result, sql_loaded)
    elt_result = transform_elt(extracted_csv, bounds, watermark)

    aggregate_result = aggregate_daily(
        etl_loaded,
        streamed,
        api_loaded,
        sql_loaded,
        elt_result,
    )
    quality_check(
        validated_csv,
        raw_loaded,
        etl_loaded,
        flat_comparison,
        streamed,
        api_result,
        api_loaded,
        sql_result,
        sql_loaded,
        elt_result,
        aggregate_result,
    )


marsh_channel_pipeline()
