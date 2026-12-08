"""Adaptateurs de fonctions métier pour l'orchestration Airflow."""

from datetime import datetime
from pathlib import Path
from time import perf_counter

from src.api_client import extract_api
from src.backfill import extract_csv_partition
from src.clean.csv_cleaner import clean_csv
from src.config import Settings
from src.contracts import validate_csv_contract
from src.db import create_marsh_engine
from src.extract.csv_extractor import stage_csv
from src.extract.sql_extractor import (
    extract_sql_incremental,
    get_sql_partition_bounds,
)
from src.load.postgres import load_raw_csv, upsert_csv
from src.resilience import get_watermark, save_watermark
from src.transform.aggregate import (
    aggregate_all,
    aggregate_partition,
    validate_aggregate_quality,
)
from src.transform.elt import run_elt
from src.transform.etl import run_etl
from src.streaming import stream_to_postgres


def extract_csv_task(settings: Settings) -> dict:
    source = settings.raw_data_dir / "971943_v1_marsh_channel_monitoring.csv"
    path, rows, digest = stage_csv(source, settings.staging_data_dir)
    return {"path": str(path), "rows": rows, "sha256": digest, "source": "csv"}


def extract_api_task(settings: Settings) -> dict:
    result = extract_api(settings.api_base_url, settings.staging_data_dir)
    return {
        "path": str(result.path),
        "rows": result.rows,
        "pages": result.pages,
        "source": "api_simulation",
    }


def extract_sql_task(
    settings: Settings,
    partition_start: datetime,
    partition_end: datetime,
    watermark: datetime | None = None,
) -> dict:
    watermark_key = f"sql-source:{partition_start.date().isoformat()}"
    engine = create_marsh_engine(settings)
    try:
        if watermark is None:
            watermark = get_watermark(engine, watermark_key)
        path, rows, next_watermark = extract_sql_incremental(
            engine,
            settings.staging_data_dir,
            partition_start,
            partition_end,
            watermark,
        )
    finally:
        engine.dispose()
    return {
        "path": str(path),
        "rows": rows,
        "watermark": next_watermark.isoformat() if next_watermark else None,
        "watermark_key": watermark_key,
        "source": "postgresql",
    }


def sql_partition_bounds_task(settings: Settings) -> dict:
    engine = create_marsh_engine(settings)
    try:
        start, end = get_sql_partition_bounds(engine)
    finally:
        engine.dispose()
    return {
        "partition_start": start.isoformat(),
        "partition_end": end.isoformat(),
    }


def commit_sql_watermark_task(settings: Settings, extracted: dict) -> dict:
    raw_watermark = extracted.get("watermark")
    if raw_watermark is None:
        return {"watermark_saved": False, "reason": "aucune nouvelle ligne SQL"}
    engine = create_marsh_engine(settings)
    try:
        saved = save_watermark(
            engine,
            extracted["watermark_key"],
            datetime.fromisoformat(raw_watermark),
        )
    finally:
        engine.dispose()
    return {"watermark_saved": True, "watermark": saved.isoformat()}


def extract_partition_task(
    settings: Settings, partition_start: datetime, partition_end: datetime
) -> dict:
    source = settings.raw_data_dir / "971943_v1_marsh_channel_monitoring.csv"
    path, rows = extract_csv_partition(
        source, settings.staging_data_dir, partition_start, partition_end
    )
    return {"path": str(path), "rows": rows, "source": "csv_partition"}


def clean_csv_task(settings: Settings, staged_path: str) -> dict:
    report = clean_csv(Path(staged_path), settings.staging_data_dir)
    return {
        "path": str(report.output),
        "rows_read": report.rows_read,
        "rows_written": report.rows_written,
        "rows_rejected": report.rows_rejected,
        "missing_before": report.missing_before,
        "missing_after": report.missing_after,
        "duplicates_before": report.exact_duplicates_before,
        "duplicates_after": report.exact_duplicates_after,
    }


def validate_csv_task(cleaned_path: str) -> dict:
    rows = validate_csv_contract(Path(cleaned_path))
    return {"path": cleaned_path, "rows": rows}


def load_raw_task(settings: Settings, path: str) -> dict:
    engine = create_marsh_engine(settings)
    try:
        result = load_raw_csv(engine, Path(path))
    finally:
        engine.dispose()
    return {
        "rows_loaded": result.rows_loaded,
        "inserted": result.inserted,
        "updated": result.updated,
        "unchanged": result.unchanged,
    }


def etl_task(settings: Settings, path: str) -> dict:
    engine = create_marsh_engine(settings)
    try:
        result = run_etl(engine, Path(path))
    finally:
        engine.dispose()
    return {
        "rows_loaded": result.counts.rows_loaded,
        "inserted": result.counts.inserted,
        "updated": result.counts.updated,
        "unchanged": result.counts.unchanged,
        "elapsed_seconds": result.elapsed_seconds,
    }


def stream_csv_task(settings: Settings, path: str) -> dict:
    engine = create_marsh_engine(settings)
    try:
        result = stream_to_postgres(
            engine,
            Path(path),
            settings.staging_data_dir / "streaming",
            batch_size=5_000,
            delay_seconds=0.05,
        )
    finally:
        engine.dispose()
    return {
        "rows": result.rows_sent,
        "batches": result.batches,
        "elapsed_seconds": result.elapsed_seconds,
        "inserted": result.counts.inserted,
        "updated": result.counts.updated,
        "unchanged": result.counts.unchanged,
    }


def elt_task(
    settings: Settings,
    raw_path: str,
    partition_start: datetime,
    partition_end: datetime,
) -> dict:
    engine = create_marsh_engine(settings)
    try:
        result = run_elt(engine, Path(raw_path), partition_start, partition_end)
    finally:
        engine.dispose()
    return {
        "raw_rows": result.raw_counts.rows_loaded,
        "transformed_rows": result.transformed_rows,
        "elapsed_seconds": result.elapsed_seconds,
    }


def aggregate_task(
    settings: Settings, partition_start: datetime, partition_end: datetime
) -> dict:
    engine = create_marsh_engine(settings)
    try:
        changed_rows = aggregate_partition(engine, partition_start, partition_end)
    finally:
        engine.dispose()
    return {"aggregate_rows_inserted_or_updated": changed_rows}


def aggregate_all_task(settings: Settings) -> dict:
    engine = create_marsh_engine(settings)
    try:
        changed_rows = aggregate_all(engine)
    finally:
        engine.dispose()
    return {"aggregate_rows_inserted_or_updated": changed_rows}


def quality_check_task(settings: Settings, expected_rows: int) -> dict:
    engine = create_marsh_engine(settings)
    try:
        return validate_aggregate_quality(engine, expected_rows)
    finally:
        engine.dispose()
