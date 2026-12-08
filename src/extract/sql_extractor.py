"""Extraction incrémentale depuis la table PostgreSQL brute locale."""

import csv
import os
import tempfile
from datetime import datetime, timedelta, timezone
from pathlib import Path

from sqlalchemy import text
from sqlalchemy.engine import Engine

from src.contracts import CSV_COLUMNS, validate_csv_structure


SQL_SOURCE = text(
    """
    SELECT datetime_utc, site, lat, lon, depth, salinity, temperature,
           doconc, dosat, ph, chla, turbidity, tair, rhumid, patm, wspd
    FROM marsh_measurements_raw
    WHERE datetime_utc::timestamptz >= :lower_bound
      AND datetime_utc::timestamptz < :partition_end
    ORDER BY datetime_utc::timestamptz, site
    """
)

SQL_PARTITION_BOUNDS = text(
    """
    SELECT min(datetime_utc::timestamptz), max(datetime_utc::timestamptz)
    FROM marsh_measurements_raw
    """
)


def get_sql_partition_bounds(engine: Engine) -> tuple[datetime, datetime]:
    with engine.connect() as connection:
        first_observation, last_observation = connection.execute(
            SQL_PARTITION_BOUNDS
        ).one()
    if first_observation is None or last_observation is None:
        raise ValueError("Aucune mesure brute disponible pour l'extraction SQL")
    start = first_observation.astimezone(timezone.utc)
    end = last_observation.astimezone(timezone.utc) + timedelta(microseconds=1)
    return start, end


def extract_sql_incremental(
    engine: Engine,
    staging_dir: Path,
    partition_start: datetime,
    partition_end: datetime,
    watermark: datetime | None = None,
) -> tuple[Path, int, datetime | None]:
    if partition_start.tzinfo is None or partition_end.tzinfo is None:
        raise ValueError("Les bornes SQL doivent être timezone-aware")
    start = partition_start.astimezone(timezone.utc)
    end = partition_end.astimezone(timezone.utc)
    if start >= end:
        raise ValueError("partition_start doit précéder partition_end")
    lower_bound = start
    if watermark is not None:
        if watermark.tzinfo is None:
            raise ValueError("Le watermark doit être timezone-aware")
        lower_bound = max(start, watermark.astimezone(timezone.utc))

    output_dir = staging_dir / "extracted"
    output_dir.mkdir(parents=True, exist_ok=True)
    output = output_dir / f"sql-{start.strftime('%Y%m%dT%H%M%SZ')}.csv"
    fd, temp_name = tempfile.mkstemp(prefix=".sql-extract.", dir=output_dir)
    temp_path = Path(temp_name)
    rows = 0
    newest = None
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="") as file:
            writer = csv.DictWriter(file, fieldnames=CSV_COLUMNS)
            writer.writeheader()
            with engine.connect() as connection:
                result = connection.execution_options(stream_results=True).execute(
                    SQL_SOURCE,
                    {"lower_bound": lower_bound, "partition_end": end},
                )
                for row in result.mappings().yield_per(2_000):
                    writer.writerow(dict(row))
                    raw_datetime = row["datetime_utc"]
                    if isinstance(raw_datetime, datetime):
                        event_time = raw_datetime
                    else:
                        event_time = datetime.fromisoformat(
                            str(raw_datetime).replace("Z", "+00:00")
                        )
                    if event_time.tzinfo is None:
                        raise ValueError("datetime_utc SQL sans fuseau horaire")
                    event_time = event_time.astimezone(timezone.utc)
                    newest = event_time if newest is None else max(newest, event_time)
                    rows += 1
            file.flush()
            os.fsync(file.fileno())
        os.replace(temp_path, output)
    finally:
        temp_path.unlink(missing_ok=True)

    validate_csv_structure(output)
    return output, rows, newest
