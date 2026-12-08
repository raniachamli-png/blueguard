"""Extraction idempotente d'une partition quotidienne pour le backfill."""

import csv
import os
import tempfile
from datetime import datetime, timezone
from pathlib import Path

from sqlalchemy import text
from sqlalchemy.engine import Engine

from src.contracts import CSV_COLUMNS, validate_csv_contract


def extract_csv_partition(
    source: Path,
    staging_dir: Path,
    partition_start: datetime,
    partition_end: datetime,
) -> tuple[Path, int]:
    if partition_start.tzinfo is None or partition_end.tzinfo is None:
        raise ValueError("Les bornes de partition doivent avoir un fuseau horaire")
    start = partition_start.astimezone(timezone.utc)
    end = partition_end.astimezone(timezone.utc)
    if start >= end:
        raise ValueError("partition_start doit précéder partition_end")
    output_dir = staging_dir / "extracted" / "partitions"
    output_dir.mkdir(parents=True, exist_ok=True)
    output = output_dir / f"part-{start.strftime('%Y%m%dT%H%M%SZ')}.csv"
    fd, temp_name = tempfile.mkstemp(prefix=".partition.", dir=output_dir)
    temp_path = Path(temp_name)
    row_count = 0
    try:
        with source.open("r", encoding="utf-8-sig", newline="") as raw_file:
            reader = csv.DictReader(raw_file)
            if reader.fieldnames is None or tuple(
                name.lower() for name in reader.fieldnames
            ) != CSV_COLUMNS:
                raise ValueError(f"En-tête CSV inattendu : {reader.fieldnames!r}")
            with os.fdopen(fd, "w", encoding="utf-8", newline="") as output_file:
                writer = csv.DictWriter(output_file, fieldnames=reader.fieldnames)
                writer.writeheader()
                for line_number, row in enumerate(reader, start=2):
                    raw_datetime = row.get("datetime_utc")
                    try:
                        event_time = datetime.fromisoformat(
                            raw_datetime.replace("Z", "+00:00")
                        ).astimezone(timezone.utc)
                    except (AttributeError, ValueError) as exc:
                        raise ValueError(
                            f"datetime_utc invalide à la ligne {line_number}"
                        ) from exc
                    if start <= event_time < end:
                        writer.writerow(row)
                        row_count += 1
                output_file.flush()
                os.fsync(output_file.fileno())
        os.replace(temp_path, output)
    finally:
        temp_path.unlink(missing_ok=True)
    validated_count = validate_csv_contract(output)
    if validated_count != row_count:
        raise ValueError(
            f"Partition incohérente : {row_count} écrites, {validated_count} validées"
        )
    return output, row_count


def find_missing_days(
    engine: Engine, start_date: datetime, end_date: datetime
) -> list[datetime]:
    """Liste les jours UTC sans agrégat; end_date est exclusive."""
    statement = text(
        """
        SELECT generated.day::date
        FROM generate_series(
            CAST(:start_date AS date),
            CAST(:end_date AS date) - INTERVAL '1 day',
            INTERVAL '1 day'
        ) AS generated(day)
        LEFT JOIN marsh_daily_counts counts
          ON counts.day_utc = generated.day::date
        WHERE counts.day_utc IS NULL
        ORDER BY generated.day
        """
    )
    with engine.connect() as connection:
        return [
            row[0]
            for row in connection.execute(
                statement,
                {"start_date": start_date, "end_date": end_date},
            )
        ]
