"""Branche ELT : charger d'abord le brut puis transformer dans PostgreSQL."""

from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from time import perf_counter

from sqlalchemy import text
from sqlalchemy.engine import Engine

from src.load.postgres import UpsertCounts, load_raw_csv

SQL_DIR = Path(__file__).resolve().parents[2] / "sql"


@dataclass(frozen=True)
class TimedElt:
    raw_counts: UpsertCounts
    transformed_rows: int
    elapsed_seconds: float


def run_elt(
    engine: Engine,
    raw_csv: Path,
    partition_start: datetime,
    partition_end: datetime,
) -> TimedElt:
    started = perf_counter()
    raw_counts = load_raw_csv(engine, raw_csv)
    statement = text((SQL_DIR / "elt_transform.sql").read_text(encoding="utf-8"))
    parameters = {
        "partition_start": partition_start,
        "partition_end": partition_end,
    }
    count_statement = text(
        """
        SELECT count(*)
        FROM marsh_measurements_raw
        WHERE datetime_utc::timestamptz >= :partition_start
          AND datetime_utc::timestamptz < :partition_end
        """
    )
    with engine.begin() as connection:
        transformed_rows = int(
            connection.execute(count_statement, parameters).scalar_one()
        )
        connection.execute(statement, parameters)
    return TimedElt(
        raw_counts=raw_counts,
        transformed_rows=transformed_rows,
        elapsed_seconds=perf_counter() - started,
    )
