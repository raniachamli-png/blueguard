"""Branche ETL : les valeurs sont validées et converties avant leur chargement."""

from dataclasses import dataclass
from pathlib import Path
from time import perf_counter

from sqlalchemy.engine import Engine

from src.load.postgres import UpsertCounts, upsert_csv


@dataclass(frozen=True)
class TimedLoad:
    counts: UpsertCounts
    elapsed_seconds: float


def run_etl(engine: Engine, cleaned_csv: Path) -> TimedLoad:
    started = perf_counter()
    counts = upsert_csv(engine, cleaned_csv, table="marsh_measurements")
    return TimedLoad(counts=counts, elapsed_seconds=perf_counter() - started)
