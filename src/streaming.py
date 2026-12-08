"""Simulation de micro-batchs; Airflow n'est pas un moteur de streaming."""

import csv
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Iterator

from sqlalchemy.engine import Engine

from src.contracts import CSV_COLUMNS
from src.load.postgres import UpsertCounts, upsert_csv


@dataclass(frozen=True)
class StreamingReport:
    rows_sent: int
    batches: int
    counts: UpsertCounts
    elapsed_seconds: float


def iter_micro_batches(
    source: Path, batch_size: int, delay_seconds: float
) -> Iterator[list[dict[str, str]]]:
    if batch_size < 1:
        raise ValueError("batch_size doit être supérieur à zéro")
    if delay_seconds < 0:
        raise ValueError("delay_seconds ne peut pas être négatif")
    with source.open("r", encoding="utf-8-sig", newline="") as file:
        reader = csv.DictReader(file)
        if reader.fieldnames is None or tuple(
            name.lower() for name in reader.fieldnames
        ) != CSV_COLUMNS:
            raise ValueError("En-tête inattendu pour la simulation de streaming")
        first_batch = True
        while batch := _take(reader, batch_size):
            if not first_batch and delay_seconds:
                time.sleep(delay_seconds)
            yield batch
            first_batch = False


def _take(reader: csv.DictReader, batch_size: int) -> list[dict[str, str]]:
    batch = []
    for _ in range(batch_size):
        try:
            batch.append(next(reader))
        except StopIteration:
            break
    return batch


def stream_to_postgres(
    engine: Engine,
    source: Path,
    staging_dir: Path,
    *,
    batch_size: int = 1_000,
    delay_seconds: float = 0.1,
) -> StreamingReport:
    started = time.perf_counter()
    rows_sent = batches = inserted = updated = unchanged = 0
    staging_dir.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="stream-", dir=staging_dir) as temp_dir:
        for batch_number, batch in enumerate(
            iter_micro_batches(source, batch_size, delay_seconds), start=1
        ):
            batch_path = Path(temp_dir) / f"microbatch-{batch_number:06d}.csv"
            with batch_path.open("w", encoding="utf-8", newline="") as file:
                writer = csv.DictWriter(file, fieldnames=CSV_COLUMNS)
                writer.writeheader()
                for row in batch:
                    writer.writerow({key.lower(): value for key, value in row.items()})
            result = upsert_csv(engine, batch_path)
            rows_sent += result.rows_loaded
            inserted += result.inserted
            updated += result.updated
            unchanged += result.unchanged
            batches += 1

    return StreamingReport(
        rows_sent=rows_sent,
        batches=batches,
        counts=UpsertCounts(rows_sent, inserted, updated, unchanged),
        elapsed_seconds=time.perf_counter() - started,
    )
