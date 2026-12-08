"""Tests PostgreSQL opt-in sur tables temporaires uniquement."""

import csv
import os
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

from sqlalchemy import URL, create_engine, text

from src.config import Settings
from src.contracts import CSV_COLUMNS
from src.extract.sql_extractor import (
    extract_sql_incremental,
    get_sql_partition_bounds,
)
from src.load.postgres import load_raw_csv, upsert_csv
from src.pipeline_runs import finish_run, start_run
from src.transform.aggregate import aggregate_all, validate_aggregate_quality
from src.transform.elt import run_elt


@unittest.skipUnless(
    os.getenv("RUN_POSTGRES_TESTS") == "1",
    "définir RUN_POSTGRES_TESTS=1 pour les tests PostgreSQL locaux",
)
class PostgresIntegrationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        settings = Settings.load()
        if not settings.pg_password:
            raise RuntimeError("PGPASSWORD doit être défini pour ce test local")
        url = URL.create(
            "postgresql+psycopg2",
            username=settings.pg_user,
            password=settings.pg_password,
            host=settings.pg_host,
            port=settings.pg_port,
            database=settings.pg_database,
        )
        cls.engine = create_engine(url, pool_size=1, max_overflow=0)
        with cls.engine.begin() as connection:
            connection.exec_driver_sql(
                """
                CREATE TEMP TABLE marsh_measurements (
                    datetime_utc TIMESTAMPTZ NOT NULL,
                    site TEXT NOT NULL,
                    lat NUMERIC NOT NULL, lon NUMERIC NOT NULL,
                    depth NUMERIC, salinity NUMERIC, temperature NUMERIC,
                    doconc NUMERIC, dosat NUMERIC, ph NUMERIC, chla NUMERIC,
                    turbidity NUMERIC, tair NUMERIC, rhumid NUMERIC, patm NUMERIC,
                    wspd NUMERIC,
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                    PRIMARY KEY (datetime_utc, site)
                )
                """
            )
            connection.exec_driver_sql(
                """
                CREATE TEMP TABLE marsh_measurements_raw (
                    datetime_utc TEXT NOT NULL, site TEXT NOT NULL,
                    lat TEXT NOT NULL, lon TEXT NOT NULL, depth TEXT,
                    salinity TEXT, temperature TEXT, doconc TEXT, dosat TEXT,
                    ph TEXT, chla TEXT, turbidity TEXT, tair TEXT, rhumid TEXT,
                    patm TEXT, wspd TEXT, source_file TEXT NOT NULL,
                    loaded_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                    PRIMARY KEY (datetime_utc, site)
                )
                """
            )
            connection.exec_driver_sql(
                """
                CREATE TEMP TABLE pipeline_runs (
                    run_id TEXT PRIMARY KEY,
                    dag_id TEXT NOT NULL,
                    started_at TIMESTAMPTZ NOT NULL,
                    ended_at TIMESTAMPTZ,
                    status TEXT NOT NULL,
                    rows_processed BIGINT NOT NULL DEFAULT 0
                )
                """
            )
            connection.exec_driver_sql(
                """
                CREATE TEMP TABLE marsh_daily_counts (
                    day_utc DATE NOT NULL,
                    site TEXT NOT NULL,
                    observation_count BIGINT NOT NULL,
                    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
                    PRIMARY KEY (day_utc, site)
                )
                """
            )

    @classmethod
    def tearDownClass(cls) -> None:
        cls.engine.dispose()

    def write_csv(self, path: Path, *, lat: str = "39.1", timestamp: str = "2024-01-01T00:00:00Z") -> None:
        row = [timestamp, "Gull", lat, "-74.7", *[""] * 12]
        with path.open("w", encoding="utf-8", newline="") as file:
            writer = csv.writer(file)
            writer.writerow(CSV_COLUMNS)
            writer.writerow(row)

    def test_upsert_is_idempotent_and_updates_changed_values(self) -> None:
        with self.engine.begin() as connection:
            connection.exec_driver_sql("TRUNCATE marsh_measurements")
        with tempfile.TemporaryDirectory() as tmp:
            source = Path(tmp) / "measurements.csv"
            self.write_csv(source)

            first = upsert_csv(self.engine, source)
            second = upsert_csv(self.engine, source)
            self.write_csv(source, lat="39.2")
            third = upsert_csv(self.engine, source)

        self.assertEqual((first.inserted, first.updated, first.unchanged), (1, 0, 0))
        self.assertEqual((second.inserted, second.updated, second.unchanged), (0, 0, 1))
        self.assertEqual((third.inserted, third.updated, third.unchanged), (0, 1, 0))

    def test_aggregate_and_quality_check_cover_the_loaded_rows(self) -> None:
        with self.engine.begin() as connection:
            connection.exec_driver_sql(
                "TRUNCATE marsh_measurements, marsh_daily_counts"
            )
        with tempfile.TemporaryDirectory() as tmp:
            source = Path(tmp) / "measurements.csv"
            self.write_csv(source)
            upsert_csv(self.engine, source)

        changed_rows = aggregate_all(self.engine)
        quality_result = validate_aggregate_quality(self.engine, expected_rows=1)

        self.assertEqual(changed_rows, 1)
        self.assertEqual(quality_result["status"], "passed")
        self.assertEqual(quality_result["aggregated_observations"], 1)

    def test_raw_loader_preserves_text_and_contract_rejects_bad_timestamp(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            source = Path(tmp) / "measurements.csv"
            self.write_csv(source)
            result = load_raw_csv(self.engine, source)
            self.assertEqual((result.inserted, result.rows_loaded), (1, 1))

            self.write_csv(source, timestamp="not-a-timestamp")
            with self.assertRaisesRegex(ValueError, "contrat violé"):
                upsert_csv(self.engine, source)

    def test_sql_extractor_reads_only_the_requested_half_open_partition(self) -> None:
        with self.engine.begin() as connection:
            connection.exec_driver_sql("TRUNCATE marsh_measurements_raw")
            connection.execute(
                text(
                    """
                    INSERT INTO marsh_measurements_raw
                    (datetime_utc, site, lat, lon, source_file)
                    VALUES ('2024-01-02T00:00:00Z', 'Gull', '39.1', '-74.7', 'test')
                    """
                )
            )
        partition_start, partition_end = get_sql_partition_bounds(self.engine)
        self.assertEqual(
            partition_start,
            datetime(2024, 1, 2, tzinfo=timezone.utc),
        )
        self.assertEqual(
            partition_end,
            datetime(2024, 1, 2, 0, 0, 0, 1, tzinfo=timezone.utc),
        )
        with tempfile.TemporaryDirectory() as tmp:
            path, rows, watermark = extract_sql_incremental(
                self.engine,
                Path(tmp),
                datetime(2024, 1, 2, tzinfo=timezone.utc),
                datetime(2024, 1, 3, tzinfo=timezone.utc),
            )
            self.assertEqual(rows, 1)
            self.assertEqual(watermark, datetime(2024, 1, 2, tzinfo=timezone.utc))
            with path.open(encoding="utf-8", newline="") as file:
                self.assertEqual(sum(1 for _ in csv.DictReader(file)), 1)

    def test_elt_counts_selected_rows_even_when_upsert_is_unchanged(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            source = Path(tmp) / "measurements.csv"
            row = [
                "2024-05-01T00:00:00Z",
                "Gull",
                "39.1",
                "-74.7",
                *[""] * 8,
                "25",
                "77",
                "1014",
                "5.5",
            ]
            with source.open("w", encoding="utf-8", newline="") as file:
                writer = csv.writer(file)
                writer.writerow(CSV_COLUMNS)
                writer.writerow(row)

            start = datetime(2024, 5, 1, tzinfo=timezone.utc)
            end = datetime(2024, 5, 2, tzinfo=timezone.utc)
            first = run_elt(self.engine, source, start, end)
            second = run_elt(self.engine, source, start, end)

        self.assertEqual(first.transformed_rows, 1)
        self.assertEqual(second.transformed_rows, 1)
        self.assertEqual(second.raw_counts.unchanged, 1)

    def test_failed_pipeline_run_is_recorded_as_terminal(self) -> None:
        run_id = "backfill-failure-test"
        start_run(self.engine, run_id, "dag_backfill_demo")
        finish_run(self.engine, run_id, "FAILED", 167)
        with self.engine.connect() as connection:
            status, rows_processed, ended_at = connection.execute(
                text(
                    "SELECT status, rows_processed, ended_at FROM pipeline_runs "
                    "WHERE run_id = :run_id"
                ),
                {"run_id": run_id},
            ).one()

        self.assertEqual(status, "FAILED")
        self.assertEqual(rows_processed, 167)
        self.assertIsNotNone(ended_at)


if __name__ == "__main__":
    unittest.main()
