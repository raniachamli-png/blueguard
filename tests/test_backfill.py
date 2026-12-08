"""Tests de sélection d'une partition UTC sans modification du source."""

import csv
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

from src.backfill import extract_csv_partition


class BackfillTests(unittest.TestCase):
    def test_partition_uses_half_open_utc_interval(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            source = root / "input.csv"
            columns = [
                "datetime_utc", "site", "lat", "lon", "depth", "salinity",
                "temperature", "DOconc", "DOsat", "pH", "chla", "turbidity",
                "Tair", "rhumid", "patm", "wspd",
            ]
            with source.open("w", encoding="utf-8", newline="") as file:
                writer = csv.writer(file)
                writer.writerow(columns)
                writer.writerow(["2024-01-01T23:59:00Z", "Gull", "39.1", "-74.7"] + [""] * 12)
                writer.writerow(["2024-01-02T00:00:00Z", "North", "39.2", "-74.8"] + [""] * 12)
                writer.writerow(["2024-01-02T00:01:00Z", "South", "39.3", "-74.9"] + [""] * 12)
            before = source.read_bytes()

            partition, count = extract_csv_partition(
                source,
                root / "staging",
                datetime(2024, 1, 2, tzinfo=timezone.utc),
                datetime(2024, 1, 3, tzinfo=timezone.utc),
            )

            with partition.open(encoding="utf-8", newline="") as file:
                rows = list(csv.DictReader(file))
            self.assertEqual(count, 2)
            self.assertEqual([row["site"] for row in rows], ["North", "South"])
            self.assertEqual(source.read_bytes(), before)


if __name__ == "__main__":
    unittest.main()
