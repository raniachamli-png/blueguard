"""Tests de micro-batchs à partir du format CSV observé."""

import csv
import tempfile
import unittest
from pathlib import Path

from src.streaming import iter_micro_batches


class StreamingTests(unittest.TestCase):
    def test_micro_batches_preserve_all_rows_in_order(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "input.csv"
            with path.open("w", encoding="utf-8", newline="") as file:
                writer = csv.writer(file)
                writer.writerow(
                    [
                        "datetime_utc", "site", "lat", "lon", "depth", "salinity",
                        "temperature", "DOconc", "DOsat", "pH", "chla", "turbidity",
                        "Tair", "rhumid", "patm", "wspd",
                    ]
                )
                writer.writerow(["2024-01-01T00:00:00Z", "Gull", "39.1", "-74.7"] + [""] * 12)
                writer.writerow(["2024-01-01T00:10:00Z", "North", "39.2", "-74.8"] + [""] * 12)
                writer.writerow(["2024-01-01T00:20:00Z", "South", "39.3", "-74.9"] + [""] * 12)

            batches = list(iter_micro_batches(path, batch_size=2, delay_seconds=0))

        self.assertEqual([len(batch) for batch in batches], [2, 1])
        self.assertEqual(
            [row["site"] for batch in batches for row in batch],
            ["Gull", "North", "South"],
        )


if __name__ == "__main__":
    unittest.main()
