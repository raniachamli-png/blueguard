"""Tests du format plat simulé et de son contrat de staging."""

import csv
import tempfile
import unittest
from pathlib import Path

from src.contracts import CSV_COLUMNS
from src.extract.flat_file_extractor import (
    SIMULATION_MARKER,
    create_simulated_flat_file,
    stage_flat_file,
)


class FlatFileTests(unittest.TestCase):
    def test_simulated_pipe_file_round_trips_into_canonical_staging(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            source = root / "source.csv"
            original_row = [
                "2024-01-01T00:00:00Z",
                "Gull",
                "39.1",
                "-74.7",
                *[""] * 12,
            ]
            with source.open("w", encoding="utf-8", newline="") as file:
                writer = csv.writer(file)
                writer.writerow(CSV_COLUMNS)
                writer.writerow(original_row)

            flat_file = root / "data/simulated/input.psv"
            rows, digest = create_simulated_flat_file(source, flat_file)
            staged, staged_rows = stage_flat_file(flat_file, root / "staging")

            self.assertEqual((rows, staged_rows), (1, 1))
            self.assertEqual(len(digest), 64)
            self.assertEqual(flat_file.read_text().splitlines()[0], SIMULATION_MARKER)
            with staged.open(encoding="utf-8", newline="") as file:
                self.assertEqual(list(csv.reader(file)), [list(CSV_COLUMNS), original_row])

    def test_refuses_unmarked_flat_file(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            source = root / "input.psv"
            source.write_text("|".join(CSV_COLUMNS) + "\n", encoding="utf-8")

            with self.assertRaisesRegex(ValueError, "marqueur"):
                stage_flat_file(source, root / "staging")


if __name__ == "__main__":
    unittest.main()
