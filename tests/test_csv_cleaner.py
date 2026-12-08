"""Tests ciblés du nettoyage CSV."""

import csv
import tempfile
import unittest
from pathlib import Path

from src.clean.csv_cleaner import clean_csv
from src.contracts import CSV_COLUMNS, validate_csv_contract
from src.extract.csv_extractor import stage_csv


class CleanCsvTests(unittest.TestCase):
    def write_csv(self, path: Path, rows: list[list[str]]) -> None:
        with path.open("w", encoding="utf-8", newline="") as file:
            writer = csv.writer(file)
            writer.writerow(
                [
                    "datetime_utc", "site", "lat", "lon", "depth", "salinity",
                    "temperature", "DOconc", "DOsat", "pH", "chla", "turbidity",
                    "Tair", "rhumid", "patm", "wspd",
                ]
            )
            writer.writerows(rows)

    def valid_row(self) -> list[str]:
        row = ["2024-01-01T00:00:00Z", "Gull", "39.1", "-74.7"] + [""] * 12
        self.assertEqual(len(row), len(CSV_COLUMNS))
        return row

    def test_preserves_missing_values_and_is_idempotent(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            source = root / "input.csv"
            original = self.valid_row()
            self.write_csv(source, [original])
            source_bytes = source.read_bytes()

            first = clean_csv(source, root / "staging")
            first_bytes = first.output.read_bytes()
            second = clean_csv(source, root / "staging")

            self.assertEqual(first.rows_written, 1)
            self.assertEqual(first.rows_rejected, 0)
            self.assertEqual(first.missing_before["depth"], 1)
            self.assertEqual(first.missing_after["depth"], 1)
            self.assertEqual(first.exact_duplicates_before, 0)
            self.assertEqual(first.exact_duplicates_after, 0)
            self.assertEqual(first_bytes, second.output.read_bytes())
            self.assertEqual(source_bytes, source.read_bytes())

    def test_rejects_invalid_timestamp_with_explicit_reason(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            source = root / "input.csv"
            row = self.valid_row()
            row[0] = "not-a-timestamp"
            self.write_csv(source, [row])

            report = clean_csv(source, root / "staging")

            self.assertEqual(report.rows_read, 1)
            self.assertEqual(report.rows_written, 0)
            self.assertEqual(report.rows_rejected, 1)
            rejected = (root / "staging/rejected/input.csv.rejected.csv").read_text()
            self.assertIn("datetime_utc", rejected)
            self.assertIn("ligne 2", rejected)

    def test_rejects_an_unobserved_header(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            source = root / "input.csv"
            source.write_text("invented_column\nvalue\n", encoding="utf-8")

            with self.assertRaisesRegex(ValueError, "En-tête CSV inattendu"):
                clean_csv(source, root / "staging")

    def test_rejects_rows_with_a_different_field_count(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            source = root / "input.csv"
            row = self.valid_row() + ["unexpected"]
            self.write_csv(source, [row])

            report = clean_csv(source, root / "staging")

            self.assertEqual(report.rows_rejected, 1)
            rejected = (root / "staging/rejected/input.csv.rejected.csv").read_text()
            self.assertIn("nombre de champs", rejected)

    def test_stage_is_an_identical_copy_and_contract_validates_it(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            source = root / "input.csv"
            self.write_csv(source, [self.valid_row()])
            original_bytes = source.read_bytes()

            staged, row_count, digest = stage_csv(source, root / "staging")

            self.assertEqual(staged.read_bytes(), original_bytes)
            self.assertEqual(source.read_bytes(), original_bytes)
            self.assertEqual(row_count, 1)
            self.assertEqual(len(digest), 64)
            self.assertEqual(validate_csv_contract(staged), 1)


if __name__ == "__main__":
    unittest.main()
