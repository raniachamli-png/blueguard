"""Tests de pagination de l'API locale simulée."""

import csv
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import requests
from fastapi.testclient import TestClient

from src.api_client import extract_api
from src.api_server import create_app
from src.contracts import CSV_COLUMNS


class LocalApiTests(unittest.TestCase):
    def test_api_pages_over_the_actual_csv_records(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            source = Path(tmp) / "measurements.csv"
            with source.open("w", encoding="utf-8", newline="") as file:
                writer = csv.writer(file)
                writer.writerow(
                    [
                        "datetime_utc", "site", "lat", "lon", "depth", "salinity",
                        "temperature", "DOconc", "DOsat", "pH", "chla", "turbidity",
                        "Tair", "rhumid", "patm", "wspd",
                    ]
                )
                writer.writerow(
                    ["2024-01-01T00:00:00Z", "Gull", "39.1", "-74.7"] + [""] * 12
                )
                writer.writerow(
                    ["2024-01-01T00:10:00Z", "North", "39.2", "-74.8"] + [""] * 12
                )

            with TestClient(create_app(source)) as client:
                health = client.get("/health")
                first = client.get("/measurements", params={"page": 1, "page_size": 1})
                second = client.get("/measurements", params={"page": 2, "page_size": 1})

            self.assertEqual(health.status_code, 200)
            self.assertEqual(health.json()["status"], "ok")
            self.assertEqual(first.status_code, 200)
            self.assertEqual(second.status_code, 200)
            self.assertEqual(first.json()["total"], 2)
            self.assertEqual(first.json()["items"][0]["site"], "Gull")
            self.assertEqual(second.json()["items"][0]["site"], "North")

    def test_api_client_writes_all_pages_to_staging(self) -> None:
        rows = [
            dict.fromkeys(CSV_COLUMNS, ""),
            dict.fromkeys(CSV_COLUMNS, ""),
        ]
        rows[0].update(datetime_utc="2024-01-01T00:00:00Z", site="Gull")
        rows[1].update(datetime_utc="2024-01-01T00:10:00Z", site="North")

        class Response:
            def __init__(self, payload: dict) -> None:
                self.payload = payload

            def raise_for_status(self) -> None:
                return None

            def json(self) -> dict:
                return self.payload

        responses = [
            Response({"items": rows[:1], "page": 1, "page_size": 1, "total": 2}),
            Response({"items": rows[1:], "page": 2, "page_size": 1, "total": 2}),
        ]
        with tempfile.TemporaryDirectory() as tmp, patch(
            "src.api_client.requests.get", side_effect=responses
        ):
            result = extract_api("http://local.test", Path(tmp), page_size=1)
            with result.path.open(encoding="utf-8", newline="") as file:
                output_rows = list(csv.DictReader(file))

        self.assertEqual((result.rows, result.pages), (2, 2))
        self.assertEqual([row["site"] for row in output_rows], ["Gull", "North"])

    def test_api_client_surfaces_timeout(self) -> None:
        with tempfile.TemporaryDirectory() as tmp, patch(
            "src.api_client.requests.get", side_effect=requests.Timeout("simulated")
        ):
            with self.assertRaises(requests.Timeout):
                extract_api("http://local.test", Path(tmp), timeout_seconds=0.01)


if __name__ == "__main__":
    unittest.main()
