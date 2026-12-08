"""Client paginé de l'API locale simulée."""

import csv
import os
import tempfile
from dataclasses import dataclass
from pathlib import Path

import requests

from src.contracts import CSV_COLUMNS, validate_csv_structure


@dataclass(frozen=True)
class ApiExtract:
    path: Path
    rows: int
    pages: int


def extract_api(
    base_url: str,
    staging_dir: Path,
    *,
    page_size: int = 1000,
    timeout_seconds: float = 30,
) -> ApiExtract:
    if page_size < 1 or page_size > 5000:
        raise ValueError("page_size doit être entre 1 et 5000")
    output_dir = staging_dir / "extracted"
    output_dir.mkdir(parents=True, exist_ok=True)
    output = output_dir / "api_measurements.csv"
    fd, temp_name = tempfile.mkstemp(prefix=".api_measurements.", dir=output_dir)
    temp_path = Path(temp_name)
    total_rows = pages = 0
    try:
        with os.fdopen(fd, "w", encoding="utf-8", newline="") as file:
            writer = csv.DictWriter(file, fieldnames=CSV_COLUMNS)
            writer.writeheader()
            page_number = 1
            expected_total = None
            while True:
                response = requests.get(
                    f"{base_url.rstrip('/')}/measurements",
                    params={"page": page_number, "page_size": page_size},
                    timeout=timeout_seconds,
                )
                response.raise_for_status()
                payload = response.json()
                if not isinstance(payload, dict) or not isinstance(
                    payload.get("items"), list
                ):
                    raise ValueError("Réponse API invalide : champ items absent")
                if payload.get("page") != page_number:
                    raise ValueError(
                        f"Page API inattendue : {payload.get('page')!r}"
                    )
                total = payload.get("total")
                if not isinstance(total, int) or total < 0:
                    raise ValueError("Réponse API invalide : total doit être positif")
                if expected_total is None:
                    expected_total = total
                elif total != expected_total:
                    raise ValueError("Le total API a changé pendant la pagination")
                items = payload["items"]
                for item in items:
                    if not isinstance(item, dict) or set(item) != set(CSV_COLUMNS):
                        raise ValueError("Ligne API non conforme au contrat CSV")
                    writer.writerow(item)
                total_rows += len(items)
                pages += 1
                if total_rows >= expected_total:
                    break
                if not items:
                    raise ValueError("Pagination API interrompue avant le total annoncé")
                page_number += 1
            file.flush()
            os.fsync(file.fileno())
        os.replace(temp_path, output)
    finally:
        temp_path.unlink(missing_ok=True)

    validated_rows = validate_csv_structure(output)
    if validated_rows != total_rows:
        raise ValueError(
            f"Nombre de lignes API incohérent : {total_rows} reçu, "
            f"{validated_rows} écrit"
        )
    return ApiExtract(path=output, rows=total_rows, pages=pages)
