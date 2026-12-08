"""Nettoyage déterministe du CSV sans modifier les données brutes."""

import csv
import hashlib
import logging
import os
import tempfile
from dataclasses import dataclass
from datetime import timezone
from decimal import Decimal, InvalidOperation
from pathlib import Path

from pydantic import ValidationError

from src.contracts import CSV_COLUMNS, NUMERIC_COLUMNS, REQUIRED_COLUMNS, MarshRecord

LOGGER = logging.getLogger(__name__)


@dataclass(frozen=True)
class CleanReport:
    source: Path
    output: Path
    rows_read: int
    rows_written: int
    rows_rejected: int
    missing_before: dict[str, int]
    missing_after: dict[str, int]
    exact_duplicates_before: int
    exact_duplicates_after: int


def _format_timestamp(value) -> str:
    utc_value = value.astimezone(timezone.utc)
    return utc_value.isoformat().replace("+00:00", "Z")


def _clean_record(row: dict[str, str]) -> tuple[dict[str, str], MarshRecord]:
    normalized = {key.lower(): value for key, value in row.items() if key is not None}
    for key in NUMERIC_COLUMNS:
        if normalized[key] == "":
            normalized[key] = None
        else:
            try:
                number = Decimal(normalized[key])
            except InvalidOperation as exc:
                raise ValueError(f"{key}: valeur numérique invalide {normalized[key]!r}") from exc
            if not number.is_finite():
                raise ValueError(f"{key}: la valeur doit être finie")
            normalized[key] = number

    record = MarshRecord.model_validate(normalized)
    output = {
        column: (
            _format_timestamp(getattr(record, column))
            if column == "datetime_utc"
            else "" if getattr(record, column) is None
            else str(getattr(record, column))
        )
        for column in CSV_COLUMNS
    }
    return output, record


def clean_csv(source: Path, staging_dir: Path) -> CleanReport:
    """Valide et convertit le CSV vers une copie déterministe dans staging."""
    source = source.resolve()
    staging_dir = staging_dir.resolve()
    if not source.is_file():
        raise FileNotFoundError(f"CSV source introuvable : {source}")
    if source.is_relative_to(staging_dir) and not source.is_relative_to(
        staging_dir / "extracted"
    ):
        raise ValueError(
            "La source dans data/staging doit provenir du sous-dossier extracted"
        )

    output_dir = staging_dir / "cleaned"
    rejected_dir = staging_dir / "rejected"
    output_dir.mkdir(parents=True, exist_ok=True)
    output = output_dir / source.name

    with source.open("r", encoding="utf-8-sig", newline="") as raw_file:
        reader = csv.DictReader(raw_file)
        if reader.fieldnames is None:
            raise ValueError(f"CSV vide ou sans en-tête : {source}")
        normalized_header = [name.lower() for name in reader.fieldnames]
        if tuple(normalized_header) != CSV_COLUMNS:
            raise ValueError(
                "En-tête CSV inattendu. "
                f"Attendu {CSV_COLUMNS!r}, observé {tuple(normalized_header)!r}"
            )
        source_column_names = {
            name.lower(): name for name in reader.fieldnames
        }

        missing_before = {column: 0 for column in CSV_COLUMNS}
        missing_after = {column: 0 for column in CSV_COLUMNS}
        hashes_before: set[bytes] = set()
        hashes_after: set[bytes] = set()
        exact_duplicates_before = exact_duplicates_after = 0
        rows_read = rows_written = rows_rejected = 0
        rejected_file = None
        rejected_writer = None
        temp_path = None
        try:
            fd, temp_name = tempfile.mkstemp(
                prefix=f".{source.name}.", suffix=".tmp", dir=output_dir
            )
            temp_path = Path(temp_name)
            with os.fdopen(fd, "w", encoding="utf-8", newline="") as clean_file:
                writer = csv.DictWriter(clean_file, fieldnames=CSV_COLUMNS)
                writer.writeheader()
                for line_number, row in enumerate(reader, start=2):
                    rows_read += 1
                    original_values = [row.get(name) or "" for name in reader.fieldnames]
                    source_hash = hashlib.sha256(
                        "\x1f".join(original_values).encode("utf-8")
                    ).digest()
                    if source_hash in hashes_before:
                        exact_duplicates_before += 1
                    else:
                        hashes_before.add(source_hash)
                    for column in CSV_COLUMNS:
                        original_name = source_column_names[column]
                        if row.get(original_name) in ("", None):
                            missing_before[column] += 1
                    try:
                        if None in row or any(
                            row.get(name) is None for name in reader.fieldnames
                        ):
                            raise ValueError(
                                f"ligne avec un nombre de champs différent de {len(CSV_COLUMNS)}"
                            )
                        cleaned, record = _clean_record(row)
                    except (ValidationError, ValueError) as exc:
                        rows_rejected += 1
                        if rejected_writer is None:
                            rejected_dir.mkdir(parents=True, exist_ok=True)
                            rejected_file = (
                                rejected_dir / f"{source.name}.rejected.csv"
                            ).open("w", encoding="utf-8", newline="")
                            rejected_writer = csv.DictWriter(
                                rejected_file,
                                fieldnames=reader.fieldnames
                                + ["_extra_fields", "_reject_reason"],
                            )
                            rejected_writer.writeheader()
                        rejected_row = {
                            name: row.get(name, "") for name in reader.fieldnames
                        }
                        rejected_row["_extra_fields"] = repr(row.get(None, ""))
                        rejected_row["_reject_reason"] = (
                            f"ligne {line_number}: {exc}"
                        )
                        rejected_writer.writerow(
                            rejected_row
                        )
                        continue

                    for column in CSV_COLUMNS:
                        if getattr(record, column) is None:
                            missing_after[column] += 1
                    cleaned_hash = hashlib.sha256(
                        "\x1f".join(cleaned[column] for column in CSV_COLUMNS).encode(
                            "utf-8"
                        )
                    ).digest()
                    if cleaned_hash in hashes_after:
                        exact_duplicates_after += 1
                    else:
                        hashes_after.add(cleaned_hash)
                    writer.writerow(cleaned)
                    rows_written += 1
                clean_file.flush()
                os.fsync(clean_file.fileno())
            os.replace(temp_path, output)
            temp_path = None
        finally:
            if rejected_file is not None:
                rejected_file.close()
            if temp_path is not None:
                temp_path.unlink(missing_ok=True)

    report = CleanReport(
        source=source,
        output=output,
        rows_read=rows_read,
        rows_written=rows_written,
        rows_rejected=rows_rejected,
        missing_before={name: count for name, count in missing_before.items() if count},
        missing_after={name: count for name, count in missing_after.items() if count},
        exact_duplicates_before=exact_duplicates_before,
        exact_duplicates_after=exact_duplicates_after,
    )
    LOGGER.info(
        "clean_csv SUCCESS source=%s read=%d written=%d rejected=%d",
        source,
        report.rows_read,
        report.rows_written,
        report.rows_rejected,
    )
    return report
