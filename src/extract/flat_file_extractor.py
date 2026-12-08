"""Extraction d'un fichier pipe-delimited explicitement simulé depuis le CSV."""

import csv
import hashlib
import os
import tempfile
from pathlib import Path

from src.contracts import CSV_COLUMNS, validate_csv_contract, validate_csv_structure

SIMULATION_MARKER = (
    "# SIMULATED: derived from 971943_v1_marsh_channel_monitoring.csv; "
    "not an original course input"
)


def create_simulated_flat_file(source: Path, output: Path) -> tuple[int, str]:
    """Génère un fixture délimité par | sans modifier le CSV source."""
    row_count = validate_csv_contract(source)
    output.parent.mkdir(parents=True, exist_ok=True)
    fd, temp_name = tempfile.mkstemp(prefix=f".{output.name}.", dir=output.parent)
    temp_path = Path(temp_name)
    digest = hashlib.sha256()
    try:
        with source.open("r", encoding="utf-8-sig", newline="") as source_file:
            reader = csv.DictReader(source_file)
            source_names = {name.lower(): name for name in reader.fieldnames or []}
            with os.fdopen(fd, "w", encoding="utf-8", newline="") as output_file:
                output_file.write(SIMULATION_MARKER + "\n")
                writer = csv.writer(output_file, delimiter="|", lineterminator="\n")
                writer.writerow(CSV_COLUMNS)
                written = 0
                for row in reader:
                    values = [row[source_names[column]] for column in CSV_COLUMNS]
                    writer.writerow(values)
                    written += 1
                output_file.flush()
                os.fsync(output_file.fileno())
        if written != row_count:
            raise ValueError(f"CSV source changed during generation: {written} != {row_count}")
        with temp_path.open("rb") as generated:
            for chunk in iter(lambda: generated.read(1024 * 1024), b""):
                digest.update(chunk)
        os.replace(temp_path, output)
    finally:
        temp_path.unlink(missing_ok=True)
    return row_count, digest.hexdigest()


def stage_flat_file(source: Path, staging_dir: Path) -> tuple[Path, int]:
    """Valide le marqueur et le schéma pipe, puis écrit un CSV canonique en staging."""
    if not source.is_file():
        raise FileNotFoundError(f"Fichier plat introuvable : {source}")
    output_dir = staging_dir / "extracted"
    output_dir.mkdir(parents=True, exist_ok=True)
    output = output_dir / "flat_file_measurements.csv"
    fd, temp_name = tempfile.mkstemp(prefix=".flat-file.", dir=output_dir)
    temp_path = Path(temp_name)
    rows = 0
    try:
        with source.open("r", encoding="utf-8-sig", newline="") as source_file:
            marker = source_file.readline().rstrip("\r\n")
            if marker != SIMULATION_MARKER:
                raise ValueError("Le marqueur du fichier plat simulé est absent ou invalide")
            reader = csv.reader(source_file, delimiter="|")
            try:
                header = next(reader)
            except StopIteration as exc:
                raise ValueError("Fichier plat sans en-tête") from exc
            if tuple(name.lower() for name in header) != CSV_COLUMNS:
                raise ValueError(f"En-tête pipe inattendu : {header!r}")
            with os.fdopen(fd, "w", encoding="utf-8", newline="") as output_file:
                writer = csv.writer(output_file, lineterminator="\n")
                writer.writerow(CSV_COLUMNS)
                for line_number, row in enumerate(reader, start=3):
                    if len(row) != len(CSV_COLUMNS):
                        raise ValueError(
                            f"Ligne {line_number}: {len(row)} champs pipe au lieu de "
                            f"{len(CSV_COLUMNS)}"
                        )
                    writer.writerow(row)
                    rows += 1
                output_file.flush()
                os.fsync(output_file.fileno())
        os.replace(temp_path, output)
    finally:
        temp_path.unlink(missing_ok=True)

    validated_rows = validate_csv_structure(output)
    if validated_rows != rows:
        raise ValueError(f"Nombre de lignes en staging incohérent : {rows} != {validated_rows}")
    return output, rows
