"""Copie de l'entrée CSV immuable vers la zone de staging."""

import hashlib
import os
import tempfile
from pathlib import Path

from src.contracts import validate_csv_contract


def stage_csv(source: Path, staging_dir: Path) -> tuple[Path, int, str]:
    source = source.resolve()
    staging_dir = staging_dir.resolve()
    if not source.is_file():
        raise FileNotFoundError(f"CSV source introuvable : {source}")
    if source.is_relative_to(staging_dir):
        raise ValueError("La source doit rester hors de data/staging")

    output_dir = staging_dir / "extracted"
    output_dir.mkdir(parents=True, exist_ok=True)
    output = output_dir / source.name
    digest = hashlib.sha256()
    fd, temp_name = tempfile.mkstemp(prefix=f".{source.name}.", dir=output_dir)
    temp_path = Path(temp_name)
    try:
        with source.open("rb") as input_file, os.fdopen(fd, "wb") as staged_file:
            while chunk := input_file.read(1024 * 1024):
                digest.update(chunk)
                staged_file.write(chunk)
            staged_file.flush()
            os.fsync(staged_file.fileno())
        os.replace(temp_path, output)
    finally:
        temp_path.unlink(missing_ok=True)

    row_count = validate_csv_contract(output)
    return output, row_count, digest.hexdigest()
