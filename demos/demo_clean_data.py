"""Démo réelle du nettoyage validé du CSV Marsh."""

import argparse
import logging
import os
from pathlib import Path

from dotenv import load_dotenv

from src.clean.csv_cleaner import clean_csv
from src.extract.csv_extractor import stage_csv

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def main() -> None:
    load_dotenv(PROJECT_ROOT / ".env")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--source",
        type=Path,
        default=Path(os.getenv("RAW_DATA_DIR", PROJECT_ROOT / "data/raw"))
        / "971943_v1_marsh_channel_monitoring.csv",
    )
    parser.add_argument(
        "--staging",
        type=Path,
        default=Path(os.getenv("STAGING_DATA_DIR", PROJECT_ROOT / "data/staging")),
    )
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")

    staged_source, staged_rows, source_sha256 = stage_csv(args.source, args.staging)
    report = clean_csv(staged_source, args.staging)
    print(f"Source raw (lecture seule) : {args.source}")
    print(f"Copie de staging : {staged_source}")
    print(f"Contrat d'entrée validé : {staged_rows} lignes, SHA-256 {source_sha256}")
    print(f"Sortie staging : {report.output}")
    print(f"Lignes lues/écrites/rejetées : {report.rows_read}/{report.rows_written}/{report.rows_rejected}")
    print(f"Valeurs manquantes avant : {report.missing_before}")
    print(f"Valeurs manquantes après : {report.missing_after}")
    print(
        "Doublons exacts avant/après : "
        f"{report.exact_duplicates_before}/{report.exact_duplicates_after}"
    )


if __name__ == "__main__":
    main()
