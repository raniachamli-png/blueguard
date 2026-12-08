"""Démontre deux sources indépendantes vers une même zone de staging."""

import argparse
import logging
from pathlib import Path

from src.clean.csv_cleaner import clean_csv
from src.config import PROJECT_ROOT, Settings
from src.extract.csv_extractor import stage_csv
from src.extract.flat_file_extractor import (
    create_simulated_flat_file,
    stage_flat_file,
)
from src.logger import configure_logging, log_event


def main() -> None:
    settings = Settings.load()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--source",
        type=Path,
        default=settings.raw_data_dir / "971943_v1_marsh_channel_monitoring.csv",
    )
    parser.add_argument(
        "--flat-file",
        type=Path,
        default=PROJECT_ROOT
        / "data/simulated/971943_v1_marsh_channel_monitoring.simulated.psv",
    )
    args = parser.parse_args()
    logger = configure_logging(PROJECT_ROOT / "logs")
    dag_id = "demo_source_decoupling"
    run_id = "manual"

    def run_step(task_id: str, action):
        log_event(
            logger,
            dag_id=dag_id,
            task_id=task_id,
            run_id=run_id,
            status="START",
            message="starting source branch",
        )
        try:
            result = action()
        except Exception as exc:
            log_event(
                logger,
                dag_id=dag_id,
                task_id=task_id,
                run_id=run_id,
                status="ERROR",
                message=f"branch failed; error_type={type(exc).__name__}",
                level=logging.ERROR,
            )
            raise
        log_event(
            logger,
            dag_id=dag_id,
            task_id=task_id,
            run_id=run_id,
            status="SUCCESS",
            message="source branch completed",
        )
        return result

    csv_stage, csv_rows, _ = run_step(
        "extract_csv", lambda: stage_csv(args.source, settings.staging_data_dir)
    )
    csv_clean = run_step(
        "clean_csv",
        lambda: clean_csv(csv_stage, settings.staging_data_dir),
    )

    flat_rows, flat_digest = run_step(
        "generate_simulated_flat_file",
        lambda: create_simulated_flat_file(args.source, args.flat_file),
    )
    flat_stage, staged_flat_rows = run_step(
        "extract_flat_file",
        lambda: stage_flat_file(args.flat_file, settings.staging_data_dir),
    )
    flat_clean = run_step(
        "clean_flat_file",
        lambda: clean_csv(flat_stage, settings.staging_data_dir),
    )

    print(f"CSV staging/cleaning: {csv_rows}/{csv_clean.rows_written} lignes")
    print(
        "Fichier plat simulé/staging/cleaning: "
        f"{flat_rows}/{staged_flat_rows}/{flat_clean.rows_written} lignes"
    )
    print(f"Fichier simulé: {args.flat_file} (SHA-256 {flat_digest})")
    print("Les branches ne dépendent pas l'une de l'autre après leur entrée en staging.")


if __name__ == "__main__":
    main()
