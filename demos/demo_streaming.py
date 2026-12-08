"""Démo de traitement micro-batch; ce n'est pas du streaming natif Airflow."""

import argparse
from pathlib import Path

from dotenv import load_dotenv

from src.config import PROJECT_ROOT, Settings
from src.db import create_marsh_engine
from src.streaming import stream_to_postgres


def main() -> None:
    load_dotenv(PROJECT_ROOT / ".env")
    settings = Settings.load()
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--source",
        type=Path,
        default=settings.raw_data_dir / "971943_v1_marsh_channel_monitoring.csv",
    )
    parser.add_argument("--batch-size", type=int, default=1000)
    parser.add_argument("--delay-seconds", type=float, default=0.1)
    args = parser.parse_args()
    engine = create_marsh_engine(settings)
    try:
        result = stream_to_postgres(
            engine,
            args.source,
            settings.staging_data_dir / "streaming",
            batch_size=args.batch_size,
            delay_seconds=args.delay_seconds,
        )
    finally:
        engine.dispose()
    print(
        f"Simulation micro-batch: {result.rows_sent} lignes, {result.batches} lots, "
        f"{result.elapsed_seconds:.3f}s; insérées={result.counts.inserted}, "
        f"mises à jour={result.counts.updated}, inchangées={result.counts.unchanged}"
    )
    print("Airflow orchestre ces lots; ce n'est pas un moteur de streaming.")


if __name__ == "__main__":
    main()
