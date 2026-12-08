"""Crée le schéma métier et seed le CSV réel dans la table brute."""

from pathlib import Path

from sqlalchemy import text

from src.config import PROJECT_ROOT, Settings
from src.db import create_marsh_engine, test_connection
from src.load.postgres import load_raw_csv


def main() -> None:
    settings = Settings.load()
    engine = create_marsh_engine(settings)
    try:
        if test_connection(engine) != 1:
            raise RuntimeError("Le test SELECT 1 PostgreSQL a échoué")
        ddl = (PROJECT_ROOT / "sql" / "create_tables.sql").read_text(
            encoding="utf-8"
        )
        with engine.begin() as connection:
            connection.exec_driver_sql(ddl)
        source = settings.raw_data_dir / "971943_v1_marsh_channel_monitoring.csv"
        result = load_raw_csv(engine, source)
    finally:
        engine.dispose()
    print("Connexion PostgreSQL validée par SELECT 1.")
    print(
        f"Seed réel de marsh_measurements_raw : {result.rows_loaded} lignes, "
        f"{result.inserted} insérées, {result.updated} modifiées, "
        f"{result.unchanged} inchangées."
    )


if __name__ == "__main__":
    main()
