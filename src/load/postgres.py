"""Chargement idempotent par staging temporaire et UPSERT PostgreSQL."""

import csv
from dataclasses import dataclass
from pathlib import Path

from psycopg2.extras import execute_values
from sqlalchemy.engine import Engine

from src.contracts import CSV_COLUMNS, validate_csv_contract, validate_csv_structure

TABLES = {
    "marsh_measurements": CSV_COLUMNS,
}


@dataclass(frozen=True)
class UpsertCounts:
    rows_loaded: int
    inserted: int
    updated: int
    unchanged: int


def upsert_csv(
    engine: Engine,
    csv_path: Path,
    *,
    table: str = "marsh_measurements",
) -> UpsertCounts:
    if table not in TABLES:
        raise ValueError(f"Table cible non autorisée : {table}")
    row_count = validate_csv_contract(csv_path)
    target_columns = TABLES[table]
    insert_columns = ", ".join(target_columns)
    placeholders = "(" + ", ".join(["%s"] * len(target_columns)) + ")"
    comparison = ", ".join(f"target.{column}" for column in CSV_COLUMNS)
    staged_comparison = ", ".join(f"stage.{column}" for column in CSV_COLUMNS)
    update_columns = [
        column for column in CSV_COLUMNS if column not in ("datetime_utc", "site")
    ]
    update_set = ", ".join(
        f"{column} = EXCLUDED.{column}" for column in update_columns
    )
    with engine.begin() as connection:
        raw_connection = connection.connection.driver_connection
        with raw_connection.cursor() as cursor:
            cursor.execute(
                f"CREATE TEMP TABLE stage_measurements "
                f"(LIKE {table} INCLUDING DEFAULTS) ON COMMIT DROP"
            )
            with csv_path.open("r", encoding="utf-8-sig", newline="") as file:
                reader = csv.DictReader(file)
                batch = []
                for row in reader:
                    values = tuple(row[name] or None for name in reader.fieldnames)
                    batch.append(values)
                    if len(batch) == 2_000:
                        execute_values(
                            cursor,
                            f"INSERT INTO stage_measurements ({insert_columns}) VALUES %s",
                            batch,
                            template=placeholders,
                            page_size=2_000,
                        )
                        batch.clear()
                if batch:
                    execute_values(
                        cursor,
                        f"INSERT INTO stage_measurements ({insert_columns}) VALUES %s",
                        batch,
                        template=placeholders,
                        page_size=2_000,
                    )

            cursor.execute(
                f"SELECT count(*) FROM stage_measurements stage "
                f"JOIN {table} target USING (datetime_utc, site)"
            )
            existing = int(cursor.fetchone()[0])
            cursor.execute(
                f"SELECT count(*) FROM stage_measurements stage "
                f"JOIN {table} target USING (datetime_utc, site) "
                f"WHERE ROW({comparison}) IS DISTINCT FROM ROW({staged_comparison})"
            )
            updated = int(cursor.fetchone()[0])
            cursor.execute(
                f"INSERT INTO {table} ({insert_columns}) "
                f"SELECT {insert_columns} FROM stage_measurements "
                "ON CONFLICT (datetime_utc, site) DO UPDATE SET "
                f"{update_set} "
                "WHERE ROW("
                + ", ".join(f"{table}.{column}" for column in update_columns)
                + ") IS DISTINCT FROM ROW("
                + ", ".join(f"EXCLUDED.{column}" for column in update_columns)
                + ")"
            )

    unchanged = existing - updated
    return UpsertCounts(
        rows_loaded=row_count,
        inserted=row_count - existing,
        updated=updated,
        unchanged=unchanged,
    )


def load_raw_csv(engine: Engine, csv_path: Path) -> UpsertCounts:
    """Charge les champs source comme texte, sans conversion métier."""
    row_count = validate_csv_structure(csv_path)
    target_columns = CSV_COLUMNS + ("source_file",)
    insert_columns = ", ".join(target_columns)
    placeholders = "(" + ", ".join(["%s"] * len(target_columns)) + ")"
    update_columns = tuple(column for column in CSV_COLUMNS if column not in ("datetime_utc", "site"))
    comparison = ", ".join(f"target.{column}" for column in update_columns)
    staged_comparison = ", ".join(f"stage.{column}" for column in update_columns)
    update_set = ", ".join(
        f"{column} = EXCLUDED.{column}" for column in update_columns
    )
    update_set += ", source_file = EXCLUDED.source_file, loaded_at = now()"

    with engine.begin() as connection:
        raw_connection = connection.connection.driver_connection
        with raw_connection.cursor() as cursor:
            cursor.execute(
                "CREATE TEMP TABLE stage_raw_measurements "
                "(LIKE marsh_measurements_raw INCLUDING DEFAULTS) ON COMMIT DROP"
            )
            with csv_path.open("r", encoding="utf-8-sig", newline="") as file:
                reader = csv.DictReader(file)
                batch = []
                source_names = {name.lower(): name for name in reader.fieldnames or []}
                for row in reader:
                    values = tuple(
                        row[source_names[column]] for column in CSV_COLUMNS
                    ) + (csv_path.name,)
                    batch.append(values)
                    if len(batch) == 2_000:
                        execute_values(
                            cursor,
                            f"INSERT INTO stage_raw_measurements ({insert_columns}) VALUES %s",
                            batch,
                            template=placeholders,
                            page_size=2_000,
                        )
                        batch.clear()
                if batch:
                    execute_values(
                        cursor,
                        f"INSERT INTO stage_raw_measurements ({insert_columns}) VALUES %s",
                        batch,
                        template=placeholders,
                        page_size=2_000,
                    )

            cursor.execute(
                "SELECT count(*) FROM stage_raw_measurements stage "
                "JOIN marsh_measurements_raw target USING (datetime_utc, site)"
            )
            existing = int(cursor.fetchone()[0])
            cursor.execute(
                "SELECT count(*) FROM stage_raw_measurements stage "
                "JOIN marsh_measurements_raw target USING (datetime_utc, site) "
                f"WHERE ROW({comparison}) IS DISTINCT FROM ROW({staged_comparison})"
            )
            updated = int(cursor.fetchone()[0])
            cursor.execute(
                "INSERT INTO marsh_measurements_raw ({insert_columns}) "
                "SELECT {insert_columns} FROM stage_raw_measurements "
                "ON CONFLICT (datetime_utc, site) DO UPDATE SET {update_set} "
                "WHERE ROW({comparison}) IS DISTINCT FROM ROW({staged_comparison})"
                .format(
                    insert_columns=insert_columns,
                    update_set=update_set,
                    comparison=", ".join(
                        f"marsh_measurements_raw.{column}" for column in update_columns
                    ),
                    staged_comparison=", ".join(
                        f"EXCLUDED.{column}" for column in update_columns
                    ),
                )
            )

    return UpsertCounts(
        rows_loaded=row_count,
        inserted=row_count - existing,
        updated=updated,
        unchanged=existing - updated,
    )
