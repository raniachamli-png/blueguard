"""Crée les rôles et bases manquants, sans modifier ni supprimer une base existante."""

import re
import subprocess

from dotenv import dotenv_values

from src.config import PROJECT_ROOT

IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def sql_literal(value: str) -> str:
    if "\n" in value or "\r" in value:
        raise ValueError("Les secrets PostgreSQL ne doivent pas contenir de saut de ligne")
    return "'" + value.replace("'", "''") + "'"


def require_value(values: dict[str, str | None], name: str) -> str:
    value = values.get(name)
    if not value or value.startswith("replace_with_"):
        raise ValueError(f"Définir {name} dans .env avant le provisionnement")
    return value


def main() -> None:
    values = dotenv_values(PROJECT_ROOT / ".env")
    databases = (
        (
            require_value(values, "PGUSER"),
            require_value(values, "PGPASSWORD"),
            require_value(values, "PGDATABASE"),
        ),
        (
            require_value(values, "AIRFLOW_DB_USER"),
            require_value(values, "AIRFLOW_DB_PASSWORD"),
            require_value(values, "AIRFLOW_DB"),
        ),
    )
    statements = []
    for role, password, database in databases:
        for value in (role, database):
            if not IDENTIFIER.fullmatch(value):
                raise ValueError(f"Identifiant PostgreSQL non autorisé : {value!r}")
        statements.extend(
            [
                "SELECT format('CREATE ROLE %I LOGIN PASSWORD %L', "
                f"{sql_literal(role)}, {sql_literal(password)}) "
                "WHERE NOT EXISTS (SELECT 1 FROM pg_roles "
                f"WHERE rolname = {sql_literal(role)})",
                "\\gexec",
                "SELECT format('CREATE DATABASE %I OWNER %I', "
                f"{sql_literal(database)}, {sql_literal(role)}) "
                "WHERE NOT EXISTS (SELECT 1 FROM pg_database "
                f"WHERE datname = {sql_literal(database)})",
                "\\gexec",
            ]
        )
    script = "\n".join(statements) + "\n"
    subprocess.run(
        ["sudo", "-u", "postgres", "psql", "-X", "-v", "ON_ERROR_STOP=1"],
        input=script,
        text=True,
        check=True,
    )
    print("Rôles et bases manquants vérifiés/créés; aucune base existante supprimée.")


if __name__ == "__main__":
    main()
