"""Lance la CLI Airflow avec l'environnement du projet et PostgreSQL."""

import os
import sys

from sqlalchemy import URL

from src.config import PROJECT_ROOT, Settings


def main() -> None:
    if len(sys.argv) < 2:
        raise SystemExit("Usage: airflow_command.py <commande Airflow> [options]")
    settings = Settings.load()
    settings.require_database_passwords()
    connection_url = URL.create(
        "postgresql+psycopg2",
        username=settings.airflow_db_user,
        password=settings.airflow_db_password,
        host=settings.pg_host,
        port=settings.pg_port,
        database=settings.airflow_db,
    )
    env = os.environ.copy()
    env.update(
        {
            "AIRFLOW_HOME": str(settings.airflow_home),
            "AIRFLOW__CORE__EXECUTOR": "LocalExecutor",
            "AIRFLOW__CORE__DAGS_FOLDER": str(PROJECT_ROOT / "dags"),
            "AIRFLOW__CORE__PLUGINS_FOLDER": str(PROJECT_ROOT / "extensions"),
            "AIRFLOW__CORE__LOAD_EXAMPLES": "False",
            "AIRFLOW__CORE__AUTH_MANAGER": (
                "airflow.providers.fab.auth_manager.fab_auth_manager.FabAuthManager"
            ),
            "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN": connection_url.render_as_string(
                hide_password=False
            ),
            "AIRFLOW__LOGGING__BASE_LOG_FOLDER": str(PROJECT_ROOT / "logs"),
            "PYTHONPATH": os.pathsep.join(
                filter(None, (str(PROJECT_ROOT), env.get("PYTHONPATH", "")))
            ),
        }
    )
    airflow = PROJECT_ROOT / ".venv" / "bin" / "airflow"
    os.execve(airflow, [str(airflow), *sys.argv[1:]], env)


if __name__ == "__main__":
    main()
