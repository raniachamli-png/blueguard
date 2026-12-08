"""Chargement explicite de la configuration locale du pipeline."""

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[1]


@dataclass(frozen=True)
class Settings:
    raw_data_dir: Path
    flat_file_path: Path | None
    staging_data_dir: Path
    processed_data_dir: Path
    airflow_home: Path
    pg_host: str
    pg_port: int
    pg_database: str
    pg_user: str
    pg_password: str
    airflow_db: str
    airflow_db_user: str
    airflow_db_password: str
    api_base_url: str

    @classmethod
    def load(cls, dotenv_path: Path | None = None) -> "Settings":
        load_dotenv(dotenv_path or PROJECT_ROOT / ".env")

        def project_path(variable: str, default: str) -> Path:
            path = Path(os.getenv(variable, default)).expanduser()
            return path if path.is_absolute() else PROJECT_ROOT / path

        flat_file = os.getenv("FLAT_FILE_PATH", "").strip()
        flat_file_path = None
        if flat_file:
            path = Path(flat_file).expanduser()
            flat_file_path = path if path.is_absolute() else PROJECT_ROOT / path

        return cls(
            raw_data_dir=project_path("RAW_DATA_DIR", "data/raw"),
            flat_file_path=flat_file_path,
            staging_data_dir=project_path("STAGING_DATA_DIR", "data/staging"),
            processed_data_dir=project_path("PROCESSED_DATA_DIR", "data/processed"),
            airflow_home=project_path("AIRFLOW_HOME", "airflow_home"),
            pg_host=os.getenv("PGHOST", "localhost"),
            pg_port=int(os.getenv("PGPORT", "5432")),
            pg_database=os.getenv("PGDATABASE", "marsh"),
            pg_user=os.getenv("PGUSER", "marsh_user"),
            pg_password=os.getenv("PGPASSWORD", ""),
            airflow_db=os.getenv("AIRFLOW_DB", "airflow_db"),
            airflow_db_user=os.getenv("AIRFLOW_DB_USER", "airflow_user"),
            airflow_db_password=os.getenv("AIRFLOW_DB_PASSWORD", ""),
            api_base_url=os.getenv("API_BASE_URL", "http://127.0.0.1:8000"),
        )

    def require_database_passwords(self) -> None:
        missing = [
            name
            for name, value in (
                ("PGPASSWORD", self.pg_password),
                ("AIRFLOW_DB_PASSWORD", self.airflow_db_password),
            )
            if not value or value.startswith("replace_with_")
        ]
        if missing:
            raise ValueError(
                "Définir des secrets locaux distincts dans .env : "
                + ", ".join(missing)
            )
