"""Connexion PostgreSQL partagée par les tâches et les démonstrations."""

from sqlalchemy import Engine, URL, create_engine, text

from src.config import Settings


def create_marsh_engine(settings: Settings | None = None) -> Engine:
    settings = settings or Settings.load()
    if not settings.pg_password:
        raise ValueError("PGPASSWORD est requis dans .env")
    url = URL.create(
        "postgresql+psycopg2",
        username=settings.pg_user,
        password=settings.pg_password,
        host=settings.pg_host,
        port=settings.pg_port,
        database=settings.pg_database,
    )
    return create_engine(url, pool_pre_ping=True, connect_args={"connect_timeout": 5})


def test_connection(engine: Engine) -> int:
    with engine.connect() as connection:
        return int(connection.execute(text("SELECT 1")).scalar_one())
