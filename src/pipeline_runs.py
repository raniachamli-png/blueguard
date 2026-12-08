"""Écriture des durées et statuts d'exécution dans PostgreSQL."""

from datetime import datetime, timezone

from sqlalchemy import text
from sqlalchemy.engine import Engine


START_RUN = text(
    """
    INSERT INTO pipeline_runs (run_id, dag_id, started_at, status, rows_processed)
    VALUES (:run_id, :dag_id, :started_at, 'RUNNING', 0)
    ON CONFLICT (run_id) DO UPDATE SET
        dag_id = EXCLUDED.dag_id,
        status = 'RUNNING',
        ended_at = NULL
    """
)

FINISH_RUN = text(
    """
    UPDATE pipeline_runs
    SET ended_at = :ended_at, status = :status, rows_processed = :rows_processed
    WHERE run_id = :run_id
    """
)


def start_run(engine: Engine, run_id: str, dag_id: str) -> None:
    with engine.begin() as connection:
        connection.execute(
            START_RUN,
            {
                "run_id": run_id,
                "dag_id": dag_id,
                "started_at": datetime.now(timezone.utc),
            },
        )


def finish_run(
    engine: Engine, run_id: str, status: str, rows_processed: int
) -> None:
    if status not in {"SUCCESS", "FAILED", "PARTIAL"}:
        raise ValueError(f"Statut pipeline invalide : {status}")
    if rows_processed < 0:
        raise ValueError("rows_processed ne peut pas être négatif")
    with engine.begin() as connection:
        result = connection.execute(
            FINISH_RUN,
            {
                "run_id": run_id,
                "ended_at": datetime.now(timezone.utc),
                "status": status,
                "rows_processed": rows_processed,
            },
        )
        if result.rowcount != 1:
            raise LookupError(f"Exécution pipeline inconnue : {run_id}")
