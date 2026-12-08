"""État persistant minimal pour les démonstrations de retry et watermark."""

from datetime import datetime, timezone

from sqlalchemy import text
from sqlalchemy.engine import Engine


INCREMENT_RETRY_SQL = text(
    """
    INSERT INTO pipeline_state (pipeline_name, watermark, state, updated_at)
    VALUES (:key, now(), jsonb_build_object('attempts', 1), now())
    ON CONFLICT (pipeline_name) DO UPDATE SET
        state = jsonb_set(
            pipeline_state.state,
            '{attempts}',
            to_jsonb(COALESCE((pipeline_state.state->>'attempts')::integer, 0) + 1),
            true
        ),
        updated_at = now()
    RETURNING (state->>'attempts')::integer
    """
)

UPSERT_WATERMARK_SQL = text(
    """
    INSERT INTO pipeline_state (pipeline_name, watermark, updated_at)
    VALUES (:key, :watermark, now())
    ON CONFLICT (pipeline_name) DO UPDATE SET
        watermark = GREATEST(pipeline_state.watermark, EXCLUDED.watermark),
        updated_at = now()
    RETURNING watermark
    """
)

GET_WATERMARK_SQL = text(
    "SELECT watermark FROM pipeline_state WHERE pipeline_name = :key"
)


def should_inject_failure(enabled: bool, attempt: int) -> bool:
    if attempt < 1:
        raise ValueError("attempt doit être supérieur ou égal à un")
    return enabled and attempt == 1


def increment_demo_attempt(engine: Engine, key: str) -> int:
    with engine.begin() as connection:
        return int(connection.execute(INCREMENT_RETRY_SQL, {"key": key}).scalar_one())


def save_watermark(engine: Engine, key: str, watermark: datetime) -> datetime:
    if watermark.tzinfo is None:
        raise ValueError("Le watermark doit être timezone-aware")
    with engine.begin() as connection:
        return connection.execute(
            UPSERT_WATERMARK_SQL,
            {
                "key": key,
                "watermark": watermark.astimezone(timezone.utc),
            },
        ).scalar_one()


def get_watermark(engine: Engine, key: str) -> datetime | None:
    with engine.connect() as connection:
        return connection.execute(GET_WATERMARK_SQL, {"key": key}).scalar_one_or_none()
