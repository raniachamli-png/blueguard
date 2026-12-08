"""Agrégation dérivée : nombre d'observations par jour UTC et par site."""

from datetime import datetime, timedelta

from sqlalchemy import text
from sqlalchemy.engine import Engine


AGGREGATE_SQL = text(
    """
    INSERT INTO marsh_daily_counts (day_utc, site, observation_count)
    SELECT (datetime_utc AT TIME ZONE 'UTC')::date, site, count(*)
    FROM marsh_measurements
    WHERE datetime_utc >= :partition_start
      AND datetime_utc < :partition_end
    GROUP BY (datetime_utc AT TIME ZONE 'UTC')::date, site
    ON CONFLICT (day_utc, site) DO UPDATE SET
        observation_count = EXCLUDED.observation_count,
        updated_at = now()
    WHERE marsh_daily_counts.observation_count
          IS DISTINCT FROM EXCLUDED.observation_count
    """
)


def aggregate_partition(
    engine: Engine, partition_start: datetime, partition_end: datetime
) -> int:
    with engine.begin() as connection:
        result = connection.execute(
            AGGREGATE_SQL,
            {
                "partition_start": partition_start,
                "partition_end": partition_end,
            },
        )
        return result.rowcount


def aggregate_all(engine: Engine) -> int:
    with engine.connect() as connection:
        partition_start, last_observation = connection.execute(
            text(
                "SELECT min(datetime_utc), max(datetime_utc) "
                "FROM marsh_measurements"
            )
        ).one()
    if partition_start is None or last_observation is None:
        return 0
    return aggregate_partition(
        engine,
        partition_start,
        last_observation + timedelta(microseconds=1),
    )


def validate_aggregate_quality(engine: Engine, expected_rows: int) -> dict:
    with engine.connect() as connection:
        loaded_rows, aggregated_observations = connection.execute(
            text(
                """
                SELECT
                    (SELECT count(*) FROM marsh_measurements),
                    COALESCE(
                        (SELECT sum(observation_count) FROM marsh_daily_counts),
                        0
                    )
                """
            )
        ).one()

    if loaded_rows != expected_rows:
        raise ValueError(
            f"Contrôle qualité échoué : {loaded_rows} mesures en base, "
            f"{expected_rows} attendues depuis le CSV"
        )
    if aggregated_observations != loaded_rows:
        raise ValueError(
            f"Contrôle qualité échoué : {aggregated_observations} observations "
            f"agrégées pour {loaded_rows} mesures chargées"
        )
    return {
        "status": "passed",
        "loaded_rows": loaded_rows,
        "aggregated_observations": aggregated_observations,
    }
