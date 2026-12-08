"""Démo des retries et délais d'expiration avec checkpoint PostgreSQL."""

from datetime import timedelta
import logging
import time

import pendulum
from airflow.sdk import dag, get_current_context, task
from airflow.task.trigger_rule import TriggerRule

from src.airflow_logging import task_log_callbacks
from src.config import Settings
from src.db import create_marsh_engine
from src.resilience import increment_demo_attempt

LOGGER = logging.getLogger(__name__)


@dag(
    dag_id="dag_retry_timeout_demo",
    schedule=None,
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=3),
    default_args=task_log_callbacks(),
    tags=["demo", "resilience"],
)
def retry_timeout_demo():
    @task(
        retries=2,
        retry_delay=timedelta(seconds=5),
        retry_exponential_backoff=True,
        max_retry_delay=timedelta(seconds=20),
        execution_timeout=timedelta(seconds=60),
    )
    def fail_twice_then_succeed() -> int:
        context = get_current_context()
        run_id = context["run_id"]
        engine = create_marsh_engine(Settings.load())
        try:
            attempts = increment_demo_attempt(
                engine, f"retry-demo:{context['dag_run'].run_id}"
            )
        finally:
            engine.dispose()
        if attempts <= 2:
            LOGGER.error(
                "status=RETRY run_id=%s attempt=%s failure=volontaire",
                run_id,
                attempts,
            )
            raise RuntimeError(f"Échec volontaire numéro {attempts}; retry attendu")
        LOGGER.info("status=SUCCESS run_id=%s attempt=%s", run_id, attempts)
        return attempts

    @task(execution_timeout=timedelta(seconds=3))
    def intentionally_slow() -> None:
        time.sleep(8)

    @task(trigger_rule=TriggerRule.ALL_DONE)
    def report_end_state() -> None:
        LOGGER.info("Démonstration terminée; consulter les états de tâches Airflow")

    retry_result = fail_twice_then_succeed()
    slow_result = intentionally_slow()
    retry_result >> slow_result
    slow_result >> report_end_state()


retry_timeout_demo()
