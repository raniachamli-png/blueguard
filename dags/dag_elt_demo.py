"""Démontre l'ELT : charger le brut puis transformer dans PostgreSQL."""

from datetime import timedelta

import pendulum
from airflow.sdk import dag, get_current_context, task

from src.airflow_logging import task_log_callbacks
from src.config import Settings
from src.tasks.pipeline import elt_task


@dag(
    dag_id="dag_elt_demo",
    schedule=None,
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=1),
    default_args={
        **task_log_callbacks(),
        "retries": 1,
        "retry_delay": timedelta(seconds=10),
        "execution_timeout": timedelta(minutes=45),
    },
    tags=["demo", "elt"],
)
def elt_demo():
    @task
    def load_then_transform() -> dict:
        context = get_current_context()
        conf = context["dag_run"].conf or {}
        raw_start = conf.get("partition_start")
        raw_end = conf.get("partition_end")
        if not isinstance(raw_start, str) or not isinstance(raw_end, str):
            raise ValueError(
                "Fournir partition_start et partition_end ISO-8601 dans la configuration du run"
            )
        return elt_task(
            Settings.load(),
            str(Settings.load().raw_data_dir / "971943_v1_marsh_channel_monitoring.csv"),
            pendulum.parse(raw_start),
            pendulum.parse(raw_end),
        )

    load_then_transform()


elt_demo()
