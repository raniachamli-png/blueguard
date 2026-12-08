"""Démo de micro-batch déclenchée par la présence du CSV brut."""

from datetime import timedelta
import pendulum
from airflow.sdk import PokeReturnValue, dag, task

from src.airflow_logging import task_log_callbacks
from src.config import Settings
from src.tasks.pipeline import stream_csv_task


@dag(
    dag_id="dag_streaming_demo",
    schedule=None,
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(hours=1),
    default_args=task_log_callbacks(),
    tags=["demo", "micro-batch"],
)
def streaming_demo():
    @task.sensor(poke_interval=10, timeout=120, mode="reschedule")
    def wait_for_csv() -> PokeReturnValue:
        source = (
            Settings.load().raw_data_dir
            / "971943_v1_marsh_channel_monitoring.csv"
        )
        return PokeReturnValue(is_done=source.is_file(), xcom_value=str(source))

    @task(execution_timeout=timedelta(minutes=30))
    def stream_csv(source_path: str) -> dict:
        return stream_csv_task(Settings.load(), source_path)

    stream_csv(wait_for_csv())


streaming_demo()
