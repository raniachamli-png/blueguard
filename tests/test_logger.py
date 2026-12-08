"""Vérifie le format structuré des événements des tâches."""

import logging
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from src.airflow_logging import task_failed
from src.logger import configure_logging, log_event


class CapturingHandler(logging.Handler):
    def __init__(self) -> None:
        super().__init__()
        self.records: list[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)


class StructuredLoggingTests(unittest.TestCase):
    def test_log_line_contains_task_run_and_status_context(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            logger = configure_logging(Path(tmp), logger_name="test_structured_logging")
            log_event(
                logger,
                dag_id="sample_dag",
                task_id="sample_task",
                run_id="manual__test",
                status="SUCCESS",
                message="completed",
            )
            for handler in logger.handlers:
                handler.flush()
            contents = (Path(tmp) / "pipeline.log").read_text(encoding="utf-8")

        self.assertIn("INFO dag_id=sample_dag", contents)
        self.assertIn("task_id=sample_task run_id=manual__test status=SUCCESS", contents)
        self.assertIn("completed", contents)

    def test_failure_logs_exception_type_without_exception_message(self) -> None:
        logger = logging.getLogger("test_failure_callback")
        handler = CapturingHandler()
        logger.addHandler(handler)
        try:
            context = {
                "task_instance": SimpleNamespace(
                    dag_id="sample_dag", task_id="sample_task", try_number=2
                ),
                "run_id": "manual__test",
                "exception": RuntimeError("sensitive exception details"),
            }
            with patch("src.airflow_logging.configure_logging", return_value=logger):
                task_failed(context)
        finally:
            logger.removeHandler(handler)

        self.assertEqual(handler.records[0].status, "ERROR")
        self.assertIn("error_type=RuntimeError", handler.records[0].getMessage())
        self.assertNotIn("sensitive exception details", handler.records[0].getMessage())


if __name__ == "__main__":
    unittest.main()
