"""Structured logging format tests."""

import json
import logging

from app.core.logging import JsonFormatter


def test_json_formatter_keeps_structured_context_fields() -> None:
    record = logging.LogRecord(
        name="app.worker",
        level=logging.INFO,
        pathname=__file__,
        lineno=10,
        msg="job_handler_succeeded",
        args=(),
        exc_info=None,
    )
    record.request_id = "request-123"
    record.job_id = "job-456"

    event = json.loads(JsonFormatter().format(record))

    assert event["message"] == "job_handler_succeeded"
    assert event["request_id"] == "request-123"
    assert event["job_id"] == "job-456"
    assert event["level"] == "INFO"
