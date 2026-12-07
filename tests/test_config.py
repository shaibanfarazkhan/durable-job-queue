"""Configuration validation tests."""

import pytest
from pydantic import ValidationError

from app.core.config import Settings


def test_worker_heartbeat_must_precede_expiry_timeout() -> None:
    with pytest.raises(ValidationError, match="worker_heartbeat_interval_seconds"):
        Settings(
            worker_heartbeat_interval_seconds=30,
            worker_timeout_seconds=30,
        )


def test_log_level_is_restricted_to_supported_values() -> None:
    with pytest.raises(ValidationError, match="log_level"):
        Settings.model_validate({"log_level": "VERBOSE"})
