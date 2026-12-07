"""Persisted job state and priority values."""

from enum import StrEnum


class JobStatus(StrEnum):
    """Lifecycle states stored on jobs."""

    PENDING = "PENDING"
    RUNNING = "RUNNING"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    RETRY = "RETRY"
    DEAD = "DEAD"


class JobPriority(StrEnum):
    """Priority levels stored on jobs."""

    LOW = "LOW"
    NORMAL = "NORMAL"
    HIGH = "HIGH"
