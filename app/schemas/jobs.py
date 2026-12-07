"""Pydantic schemas for persisted jobs."""

from datetime import UTC, datetime
from typing import Any
from uuid import UUID

from pydantic import (
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    field_validator,
)

from app.models.enums import JobPriority, JobStatus


class CreateJobRequest(BaseModel):
    """Validated fields required to create a job record."""

    name: str = Field(min_length=1, max_length=255)
    payload: dict[str, Any]
    priority: JobPriority = JobPriority.NORMAL
    run_at: AwareDatetime | None = None
    idempotency_key: str | None = Field(default=None, min_length=1, max_length=255)

    model_config = ConfigDict(
        extra="forbid",
        json_schema_extra={
            "examples": [
                {
                    "name": "email",
                    "payload": {"to": "person@example.com"},
                    "priority": "NORMAL",
                    "idempotency_key": "email-request-123",
                }
            ]
        },
    )

    @field_validator("name")
    @classmethod
    def normalize_name(cls, value: str) -> str:
        """Reject blank names and trim surrounding whitespace."""
        normalized = value.strip()
        if not normalized:
            raise ValueError("name must not be empty")
        return normalized

    @field_validator("idempotency_key")
    @classmethod
    def normalize_idempotency_key(cls, value: str | None) -> str | None:
        """Reject blank keys and remove accidental surrounding whitespace."""
        if value is None:
            return None
        normalized = value.strip()
        if not normalized:
            raise ValueError("idempotency_key must not be empty")
        return normalized

    @field_validator("run_at")
    @classmethod
    def normalize_run_at(cls, value: datetime | None) -> datetime | None:
        """Normalize aware request timestamps to UTC."""
        if value is None:
            return None
        return value.astimezone(UTC)


class CreateJobResponse(BaseModel):
    """Response fields returned after persisting a job."""

    job_id: UUID
    status: JobStatus
    created_at: datetime


class JobResponse(BaseModel):
    """Complete public representation of a persisted job."""

    model_config = ConfigDict(from_attributes=True)

    id: UUID
    name: str
    payload: dict[str, Any]
    status: JobStatus
    priority: JobPriority
    run_at: datetime
    attempts: int
    max_attempts: int
    result: dict[str, Any] | None
    error_message: str | None
    idempotency_key: str | None
    created_at: datetime
    updated_at: datetime
    completed_at: datetime | None


class JobDetailResponse(BaseModel):
    """Client-facing status and execution details for one job."""

    job_id: UUID
    name: str
    status: JobStatus
    priority: JobPriority
    run_at: datetime
    attempts: int
    max_attempts: int
    created_at: datetime
    started_at: datetime | None
    completed_at: datetime | None
    result: dict[str, Any] | None
    last_error: str | None


class JobStatsResponse(BaseModel):
    """Dashboard-ready queue, worker, lifecycle, and latency aggregates."""

    pending_jobs: int
    running_jobs: int
    succeeded_jobs: int
    failed_jobs: int
    dead_jobs: int
    total_jobs: int
    active_workers: int
    queue_depth: int
    scheduled_jobs: int
    oldest_queued_age_seconds: float
    average_queue_latency_seconds: float
    average_processing_latency_seconds: float
    retry_count: int
    dead_letter_count: int
