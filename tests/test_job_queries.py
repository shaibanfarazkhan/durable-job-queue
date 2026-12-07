"""HTTP contract tests for job details and aggregate statistics."""

from collections import Counter
from collections.abc import AsyncIterator, Iterator
from datetime import UTC, datetime, timedelta
from typing import cast
from unittest.mock import Mock
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.session import get_session
from app.main import app
from app.models import Job, JobPriority, JobStatus
from app.repositories.job_repository import JobRepository
from app.services import job_query_service


class InMemoryJobQueryRepository:
    """Repository substitute for isolated read API tests."""

    def __init__(self, _session: AsyncSession, jobs: list[Job]) -> None:
        self._jobs = jobs

    async def get(self, job_id: object) -> Job | None:
        return next((job for job in self._jobs if job.id == job_id), None)

    async def get_with_started_at(
        self,
        job_id: object,
    ) -> tuple[Job, datetime | None] | None:
        job = await self.get(job_id)
        if job is None:
            return None
        return job, job.claimed_at

    async def count_by_status(self) -> dict[JobStatus, int]:
        return dict(Counter(job.status for job in self._jobs))

    async def operational_metrics(
        self, _worker_timeout_seconds: float
    ) -> dict[str, int | float]:
        queued_count = sum(
            job.status in (JobStatus.PENDING, JobStatus.RETRY) for job in self._jobs
        )
        return {
            "active_workers": 0,
            "queue_depth": queued_count,
            "scheduled_jobs": queued_count,
            "oldest_queued_age_seconds": 600.0 if queued_count else 0.0,
            "average_queue_latency_seconds": 0.0,
            "average_processing_latency_seconds": 0.0,
            "retry_count": 0,
            "dead_letter_count": 0,
        }


def make_job(
    status: JobStatus,
    *,
    name: str = "send-email",
    started_at: datetime | None = None,
    completed_at: datetime | None = None,
    result: dict[str, object] | None = None,
    error_message: str | None = None,
) -> Job:
    """Create a fully populated job record for lookup/stat tests."""
    now = datetime.now(UTC)
    return Job(
        id=uuid4(),
        name=name,
        payload={"to": "person@example.com"},
        status=status,
        priority=JobPriority.HIGH,
        run_at=now + timedelta(minutes=5),
        attempts=2,
        max_attempts=4,
        result=result,
        error_message=error_message,
        idempotency_key=None,
        created_at=now - timedelta(minutes=10),
        updated_at=now,
        claimed_at=started_at,
        completed_at=completed_at,
    )


@pytest.fixture
def query_client(
    monkeypatch: pytest.MonkeyPatch,
) -> Iterator[tuple[TestClient, list[Job]]]:
    """Build a test client using a per-test in-memory repository."""
    jobs: list[Job] = []
    session = Mock()

    class BoundInMemoryJobQueryRepository(InMemoryJobQueryRepository):
        def __init__(self, session: AsyncSession) -> None:
            super().__init__(session, jobs)

    monkeypatch.setattr(
        job_query_service,
        "JobRepository",
        cast(type[JobRepository], BoundInMemoryJobQueryRepository),
    )

    async def override_session() -> AsyncIterator[AsyncSession]:
        yield cast(AsyncSession, session)

    app.dependency_overrides[get_session] = override_session
    with TestClient(app) as client:
        yield client, jobs
    app.dependency_overrides.clear()


def test_get_job_returns_public_status_contract(
    query_client: tuple[TestClient, list[Job]],
) -> None:
    client, jobs = query_client
    started_at = datetime.now(UTC) - timedelta(minutes=2)
    job = make_job(
        JobStatus.RUNNING,
        started_at=started_at,
        result={"sent": True},
    )
    jobs.append(job)

    response = client.get(f"/jobs/{job.id}")

    assert response.status_code == 200
    assert response.json() == {
        "job_id": str(job.id),
        "name": "send-email",
        "status": "RUNNING",
        "priority": "HIGH",
        "run_at": job.run_at.isoformat().replace("+00:00", "Z"),
        "attempts": 2,
        "max_attempts": 4,
        "created_at": job.created_at.isoformat().replace("+00:00", "Z"),
        "started_at": started_at.isoformat().replace("+00:00", "Z"),
        "completed_at": None,
        "result": {"sent": True},
        "last_error": None,
    }


def test_get_job_returns_404_when_missing(
    query_client: tuple[TestClient, list[Job]],
) -> None:
    client, _jobs = query_client

    response = client.get(f"/jobs/{uuid4()}")

    assert response.status_code == 404
    assert response.json()["error"] == {
        "code": "not_found",
        "message": "Job not found",
    }
    assert response.json()["request_id"] == response.headers["x-request-id"]


def test_database_errors_use_sanitized_api_error_envelope(
    query_client: tuple[TestClient, list[Job]],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client, jobs = query_client
    job = make_job(JobStatus.PENDING)
    jobs.append(job)

    async def fail_query(
        _repository: InMemoryJobQueryRepository,
        _job_id: object,
    ) -> None:
        raise SQLAlchemyError("internal database detail")

    monkeypatch.setattr(
        InMemoryJobQueryRepository,
        "get_with_started_at",
        fail_query,
    )

    response = client.get(f"/jobs/{job.id}")

    assert response.status_code == 503
    assert response.json()["error"] == {
        "code": "database_unavailable",
        "message": "The database is temporarily unavailable",
    }
    assert "internal database detail" not in response.text


def test_stats_counts_each_lifecycle_group(
    query_client: tuple[TestClient, list[Job]],
) -> None:
    client, jobs = query_client
    jobs.extend(
        [
            make_job(JobStatus.PENDING),
            make_job(JobStatus.RETRY),
            make_job(JobStatus.RUNNING),
            make_job(JobStatus.SUCCEEDED),
            make_job(JobStatus.FAILED),
            make_job(JobStatus.DEAD),
        ]
    )

    response = client.get("/stats")

    assert response.status_code == 200
    assert response.json() == {
        "pending_jobs": 2,
        "running_jobs": 1,
        "succeeded_jobs": 1,
        "failed_jobs": 1,
        "dead_jobs": 1,
        "total_jobs": 6,
        "active_workers": 0,
        "queue_depth": 2,
        "scheduled_jobs": 2,
        "oldest_queued_age_seconds": 600.0,
        "average_queue_latency_seconds": 0.0,
        "average_processing_latency_seconds": 0.0,
        "retry_count": 0,
        "dead_letter_count": 0,
    }


def test_stats_returns_zero_counts_for_empty_database(
    query_client: tuple[TestClient, list[Job]],
) -> None:
    client, jobs = query_client
    assert jobs == []

    response = client.get("/stats")

    assert response.status_code == 200
    assert response.json() == {
        "pending_jobs": 0,
        "running_jobs": 0,
        "succeeded_jobs": 0,
        "failed_jobs": 0,
        "dead_jobs": 0,
        "total_jobs": 0,
        "active_workers": 0,
        "queue_depth": 0,
        "scheduled_jobs": 0,
        "oldest_queued_age_seconds": 0.0,
        "average_queue_latency_seconds": 0.0,
        "average_processing_latency_seconds": 0.0,
        "retry_count": 0,
        "dead_letter_count": 0,
    }
