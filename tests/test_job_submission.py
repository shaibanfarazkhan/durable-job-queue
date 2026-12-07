"""HTTP and service behavior tests for job submission."""

from collections.abc import AsyncIterator, Iterator
from datetime import UTC, datetime, timedelta
from typing import cast
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest
from fastapi.testclient import TestClient
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import Settings
from app.db.session import get_session
from app.main import app
from app.models import Job, JobPriority, JobStatus
from app.models.job import utc_now
from app.repositories.job_repository import JobRepository
from app.schemas.jobs import CreateJobResponse
from app.services import job_service


class NestedTransaction:
    """Minimal async context manager for a mocked session savepoint."""

    async def __aenter__(self) -> None:
        return None

    async def __aexit__(self, *_args: object) -> bool:
        return False


class InMemoryJobRepository:
    """Repository substitute for exercising the HTTP and service layers."""

    def __init__(self, _session: AsyncSession, store: list[Job]) -> None:
        self._store = store

    async def get_by_idempotency_key(self, key: str) -> Job | None:
        return next((job for job in self._store if job.idempotency_key == key), None)

    async def create(self, job: Job) -> Job:
        job.id = uuid4()
        job.created_at = utc_now()
        job.updated_at = job.created_at
        job.status = JobStatus.PENDING
        job.attempts = 0
        self._store.append(job)
        return job


def make_repository_factory(
    store: list[Job],
) -> type[InMemoryJobRepository]:
    """Return a repository implementation bound to this test's store."""

    class BoundInMemoryJobRepository(InMemoryJobRepository):
        def __init__(self, session: AsyncSession) -> None:
            super().__init__(session, store)

    return BoundInMemoryJobRepository


@pytest.fixture
def job_client(
    monkeypatch: pytest.MonkeyPatch,
) -> Iterator[tuple[TestClient, list[Job]]]:
    """Build an API client with an isolated mocked async session/repository."""
    jobs: list[Job] = []
    session = Mock()
    session.begin_nested.return_value = NestedTransaction()
    session.commit = AsyncMock()
    monkeypatch.setattr(
        job_service,
        "JobRepository",
        cast(type[JobRepository], make_repository_factory(jobs)),
    )
    monkeypatch.setattr(job_service, "get_settings", lambda: Settings(max_attempts=5))

    async def override_session() -> AsyncIterator[AsyncSession]:
        yield cast(AsyncSession, session)

    app.dependency_overrides[get_session] = override_session
    with TestClient(app) as client:
        yield client, jobs
    app.dependency_overrides.clear()


def test_submit_job_creates_pending_job_and_response_dto(
    job_client: tuple[TestClient, list[Job]],
) -> None:
    client, jobs = job_client
    run_at = datetime.now(UTC) + timedelta(minutes=5)

    response = client.post(
        "/jobs",
        json={
            "name": "send-email",
            "payload": {"to": "person@example.com"},
            "priority": "HIGH",
            "run_at": run_at.isoformat(),
            "idempotency_key": "request-001",
        },
    )

    assert response.status_code == 201
    response_model = CreateJobResponse.model_validate(response.json())
    assert set(response.json()) == {"job_id", "status", "created_at"}
    assert response_model.status is JobStatus.PENDING
    assert len(jobs) == 1
    assert jobs[0].priority is JobPriority.HIGH
    assert jobs[0].attempts == 0
    assert jobs[0].max_attempts == 5
    assert jobs[0].run_at == run_at


def test_duplicate_idempotency_key_returns_existing_job(
    job_client: tuple[TestClient, list[Job]],
) -> None:
    client, jobs = job_client
    first_response = client.post(
        "/jobs",
        json={"name": "first", "payload": {"value": 1}, "idempotency_key": "same"},
    )
    duplicate_response = client.post(
        "/jobs",
        json={"name": "different", "payload": {"value": 2}, "idempotency_key": "same"},
    )

    assert first_response.status_code == 201
    assert duplicate_response.status_code == 201
    assert duplicate_response.json() == first_response.json()
    assert len(jobs) == 1
    assert jobs[0].priority is JobPriority.NORMAL


def test_invalid_request_is_rejected(job_client: tuple[TestClient, list[Job]]) -> None:
    client, jobs = job_client
    invalid_requests = [
        {"name": "   ", "payload": {}},
        {"name": "send-email", "payload": {}, "priority": "URGENT"},
        {"name": "send-email", "payload": "not-an-object"},
        {"name": "send-email", "payload": {}, "max_attempts": 99},
        {"name": "send-email", "payload": {}, "idempotency_key": "   "},
    ]

    for request in invalid_requests:
        response = client.post("/jobs", json=request)
        assert response.status_code == 422
        error = response.json()
        assert error["error"]["code"] == "invalid_request"
        assert error["request_id"] == response.headers["x-request-id"]
        assert all("input" not in item for item in error["error"]["details"])

    malformed_json = client.post(
        "/jobs",
        content="{invalid json",
        headers={"content-type": "application/json"},
    )

    assert malformed_json.status_code == 422
    assert malformed_json.json()["error"]["code"] == "invalid_request"
    assert jobs == []


def test_run_at_in_the_past_is_rejected(
    job_client: tuple[TestClient, list[Job]],
) -> None:
    client, jobs = job_client
    response = client.post(
        "/jobs",
        json={
            "name": "send-email",
            "payload": {},
            "run_at": (datetime.now(UTC) - timedelta(seconds=1)).isoformat(),
        },
    )

    assert response.status_code == 422
    assert response.json()["error"]["message"] == "run_at must be in the future"
    assert jobs == []


def test_create_job_response_schema_is_stable() -> None:
    job_id = uuid4()
    created_at = datetime.now(UTC)

    response = CreateJobResponse(
        job_id=job_id,
        status=JobStatus.PENDING,
        created_at=created_at,
    )

    assert response.model_dump() == {
        "job_id": job_id,
        "status": JobStatus.PENDING,
        "created_at": created_at,
    }
