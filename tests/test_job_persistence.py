"""Persistence tests for the job domain models and repository."""

import asyncio
import subprocess
import sys
from collections.abc import Iterator
from typing import Any, cast
from unittest.mock import AsyncMock, Mock
from uuid import UUID, uuid4

import pytest
from sqlalchemy import create_engine, select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Session, selectinload
from sqlalchemy.pool import StaticPool

from app.db.base import Base
from app.models import DeadLetterJob, Job, JobAttempt, JobPriority, JobStatus
from app.repositories.job_repository import JobRepository


@pytest.fixture
def db_session() -> Iterator[Session]:
    """Provide an isolated SQLite session for persistence behavior tests."""
    engine = create_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(engine)
    with Session(engine) as session:
        yield session
    engine.dispose()


def make_job(**overrides: Any) -> Job:
    """Build a minimal valid job record for persistence tests."""
    values: dict[str, Any] = {"name": "send-email", "payload": {"to": "a@b.c"}}
    values.update(overrides)
    return Job(**values)


def test_job_creation_defaults_and_utc_timestamps(db_session: Session) -> None:
    job = make_job()
    db_session.add(job)
    db_session.flush()

    assert isinstance(job.id, UUID)
    assert job.status is JobStatus.PENDING
    assert job.priority is JobPriority.NORMAL
    assert job.attempts == 0
    assert job.max_attempts == 3
    assert job.result is None
    assert job.completed_at is None
    assert job.worker_id is None
    assert job.claimed_at is None
    assert job.heartbeat_at is None
    assert job.created_at.tzinfo is not None
    offset = job.created_at.utcoffset()
    assert offset is not None
    assert offset.total_seconds() == 0
    assert job.updated_at.tzinfo is not None
    assert job.run_at.tzinfo is not None


def test_job_relationships_load_explicitly(db_session: Session) -> None:
    job = make_job(
        attempts_history=[JobAttempt(worker_id="worker-1")],
        dead_letter=DeadLetterJob(payload={"to": "a@b.c"}, final_error="failed"),
    )
    db_session.add(job)
    db_session.commit()

    loaded_job = db_session.scalar(
        select(Job)
        .options(
            selectinload(Job.attempts_history).selectinload(JobAttempt.job),
            selectinload(Job.dead_letter),
        )
        .where(Job.id == job.id)
    )

    assert loaded_job is not None
    assert len(loaded_job.attempts_history) == 1
    assert loaded_job.attempts_history[0].job is loaded_job
    assert loaded_job.dead_letter is not None
    assert loaded_job.dead_letter.original_job_id == loaded_job.id


def test_enums_are_persisted_as_postgres_enum_labels(db_session: Session) -> None:
    job = make_job(status=JobStatus.RETRY, priority=JobPriority.HIGH)
    db_session.add(job)
    db_session.flush()

    stored_status, stored_priority = db_session.execute(
        text("SELECT status, priority FROM jobs WHERE id = :job_id"),
        {"job_id": job.id.hex},
    ).one()

    assert stored_status == "RETRY"
    assert stored_priority == "HIGH"
    db_session.expire(job)
    assert job.status is JobStatus.RETRY
    assert job.priority is JobPriority.HIGH


def test_idempotency_key_is_unique(db_session: Session) -> None:
    db_session.add(make_job(idempotency_key="request-123"))
    db_session.add(make_job(idempotency_key="request-123"))

    with pytest.raises(IntegrityError):
        db_session.flush()


def test_repository_operations_flush_without_committing() -> None:
    async def exercise_repository() -> None:
        session = AsyncMock()
        session.add = Mock()
        repository = JobRepository(cast("AsyncSession", session))
        job = make_job(id=uuid4())
        scalar_result = Mock()
        scalar_result.all.return_value = [job]
        session.scalars.return_value = scalar_result
        session.get.return_value = job

        created_job = await repository.create(job)
        fetched_job = await repository.get(job.id)
        pending_jobs = await repository.list_pending()
        updated_job = await repository.update_status(
            job.id, JobStatus.FAILED, "provider unavailable"
        )
        saved_job = await repository.save_result(job.id, {"sent": True})

        assert created_job is job
        assert fetched_job is job
        assert pending_jobs == [job]
        assert updated_job is job
        assert saved_job is job
        assert job.status is JobStatus.FAILED
        assert job.error_message == "provider unavailable"
        assert job.result == {"sent": True}
        assert session.flush.await_count == 3
        assert session.commit.await_count == 0

    asyncio.run(exercise_repository())


def test_alembic_migration_compiles_for_postgresql() -> None:
    result = subprocess.run(
        [sys.executable, "-m", "alembic", "upgrade", "head", "--sql"],
        check=True,
        capture_output=True,
        text=True,
    )

    assert "CREATE TYPE job_status" in result.stdout
    assert "CREATE TYPE job_priority" in result.stdout
    assert "CREATE TABLE jobs" in result.stdout
    assert "CREATE TABLE job_attempts" in result.stdout
    assert "CREATE TABLE dead_letter_jobs" in result.stdout
    assert "ADD COLUMN worker_id VARCHAR(255)" in result.stdout
    assert "ADD COLUMN claimed_at TIMESTAMP WITH TIME ZONE" in result.stdout
    assert "ADD COLUMN heartbeat_at TIMESTAMP WITH TIME ZONE" in result.stdout
    assert "JSONB" in result.stdout
    assert "uq_jobs_idempotency_key" in result.stdout
