"""Job handler, executor, retry, and dead-letter behavior tests."""

import asyncio
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from typing import Any, cast
from uuid import UUID, uuid4

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import Settings
from app.models import DeadLetterJob, Job, JobAttempt, JobPriority, JobStatus
from app.models.job import utc_now
from app.services import job_executor_service, worker_service
from app.services.retry_policy import ExponentialBackoffPolicy
from app.services.worker_service import WorkerService
from app.workers import runner
from app.workers.handler_registry import (
    HandlerNotRegisteredError,
    HandlerRegistry,
)


class TransactionContext:
    """Async context manager used to exercise service transaction boundaries."""

    async def __aenter__(self) -> None:
        return None

    async def __aexit__(self, *_args: object) -> bool:
        return False


class FakeSession:
    """Minimal session exposing the transaction API used by services."""

    @staticmethod
    def begin() -> TransactionContext:
        return TransactionContext()


class ExecutionStore:
    """Shared in-memory records for service behavior tests."""

    def __init__(self) -> None:
        self.jobs: dict[UUID, Job] = {}
        self.attempts: dict[UUID, JobAttempt] = {}
        self.dead_letters: list[DeadLetterJob] = []


class ExecutionRepository:
    """Repository test double that applies persistence mutations to a store."""

    def __init__(self, _session: AsyncSession, store: ExecutionStore) -> None:
        self._store = store

    async def get(self, job_id: UUID) -> Job | None:
        return self._store.jobs.get(job_id)

    async def claim_next_job(self) -> Job | None:
        now = utc_now()
        candidates = [
            job
            for job in self._store.jobs.values()
            if job.status in (JobStatus.PENDING, JobStatus.RETRY) and job.run_at <= now
        ]
        if not candidates:
            return None
        priority_order = {
            JobPriority.HIGH: 3,
            JobPriority.NORMAL: 2,
            JobPriority.LOW: 1,
        }
        candidates.sort(
            key=lambda job: (
                -priority_order[job.priority],
                job.run_at,
                job.created_at,
                str(job.id),
            )
        )
        return candidates[0]

    async def mark_running(self, job_id: UUID, worker_id: str) -> Job | None:
        job = self._store.jobs.get(job_id)
        if (
            job is None
            or job.status not in (JobStatus.PENDING, JobStatus.RETRY)
            or job.run_at > utc_now()
        ):
            return None
        job.status = JobStatus.RUNNING
        job.worker_id = worker_id
        job.claimed_at = utc_now()
        job.heartbeat_at = None
        job.error_message = None
        return job

    async def begin_attempt(
        self,
        job_id: UUID,
        worker_id: str,
    ) -> tuple[Job, JobAttempt] | None:
        job = self._store.jobs.get(job_id)
        if (
            job is None
            or job.status is not JobStatus.RUNNING
            or job.worker_id != worker_id
        ):
            return None
        job.attempts += 1
        attempt = JobAttempt(
            id=uuid4(),
            job_id=job.id,
            worker_id=worker_id,
            started_at=utc_now(),
        )
        self._store.attempts[attempt.id] = attempt
        return job, attempt

    async def finish_attempt(
        self,
        attempt_id: UUID,
        success: bool,
        error_message: str | None = None,
    ) -> JobAttempt | None:
        attempt = self._store.attempts.get(attempt_id)
        if attempt is None or attempt.finished_at is not None:
            return None
        attempt.success = success
        attempt.error_message = error_message
        attempt.finished_at = utc_now()
        return attempt

    async def save_execution_result(
        self,
        job_id: UUID,
        worker_id: str,
        result: dict[str, Any] | None,
    ) -> Job | None:
        job = self._store.jobs.get(job_id)
        if (
            job is None
            or job.status is not JobStatus.RUNNING
            or job.worker_id != worker_id
        ):
            return None
        job.result = result
        return job

    async def mark_succeeded(self, job_id: UUID, worker_id: str) -> Job | None:
        job = self._store.jobs.get(job_id)
        if (
            job is None
            or job.status is not JobStatus.RUNNING
            or job.worker_id != worker_id
        ):
            return None
        job.status = JobStatus.SUCCEEDED
        job.error_message = None
        job.completed_at = utc_now()
        return job

    async def schedule_retry(
        self,
        job_id: UUID,
        worker_id: str,
        error_message: str,
        run_at: datetime,
    ) -> Job | None:
        job = self._store.jobs.get(job_id)
        if (
            job is None
            or job.status is not JobStatus.RUNNING
            or job.worker_id != worker_id
        ):
            return None
        job.status = JobStatus.RETRY
        job.run_at = run_at
        job.error_message = error_message
        job.worker_id = None
        job.claimed_at = None
        job.heartbeat_at = None
        job.completed_at = None
        return job

    async def move_to_dead_letter(
        self,
        job_id: UUID,
        worker_id: str,
        final_error: str,
    ) -> Job | None:
        job = self._store.jobs.get(job_id)
        if (
            job is None
            or job.status is not JobStatus.RUNNING
            or job.worker_id != worker_id
        ):
            return None
        self._store.dead_letters.append(
            DeadLetterJob(
                id=uuid4(),
                original_job_id=job.id,
                payload=job.payload,
                final_error=final_error,
                moved_at=utc_now(),
            )
        )
        job.status = JobStatus.DEAD
        job.error_message = final_error
        job.completed_at = utc_now()
        return job


def make_job(
    *,
    name: str = "dummy_handler",
    max_attempts: int = 3,
    payload: dict[str, Any] | None = None,
) -> Job:
    """Create a fully initialized pending job for service unit tests."""
    now = utc_now()
    return Job(
        id=uuid4(),
        name=name,
        payload=payload or {"value": 1},
        status=JobStatus.PENDING,
        priority=JobPriority.NORMAL,
        run_at=now,
        attempts=0,
        max_attempts=max_attempts,
        created_at=now,
        updated_at=now,
    )


@pytest.fixture
def worker_runtime(
    monkeypatch: pytest.MonkeyPatch,
) -> Iterator[tuple[FakeSession, ExecutionStore]]:
    store = ExecutionStore()

    def repository_factory(_session: AsyncSession) -> ExecutionRepository:
        return ExecutionRepository(_session, store)

    monkeypatch.setattr(worker_service, "JobRepository", repository_factory)
    monkeypatch.setattr(job_executor_service, "JobRepository", repository_factory)
    yield FakeSession(), store


def test_handler_registration_accepts_named_handlers() -> None:
    async def handler(payload: dict[str, Any]) -> dict[str, Any]:
        return payload

    registry = HandlerRegistry()
    registry.register("resize_image", handler)

    assert registry.get("resize_image") is handler
    assert len(registry) == 1
    with pytest.raises(HandlerNotRegisteredError):
        registry.get("unregistered")
    with pytest.raises(ValueError):
        registry.register("resize_image", handler)


def test_worker_process_requires_explicit_handler_module(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        runner,
        "get_settings",
        lambda: Settings(worker_handler_module=None),
    )

    with pytest.raises(RuntimeError, match="WORKER_HANDLER_MODULE"):
        runner.create_handler_registry()


def test_exponential_backoff_calculation() -> None:
    policy = ExponentialBackoffPolicy(base_delay_seconds=5)
    now = datetime(2026, 1, 1, tzinfo=UTC)

    assert [policy.delay_seconds(attempt) for attempt in (1, 2, 3)] == [5, 10, 20]
    assert policy.next_run_at(3, now) == now + timedelta(seconds=20)


def test_successful_worker_execution_records_result_and_attempt(
    worker_runtime: tuple[FakeSession, ExecutionStore],
) -> None:
    async def exercise() -> None:
        session, store = worker_runtime
        job = make_job(name="email")
        store.jobs[job.id] = job
        registry = HandlerRegistry()

        async def send_email(payload: dict[str, Any]) -> dict[str, Any]:
            return {"recipient": payload["value"], "sent": True}

        registry.register("email", send_email)
        service = WorkerService(
            cast(AsyncSession, session),
            registry,
            ExponentialBackoffPolicy(1),
        )

        completed = await service.execute_next_job("worker-a")

        assert completed is not None
        assert completed.status is JobStatus.SUCCEEDED
        assert completed.result == {"recipient": 1, "sent": True}
        assert completed.attempts == 1
        assert completed.worker_id == "worker-a"
        attempt = next(iter(store.attempts.values()))
        assert attempt.success is True
        assert attempt.finished_at is not None

    asyncio.run(exercise())


def test_failure_schedules_retry_with_exponential_backoff(
    worker_runtime: tuple[FakeSession, ExecutionStore],
) -> None:
    async def exercise() -> None:
        session, store = worker_runtime
        job = make_job()
        store.jobs[job.id] = job
        registry = HandlerRegistry()

        async def flaky_handler(
            _payload: dict[str, Any],
        ) -> dict[str, Any] | None:
            raise RuntimeError("temporary failure")

        registry.register("dummy_handler", flaky_handler)
        service = WorkerService(
            cast(AsyncSession, session),
            registry,
            ExponentialBackoffPolicy(30),
        )
        started_at = utc_now()

        retried = await service.execute_next_job("worker-a")

        assert retried is not None
        assert retried.status is JobStatus.RETRY
        assert retried.attempts == 1
        assert retried.error_message == "temporary failure"
        assert retried.run_at >= started_at + timedelta(seconds=30)
        assert retried.worker_id is None
        attempt = next(iter(store.attempts.values()))
        assert attempt.success is False
        assert attempt.error_message == "temporary failure"

    asyncio.run(exercise())


def test_due_retry_can_be_claimed_and_executed_again(
    worker_runtime: tuple[FakeSession, ExecutionStore],
) -> None:
    async def exercise() -> None:
        session, store = worker_runtime
        job = make_job(max_attempts=2)
        store.jobs[job.id] = job
        registry = HandlerRegistry()
        call_count = 0

        async def fail_once(_payload: dict[str, Any]) -> dict[str, Any] | None:
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                raise RuntimeError("try again")
            return {"recovered": True}

        registry.register("dummy_handler", fail_once)
        service = WorkerService(
            cast(AsyncSession, session),
            registry,
            ExponentialBackoffPolicy(0),
        )

        first_outcome = await service.execute_next_job("worker-a")
        first_status = first_outcome.status if first_outcome is not None else None
        second_outcome = await service.execute_next_job("worker-b")

        assert first_outcome is not None
        assert first_status is JobStatus.RETRY
        assert second_outcome is not None
        assert second_outcome.status is JobStatus.SUCCEEDED
        assert second_outcome.attempts == 2
        assert second_outcome.worker_id == "worker-b"
        assert [attempt.success for attempt in store.attempts.values()] == [
            False,
            True,
        ]

    asyncio.run(exercise())


def test_exhausted_attempt_moves_job_to_dead_letter(
    worker_runtime: tuple[FakeSession, ExecutionStore],
) -> None:
    async def exercise() -> None:
        session, store = worker_runtime
        job = make_job(max_attempts=1, payload={"file": "image.png"})
        store.jobs[job.id] = job
        registry = HandlerRegistry()

        async def failing_handler(
            _payload: dict[str, Any],
        ) -> dict[str, Any] | None:
            raise ValueError("unsupported image")

        registry.register("dummy_handler", failing_handler)
        service = WorkerService(
            cast(AsyncSession, session),
            registry,
            ExponentialBackoffPolicy(1),
        )

        dead_job = await service.execute_next_job("worker-a")

        assert dead_job is not None
        assert dead_job.status is JobStatus.DEAD
        assert dead_job.attempts == 1
        assert dead_job.error_message == "unsupported image"
        assert len(store.dead_letters) == 1
        dead_letter = store.dead_letters[0]
        assert dead_letter.original_job_id == job.id
        assert dead_letter.payload == job.payload
        assert dead_letter.final_error == "unsupported image"

    asyncio.run(exercise())


def test_missing_handler_is_captured_as_execution_failure(
    worker_runtime: tuple[FakeSession, ExecutionStore],
) -> None:
    async def exercise() -> None:
        session, store = worker_runtime
        job = make_job(name="email")
        store.jobs[job.id] = job
        service = WorkerService(
            cast(AsyncSession, session),
            HandlerRegistry(),
            ExponentialBackoffPolicy(0),
        )

        retried = await service.execute_next_job("worker-a")

        assert retried is not None
        assert retried.status is JobStatus.RETRY
        assert "no handler is registered" in (retried.error_message or "")

    asyncio.run(exercise())
