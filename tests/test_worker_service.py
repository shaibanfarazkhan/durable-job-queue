"""Worker claim query and PostgreSQL concurrency tests."""

import asyncio
import os
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.dialects import postgresql
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from app.db.base import Base
from app.models import (
    DeadLetterJob,
    Job,
    JobAttempt,
    JobPriority,
    JobStatus,
    WorkerHeartbeat,
)
from app.models.job import utc_now
from app.repositories.job_repository import JobRepository
from app.services.recovery_service import RecoveryService
from app.services.worker_service import InvalidJobTransitionError, WorkerService

TEST_DATABASE_URL = os.environ.get("DURABLE_JOB_QUEUE_TEST_DATABASE_URL")


@pytest.fixture
def worker_sessions() -> Iterator[async_sessionmaker[AsyncSession]]:
    """Create an isolated schema in a dedicated PostgreSQL test database."""
    if TEST_DATABASE_URL is None:
        pytest.skip("DURABLE_JOB_QUEUE_TEST_DATABASE_URL is not configured")

    schema_name = f"worker_test_{uuid4().hex}"

    async def setup() -> tuple[
        AsyncEngine,
        AsyncEngine,
        async_sessionmaker[AsyncSession],
    ]:
        root_engine = create_async_engine(TEST_DATABASE_URL, pool_pre_ping=True)
        async with root_engine.begin() as connection:
            await connection.execute(text(f'CREATE SCHEMA "{schema_name}"'))

        isolated_engine = root_engine.execution_options(
            schema_translate_map={None: schema_name}
        )
        async with isolated_engine.begin() as connection:
            await connection.run_sync(Base.metadata.create_all)

        session_factory = async_sessionmaker(
            isolated_engine,
            class_=AsyncSession,
            expire_on_commit=False,
        )
        return root_engine, isolated_engine, session_factory

    root_engine, isolated_engine, session_factory = asyncio.run(setup())
    yield session_factory

    async def teardown() -> None:
        await isolated_engine.dispose()
        async with root_engine.begin() as connection:
            await connection.execute(text(f'DROP SCHEMA "{schema_name}" CASCADE'))
        await root_engine.dispose()

    asyncio.run(teardown())


def test_claim_query_uses_postgresql_skip_locked_and_ordering() -> None:
    async def inspect_query() -> str:
        from unittest.mock import AsyncMock

        session = AsyncMock(spec=AsyncSession)
        session.scalar.return_value = None
        await JobRepository(session).claim_next_job()
        statement = session.scalar.await_args.args[0]
        return str(
            statement.compile(dialect=postgresql.dialect())  # type: ignore[no-untyped-call]
        )

    sql = asyncio.run(inspect_query())

    assert "FOR UPDATE SKIP LOCKED" in sql
    assert "jobs.status IN" in sql
    assert "jobs.run_at <= now()" in sql
    assert sql.index("CASE") < sql.index("jobs.run_at ASC")
    assert sql.index("jobs.run_at ASC") < sql.index("jobs.created_at ASC")


def test_worker_claims_one_job(
    worker_sessions: async_sessionmaker[AsyncSession],
) -> None:
    async def exercise() -> None:
        async with worker_sessions() as session:
            jobs = [
                Job(name=f"job-{index}", payload={}, run_at=utc_now())
                for index in range(2)
            ]
            session.add_all(jobs)
            await session.commit()

        async with worker_sessions() as session:
            claimed = await WorkerService(session).claim_next_job("worker-a")

        assert claimed is not None
        assert claimed.status is JobStatus.RUNNING
        assert claimed.worker_id == "worker-a"
        assert claimed.claimed_at is not None
        assert claimed.heartbeat_at is None

        async with worker_sessions() as session:
            pending = await JobRepository(session).list_pending()
        assert len(pending) == 1

    asyncio.run(exercise())


def test_two_workers_never_claim_the_same_job(
    worker_sessions: async_sessionmaker[AsyncSession],
) -> None:
    async def exercise() -> None:
        async with worker_sessions() as session:
            session.add(Job(name="single", payload={}, run_at=utc_now()))
            await session.commit()

        async def claim(worker_id: str) -> Job | None:
            async with worker_sessions() as session:
                return await WorkerService(session).claim_next_job(worker_id)

        first, second = await asyncio.gather(claim("worker-a"), claim("worker-b"))
        claimed_jobs = [job for job in (first, second) if job is not None]

        assert len(claimed_jobs) == 1
        assert claimed_jobs[0].worker_id in {"worker-a", "worker-b"}

    asyncio.run(exercise())


def test_priority_run_at_and_creation_order(
    worker_sessions: async_sessionmaker[AsyncSession],
) -> None:
    async def exercise() -> None:
        now = datetime.now(UTC)
        high_earlier_run = Job(
            name="high-earlier-run",
            payload={},
            priority=JobPriority.HIGH,
            run_at=now - timedelta(minutes=5),
            created_at=now - timedelta(minutes=3),
        )
        high_earlier_created = Job(
            name="high-earlier-created",
            payload={},
            priority=JobPriority.HIGH,
            run_at=now - timedelta(minutes=1),
            created_at=now - timedelta(minutes=4),
        )
        high_later_created = Job(
            name="high-later-created",
            payload={},
            priority=JobPriority.HIGH,
            run_at=high_earlier_created.run_at,
            created_at=now - timedelta(minutes=2),
        )
        normal_earlier_run = Job(
            name="normal-earlier-run",
            payload={},
            priority=JobPriority.NORMAL,
            run_at=now - timedelta(days=1),
            created_at=now - timedelta(days=1),
        )
        async with worker_sessions() as session:
            session.add_all(
                [
                    high_later_created,
                    normal_earlier_run,
                    high_earlier_created,
                    high_earlier_run,
                ]
            )
            await session.commit()

        claimed_names: list[str] = []
        for worker_index in range(4):
            async with worker_sessions() as session:
                job = await WorkerService(session).claim_next_job(
                    f"worker-{worker_index}"
                )
            assert job is not None
            claimed_names.append(job.name)

        assert claimed_names == [
            "high-earlier-run",
            "high-earlier-created",
            "high-later-created",
            "normal-earlier-run",
        ]

    asyncio.run(exercise())


def test_scheduled_jobs_are_skipped_until_due(
    worker_sessions: async_sessionmaker[AsyncSession],
) -> None:
    async def exercise() -> None:
        future_job = Job(
            name="scheduled",
            payload={},
            run_at=datetime.now(UTC) + timedelta(hours=1),
        )
        async with worker_sessions() as session:
            session.add(future_job)
            await session.commit()
            job_id = future_job.id

        async with worker_sessions() as session:
            assert await WorkerService(session).claim_next_job("worker-a") is None

        async with worker_sessions() as session:
            job = await session.get(Job, job_id)
            assert job is not None
            job.run_at = utc_now() - timedelta(seconds=1)
            await session.commit()

        async with worker_sessions() as session:
            claimed = await WorkerService(session).claim_next_job("worker-a")
        assert claimed is not None
        assert claimed.id == job_id

    asyncio.run(exercise())


def test_success_and_failure_lifecycle_transitions(
    worker_sessions: async_sessionmaker[AsyncSession],
) -> None:
    async def exercise() -> None:
        async with worker_sessions() as session:
            succeeded = Job(name="succeeded", payload={}, run_at=utc_now())
            failed = Job(
                name="failed",
                payload={},
                run_at=utc_now(),
                attempts=1,
                max_attempts=3,
            )
            session.add_all([succeeded, failed])
            await session.commit()
            succeeded_id = succeeded.id
            failed_id = failed.id

        async with worker_sessions() as session:
            service = WorkerService(session)
            running = await service.mark_running(succeeded_id, "worker-a")
            assert running.status is JobStatus.RUNNING
            assert running.claimed_at is not None
            assert running.heartbeat_at is None

        async with worker_sessions() as session:
            succeeded_job = await WorkerService(session).mark_succeeded(
                succeeded_id, "worker-a", {"sent": True}
            )
        assert succeeded_job.status is JobStatus.SUCCEEDED
        assert succeeded_job.result == {"sent": True}
        assert succeeded_job.completed_at is not None

        async with worker_sessions() as session:
            service = WorkerService(session)
            await service.mark_running(failed_id, "worker-b")
            failed_job = await service.mark_failed(
                failed_id, "worker-b", "delivery failed"
            )
        assert failed_job.status is JobStatus.RETRY
        assert failed_job.error_message == "delivery failed"
        assert failed_job.completed_at is None
        assert failed_job.worker_id is None

    asyncio.run(exercise())


def test_invalid_lifecycle_transitions_are_rejected(
    worker_sessions: async_sessionmaker[AsyncSession],
) -> None:
    async def exercise() -> None:
        async with worker_sessions() as session:
            pending = Job(name="pending", payload={}, run_at=utc_now())
            session.add(pending)
            await session.commit()
            pending_id = pending.id

        async with worker_sessions() as session:
            with pytest.raises(InvalidJobTransitionError):
                await WorkerService(session).mark_succeeded(pending_id, "worker-a", {})

        async with worker_sessions() as session:
            await WorkerService(session).mark_running(pending_id, "worker-a")

        async with worker_sessions() as session:
            with pytest.raises(InvalidJobTransitionError):
                await WorkerService(session).mark_failed(
                    pending_id, "worker-b", "wrong worker"
                )

        async with worker_sessions() as session:
            await WorkerService(session).mark_succeeded(pending_id, "worker-a", {})

        async with worker_sessions() as session:
            with pytest.raises(InvalidJobTransitionError):
                await WorkerService(session).mark_running(pending_id, "worker-a")

    asyncio.run(exercise())


def test_recovery_requeues_jobs_with_expired_heartbeats(
    worker_sessions: async_sessionmaker[AsyncSession],
) -> None:
    async def exercise() -> None:
        stale_time = utc_now() - timedelta(minutes=5)
        async with worker_sessions() as session:
            job = Job(
                name="stale",
                payload={"value": 1},
                status=JobStatus.RUNNING,
                worker_id="worker-stale",
                claimed_at=stale_time,
                heartbeat_at=stale_time,
                attempts=1,
                max_attempts=3,
            )
            session.add(job)
            await session.flush()
            from app.models import JobAttempt

            attempt = JobAttempt(
                job_id=job.id,
                worker_id="worker-stale",
                started_at=stale_time,
            )
            session.add(attempt)
            await session.commit()
            job_id = job.id
            attempt_id = attempt.id

        async with worker_sessions() as session:
            reclaimed = await RecoveryService(
                session, timeout_seconds=30
            ).reclaim_expired_jobs()
        assert reclaimed == 1

        async with worker_sessions() as session:
            recovered_job = await session.get(Job, job_id)
            recovered_attempt = await session.get(JobAttempt, attempt_id)
        assert recovered_job is not None
        assert recovered_job.status is JobStatus.RETRY
        assert recovered_job.worker_id is None
        assert recovered_job.heartbeat_at is None
        assert recovered_job.error_message is not None
        assert recovered_attempt is not None
        assert recovered_attempt.success is False
        assert recovered_attempt.finished_at is not None

    asyncio.run(exercise())


def test_recovery_keeps_recently_heartbeat_jobs_running(
    worker_sessions: async_sessionmaker[AsyncSession],
) -> None:
    async def exercise() -> None:
        async with worker_sessions() as session:
            job = Job(
                name="active",
                payload={},
                status=JobStatus.RUNNING,
                worker_id="worker-active",
                claimed_at=utc_now() - timedelta(minutes=5),
                heartbeat_at=utc_now(),
            )
            session.add(job)
            await session.commit()
            job_id = job.id

        async with worker_sessions() as session:
            reclaimed = await RecoveryService(
                session, timeout_seconds=30
            ).reclaim_expired_jobs()
        assert reclaimed == 0

        async with worker_sessions() as session:
            unchanged = await session.get(Job, job_id)
        assert unchanged is not None
        assert unchanged.status is JobStatus.RUNNING

    asyncio.run(exercise())


def test_operational_metrics_cover_latency_retries_workers_and_queue(
    worker_sessions: async_sessionmaker[AsyncSession],
) -> None:
    async def exercise() -> None:
        now = utc_now()
        queued_job = Job(
            name="queued",
            payload={},
            status=JobStatus.PENDING,
            created_at=now - timedelta(seconds=60),
            run_at=now + timedelta(seconds=120),
        )
        completed_job = Job(
            name="completed",
            payload={},
            status=JobStatus.DEAD,
            created_at=now - timedelta(seconds=10),
        )
        async with worker_sessions() as session:
            session.add_all(
                [queued_job, completed_job, WorkerHeartbeat(worker_id="live-worker")]
            )
            await session.flush()
            session.add(
                JobAttempt(
                    job_id=completed_job.id,
                    worker_id="worker-old",
                    started_at=now - timedelta(seconds=8),
                    finished_at=now - timedelta(seconds=5),
                    success=False,
                    error_message="failed",
                )
            )
            session.add(
                DeadLetterJob(
                    original_job_id=completed_job.id,
                    payload={},
                    final_error="failed",
                )
            )
            await session.commit()

        async with worker_sessions() as session:
            metrics = await JobRepository(session).operational_metrics(60)

        assert metrics["active_workers"] == 1
        assert metrics["queue_depth"] == 1
        assert metrics["scheduled_jobs"] == 1
        assert 59 <= metrics["oldest_queued_age_seconds"] <= 62
        assert metrics["average_queue_latency_seconds"] == pytest.approx(2, abs=0.1)
        assert metrics["average_processing_latency_seconds"] == pytest.approx(
            3, abs=0.1
        )
        assert metrics["retry_count"] == 1
        assert metrics["dead_letter_count"] == 1

    asyncio.run(exercise())
