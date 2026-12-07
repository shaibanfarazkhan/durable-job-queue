"""Opt-in worker interruption and lease-recovery test."""

import asyncio
import os
from uuid import uuid4

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.models import Job, JobAttempt, JobStatus
from app.services.recovery_service import RecoveryService
from app.workers.handler_registry import HandlerRegistry
from app.workers.runner import WorkerRunner
from tests.test_worker_service import (
    worker_sessions as postgres_worker_sessions_fixture,
)

RUN_CHAOS_TESTS = os.environ.get("RUN_CHAOS_TESTS") == "1"
__all__ = ["postgres_worker_sessions_fixture"]
pytestmark = [
    pytest.mark.chaos,
    pytest.mark.skipif(not RUN_CHAOS_TESTS, reason="set RUN_CHAOS_TESTS=1 to enable"),
]


def test_interrupted_worker_job_is_recovered(
    postgres_worker_sessions_fixture: async_sessionmaker[AsyncSession],
) -> None:
    async def exercise() -> None:
        started = asyncio.Event()
        worker_id = f"chaos-{uuid4()}"

        async def blocked_handler(_payload: dict[str, object]) -> dict[str, object]:
            started.set()
            await asyncio.Event().wait()
            return {}

        registry = HandlerRegistry()
        registry.register("block", blocked_handler)
        async with postgres_worker_sessions_fixture() as session:
            job = Job(name="block", payload={}, max_attempts=3)
            session.add(job)
            await session.commit()
            job_id = job.id

        runner = WorkerRunner(
            postgres_worker_sessions_fixture,
            registry,
            worker_id=worker_id,
            poll_interval_seconds=0.01,
            heartbeat_interval_seconds=0.01,
            worker_timeout_seconds=0.05,
        )
        process_task = asyncio.create_task(runner.run())
        await asyncio.wait_for(started.wait(), timeout=5)
        process_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await process_task

        await asyncio.sleep(0.08)
        async with postgres_worker_sessions_fixture() as session:
            reclaimed_count = await RecoveryService(
                session, timeout_seconds=0.05
            ).reclaim_expired_jobs()
            recovered_job = await session.get(Job, job_id)
            attempts = list(
                (
                    await session.scalars(
                        select(JobAttempt).where(JobAttempt.job_id == job_id)
                    )
                ).all()
            )

        assert reclaimed_count == 1
        assert recovered_job is not None
        assert recovered_job.status is JobStatus.RETRY
        assert recovered_job.worker_id is None
        assert len(attempts) == 1
        assert attempts[0].success is False
        assert attempts[0].finished_at is not None

    asyncio.run(exercise())
