"""Opt-in process-kill test proving PostgreSQL lease recovery."""

import asyncio
import os
import sys
from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy import delete, select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.db.base import Base
from app.models import Job, JobAttempt, JobStatus, WorkerHeartbeat
from app.services.recovery_service import RecoveryService

RUN_CHAOS_TESTS = os.environ.get("RUN_CHAOS_TESTS") == "1"
TEST_DATABASE_URL = os.environ.get("DURABLE_JOB_QUEUE_TEST_DATABASE_URL")
pytestmark = [
    pytest.mark.chaos,
    pytest.mark.skipif(not RUN_CHAOS_TESTS, reason="set RUN_CHAOS_TESTS=1 to enable"),
    pytest.mark.skipif(
        TEST_DATABASE_URL is None,
        reason="DURABLE_JOB_QUEUE_TEST_DATABASE_URL is not configured",
    ),
]


def test_killed_worker_is_recovered_from_postgres_lease(tmp_path: Path) -> None:
    async def exercise() -> None:
        if TEST_DATABASE_URL is None:
            pytest.skip("DURABLE_JOB_QUEUE_TEST_DATABASE_URL is not configured")

        engine = create_async_engine(TEST_DATABASE_URL, pool_pre_ping=True)
        session_factory = async_sessionmaker(engine, expire_on_commit=False)
        job_id = uuid4()
        marker_path = tmp_path / "handler-started"
        process: asyncio.subprocess.Process | None = None
        worker_id: str | None = None

        async with engine.begin() as connection:
            await connection.run_sync(Base.metadata.create_all)

        try:
            async with session_factory() as session:
                session.add(
                    Job(
                        id=job_id,
                        name="chaos_block",
                        payload={},
                        max_attempts=3,
                    )
                )
                await session.commit()

            process_env = os.environ.copy()
            process_env.update(
                {
                    "DATABASE_URL": TEST_DATABASE_URL,
                    "WORKER_HANDLER_MODULE": "tests.chaos_handlers",
                    "WORKER_CHAOS_MARKER": str(marker_path),
                    "WORKER_POLL_INTERVAL_SECONDS": "0.02",
                    "WORKER_HEARTBEAT_INTERVAL_SECONDS": "0.05",
                    "WORKER_TIMEOUT_SECONDS": "0.5",
                    "LOG_LEVEL": "ERROR",
                }
            )
            process = await asyncio.create_subprocess_exec(
                sys.executable,
                "-m",
                "app.workers.runner",
                env=process_env,
                stdout=asyncio.subprocess.DEVNULL,
                stderr=asyncio.subprocess.DEVNULL,
            )

            deadline = asyncio.get_running_loop().time() + 20
            while not await asyncio.to_thread(marker_path.exists):
                if process.returncode is not None:
                    raise AssertionError(
                        f"worker exited before entering handler: {process.returncode}"
                    )
                if asyncio.get_running_loop().time() >= deadline:
                    raise AssertionError("worker did not enter the blocking handler")
                await asyncio.sleep(0.05)

            process.kill()
            await asyncio.wait_for(process.wait(), timeout=10)
            await asyncio.sleep(0.7)

            async with session_factory() as session:
                stale_job = await session.get(Job, job_id)
                assert stale_job is not None
                worker_id = stale_job.worker_id
                reclaimed_count = await RecoveryService(
                    session, timeout_seconds=0.5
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
        finally:
            if process is not None and process.returncode is None:
                process.kill()
                await asyncio.wait_for(process.wait(), timeout=10)
            async with session_factory() as session:
                await session.execute(delete(Job).where(Job.id == job_id))
                if worker_id is not None:
                    await session.execute(
                        delete(WorkerHeartbeat).where(
                            WorkerHeartbeat.worker_id == worker_id
                        )
                    )
                await session.commit()
            await engine.dispose()

    asyncio.run(exercise())
