"""Opt-in multi-worker queue soak test."""

import asyncio
import os
import random
from uuid import uuid4

import pytest
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.models import Job, JobStatus
from app.workers.handler_registry import HandlerRegistry
from app.workers.runner import WorkerRunner
from tests.test_worker_service import (
    worker_sessions as postgres_worker_sessions_fixture,
)

RUN_SOAK_TESTS = os.environ.get("RUN_SOAK_TESTS") == "1"
__all__ = ["postgres_worker_sessions_fixture"]
pytestmark = [
    pytest.mark.soak,
    pytest.mark.skipif(not RUN_SOAK_TESTS, reason="set RUN_SOAK_TESTS=1 to enable"),
]


def test_thousands_of_jobs_with_worker_shutdowns(
    postgres_worker_sessions_fixture: async_sessionmaker[AsyncSession],
) -> None:
    async def exercise() -> None:
        worker_count = 4
        job_count = 2_000
        registry = HandlerRegistry()

        async def process(_payload: dict[str, object]) -> dict[str, object]:
            await asyncio.sleep(0.002)
            return {"processed": True}

        registry.register("soak", process)
        async with postgres_worker_sessions_fixture() as session:
            session.add_all(
                Job(name="soak", payload={"index": index}, max_attempts=5)
                for index in range(job_count)
            )
            await session.commit()

        runners = [
            WorkerRunner(
                postgres_worker_sessions_fixture,
                registry,
                worker_id=f"soak-{index}-{uuid4()}",
                poll_interval_seconds=0.005,
                heartbeat_interval_seconds=0.03,
                worker_timeout_seconds=0.25,
            )
            for index in range(worker_count)
        ]
        tasks = [asyncio.create_task(runner.run()) for runner in runners]
        random_source = random.Random(2026)
        try:
            for _ in range(3):
                await asyncio.sleep(random_source.uniform(0.02, 0.08))
                victim_index = random_source.randrange(worker_count)
                tasks[victim_index].cancel()
                with pytest.raises(asyncio.CancelledError):
                    await tasks[victim_index]
                replacement = WorkerRunner(
                    postgres_worker_sessions_fixture,
                    registry,
                    worker_id=f"soak-restart-{uuid4()}",
                    poll_interval_seconds=0.005,
                    heartbeat_interval_seconds=0.03,
                    worker_timeout_seconds=0.25,
                )
                runners[victim_index] = replacement
                tasks[victim_index] = asyncio.create_task(replacement.run())

            async def all_finished() -> bool:
                async with postgres_worker_sessions_fixture() as session:
                    unfinished = await session.scalar(
                        select(func.count(Job.id)).where(
                            Job.status != JobStatus.SUCCEEDED
                        )
                    )
                return unfinished == 0

            deadline = asyncio.get_running_loop().time() + 90
            while not await all_finished():
                if asyncio.get_running_loop().time() >= deadline:
                    raise AssertionError("soak jobs did not finish within 90 seconds")
                await asyncio.sleep(0.1)
        finally:
            for runner in runners:
                runner.stop()
            await asyncio.gather(*tasks, return_exceptions=True)

        async with postgres_worker_sessions_fixture() as session:
            completed_count = await session.scalar(
                select(func.count(Job.id)).where(Job.status == JobStatus.SUCCEEDED)
            )
        assert completed_count == job_count

    asyncio.run(exercise())
