"""Persistence operations for jobs."""

from typing import Any
from uuid import UUID

from sqlalchemy import case, func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import Job, JobPriority, JobStatus


class JobRepository:
    """Persist and query job records without owning transaction boundaries."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def create(self, job: Job) -> Job:
        """Add a job to the current transaction and flush generated values."""
        self._session.add(job)
        await self._session.flush()
        return job

    async def get(self, job_id: UUID) -> Job | None:
        """Fetch a job by its primary key."""
        return await self._session.get(Job, job_id)

    async def get_by_idempotency_key(self, idempotency_key: str) -> Job | None:
        """Fetch a job by its unique client idempotency key."""
        statement = select(Job).where(Job.idempotency_key == idempotency_key)
        return await self._session.scalar(statement)

    async def update_status(
        self,
        job_id: UUID,
        status: JobStatus,
        error_message: str | None = None,
    ) -> Job | None:
        """Change the stored status and error message for a job."""
        job = await self.get(job_id)
        if job is None:
            return None
        job.status = status
        job.error_message = error_message
        await self._session.flush()
        return job

    async def list_pending(self, limit: int = 100) -> list[Job]:
        """Return pending records in creation order, bounded by ``limit``."""
        if limit < 1:
            raise ValueError("limit must be greater than zero")
        statement = (
            select(Job)
            .where(Job.status == JobStatus.PENDING)
            .order_by(Job.created_at)
            .limit(limit)
        )
        result = await self._session.scalars(statement)
        return list(result.all())

    async def save_result(
        self,
        job_id: UUID,
        result: dict[str, Any] | None,
    ) -> Job | None:
        """Store a result payload without changing job state."""
        job = await self.get(job_id)
        if job is None:
            return None
        job.result = result
        await self._session.flush()
        return job

    async def claim_next_job(self) -> Job | None:
        """Select the highest-ranked due pending job while locking its row.

        The caller must hold a transaction until the row has transitioned to
        RUNNING. ``SKIP LOCKED`` allows concurrent workers to select different
        rows without waiting for each other's claims.
        """
        priority_rank = case(
            (Job.priority == JobPriority.HIGH, 3),
            (Job.priority == JobPriority.NORMAL, 2),
            (Job.priority == JobPriority.LOW, 1),
            else_=0,
        )
        statement = (
            select(Job)
            .where(Job.status == JobStatus.PENDING, Job.run_at <= func.now())
            .order_by(
                priority_rank.desc(),
                Job.run_at.asc(),
                Job.created_at.asc(),
                Job.id.asc(),
            )
            .limit(1)
            .with_for_update(skip_locked=True)
        )
        return await self._session.scalar(statement)

    async def mark_running(self, job_id: UUID, worker_id: str) -> Job | None:
        """Atomically transition a due pending job to RUNNING."""
        statement = (
            update(Job)
            .where(
                Job.id == job_id,
                Job.status == JobStatus.PENDING,
                Job.run_at <= func.now(),
            )
            .values(
                status=JobStatus.RUNNING,
                worker_id=worker_id,
                claimed_at=func.now(),
                heartbeat_at=None,
                updated_at=func.now(),
            )
            .returning(Job)
        )
        return await self._session.scalar(statement)

    async def mark_succeeded(
        self,
        job_id: UUID,
        worker_id: str,
        result: dict[str, Any] | None = None,
    ) -> Job | None:
        """Atomically complete a job owned by the given worker."""
        statement = (
            update(Job)
            .where(
                Job.id == job_id,
                Job.status == JobStatus.RUNNING,
                Job.worker_id == worker_id,
            )
            .values(
                status=JobStatus.SUCCEEDED,
                result=result,
                error_message=None,
                completed_at=func.now(),
                updated_at=func.now(),
            )
            .returning(Job)
        )
        return await self._session.scalar(statement)

    async def mark_failed(
        self,
        job_id: UUID,
        worker_id: str,
        error_message: str,
    ) -> Job | None:
        """Atomically fail a running job owned by the given worker."""
        statement = (
            update(Job)
            .where(
                Job.id == job_id,
                Job.status == JobStatus.RUNNING,
                Job.worker_id == worker_id,
            )
            .values(
                status=JobStatus.FAILED,
                error_message=error_message,
                completed_at=func.now(),
                updated_at=func.now(),
            )
            .returning(Job)
        )
        return await self._session.scalar(statement)
