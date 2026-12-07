"""Persistence operations for jobs."""

from typing import Any
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import Job, JobStatus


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
