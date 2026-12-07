"""Transactional worker job claiming and lifecycle transitions."""

from typing import Any
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from app.models import Job, JobStatus
from app.repositories.job_repository import JobRepository


class InvalidJobTransitionError(ValueError):
    """Raised when a job cannot make the requested lifecycle transition."""


class WorkerService:
    """Coordinate safe job claims and worker-owned state transitions."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session
        self._repository = JobRepository(session)

    async def claim_next_job(self, worker_id: str | UUID) -> Job | None:
        """Claim one due pending job for this worker, if one is available."""
        normalized_worker_id = self._normalize_worker_id(worker_id)
        async with self._session.begin():
            candidate = await self._repository.claim_next_job()
            if candidate is None:
                return None
            claimed = await self._repository.mark_running(
                candidate.id, normalized_worker_id
            )
            if claimed is None:
                raise InvalidJobTransitionError(
                    f"Job {candidate.id} is no longer eligible to run"
                )
            return claimed

    async def mark_running(self, job_id: UUID, worker_id: str | UUID) -> Job:
        """Transition one due PENDING job to RUNNING for a worker."""
        normalized_worker_id = self._normalize_worker_id(worker_id)
        async with self._session.begin():
            job = await self._repository.get(job_id)
            if job is None or job.status is not JobStatus.PENDING:
                raise InvalidJobTransitionError(
                    f"Job {job_id} cannot transition to RUNNING"
                )
            updated = await self._repository.mark_running(
                job_id, normalized_worker_id
            )
            if updated is None:
                raise InvalidJobTransitionError(
                    f"Job {job_id} is not due or is no longer PENDING"
                )
            return updated

    async def mark_succeeded(
        self,
        job_id: UUID,
        worker_id: str | UUID,
        result: dict[str, Any] | None = None,
    ) -> Job:
        """Transition a worker-owned RUNNING job to SUCCEEDED."""
        normalized_worker_id = self._normalize_worker_id(worker_id)
        async with self._session.begin():
            await self._require_worker_owned_running_job(
                job_id, normalized_worker_id
            )
            updated = await self._repository.mark_succeeded(
                job_id, normalized_worker_id, result
            )
            if updated is None:
                raise InvalidJobTransitionError(
                    f"Job {job_id} can no longer transition to SUCCEEDED"
                )
            return updated

    async def mark_failed(
        self,
        job_id: UUID,
        worker_id: str | UUID,
        error_message: str,
    ) -> Job:
        """Transition a worker-owned RUNNING job to FAILED."""
        normalized_worker_id = self._normalize_worker_id(worker_id)
        async with self._session.begin():
            await self._require_worker_owned_running_job(
                job_id, normalized_worker_id
            )
            updated = await self._repository.mark_failed(
                job_id, normalized_worker_id, error_message
            )
            if updated is None:
                raise InvalidJobTransitionError(
                    f"Job {job_id} can no longer transition to FAILED"
                )
            return updated

    async def _require_worker_owned_running_job(
        self,
        job_id: UUID,
        worker_id: str,
    ) -> Job:
        """Check the source state and owner before a terminal transition."""
        job = await self._repository.get(job_id)
        if (
            job is None
            or job.status is not JobStatus.RUNNING
            or job.worker_id != worker_id
        ):
            raise InvalidJobTransitionError(
                f"Job {job_id} is not RUNNING under worker {worker_id}"
            )
        return job

    @staticmethod
    def _normalize_worker_id(worker_id: str | UUID) -> str:
        """Normalize a worker UUID or string to its persisted representation."""
        normalized = str(worker_id).strip()
        if not normalized:
            raise ValueError("worker_id must not be empty")
        if len(normalized) > 255:
            raise ValueError("worker_id must be at most 255 characters")
        return normalized
