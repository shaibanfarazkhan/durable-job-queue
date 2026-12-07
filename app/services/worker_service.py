"""Transactional worker job claiming and lifecycle transitions."""

from typing import Any
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.models import Job, JobStatus
from app.repositories.job_repository import JobRepository
from app.services.job_executor_service import JobExecutorService
from app.services.retry_policy import ExponentialBackoffPolicy
from app.workers.handler_registry import HandlerRegistry


class InvalidJobTransitionError(ValueError):
    """Raised when a job cannot make the requested lifecycle transition."""


class WorkerService:
    """Coordinate safe job claims and worker-owned state transitions."""

    def __init__(
        self,
        session: AsyncSession,
        handler_registry: HandlerRegistry | None = None,
        retry_policy: ExponentialBackoffPolicy | None = None,
    ) -> None:
        self._session = session
        self._repository = JobRepository(session)
        self._handler_registry = handler_registry or HandlerRegistry()
        self._retry_policy = retry_policy or ExponentialBackoffPolicy(
            get_settings().retry_base_delay_seconds
        )

    async def claim_next_job(self, worker_id: str | UUID) -> Job | None:
        """Claim one due pending or retry job for this worker, if available."""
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

    async def execute_next_job(self, worker_id: str | UUID) -> Job | None:
        """Claim one job and execute it once without starting a polling loop."""
        job = await self.claim_next_job(worker_id)
        if job is None:
            return None
        executor = JobExecutorService(
            self._session,
            self._handler_registry,
            self,
        )
        return await executor.execute(job)

    async def heartbeat(self, worker_id: str | UUID) -> None:
        """Persist this process's liveness signal."""
        async with self._session.begin():
            await self._repository.heartbeat_worker(
                self._normalize_worker_id(worker_id)
            )

    async def heartbeat_job(self, job_id: UUID, worker_id: str | UUID) -> bool:
        """Refresh the lease for this worker's currently running job."""
        async with self._session.begin():
            return await self._repository.heartbeat_job(
                job_id, self._normalize_worker_id(worker_id)
            )

    async def mark_running(self, job_id: UUID, worker_id: str | UUID) -> Job:
        """Transition one due PENDING or RETRY job to RUNNING for a worker."""
        normalized_worker_id = self._normalize_worker_id(worker_id)
        async with self._session.begin():
            job = await self._repository.get(job_id)
            if job is None or job.status not in (JobStatus.PENDING, JobStatus.RETRY):
                raise InvalidJobTransitionError(
                    f"Job {job_id} cannot transition to RUNNING"
                )
            updated = await self._repository.mark_running(job_id, normalized_worker_id)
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
        attempt_id: UUID | None = None,
    ) -> Job:
        """Transition a worker-owned RUNNING job to SUCCEEDED."""
        normalized_worker_id = self._normalize_worker_id(worker_id)
        async with self._session.begin():
            await self._require_worker_owned_running_job(job_id, normalized_worker_id)
            saved = await self._repository.save_execution_result(
                job_id, normalized_worker_id, result
            )
            if saved is None:
                raise InvalidJobTransitionError(
                    f"Job {job_id} can no longer save its result"
                )
            if attempt_id is not None:
                finished_attempt = await self._repository.finish_attempt(
                    attempt_id, success=True
                )
                if finished_attempt is None:
                    raise InvalidJobTransitionError(
                        f"Execution attempt {attempt_id} is already finished"
                    )
            updated = await self._repository.mark_succeeded(
                job_id, normalized_worker_id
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
        attempt_id: UUID | None = None,
    ) -> Job:
        """Schedule a retry or dead-letter an exhausted running job."""
        normalized_worker_id = self._normalize_worker_id(worker_id)
        async with self._session.begin():
            job = await self._require_worker_owned_running_job(
                job_id, normalized_worker_id
            )
            if job.attempts < 1:
                raise InvalidJobTransitionError(
                    f"Job {job_id} has no recorded execution attempt"
                )
            if attempt_id is not None:
                finished_attempt = await self._repository.finish_attempt(
                    attempt_id,
                    success=False,
                    error_message=error_message,
                )
                if finished_attempt is None:
                    raise InvalidJobTransitionError(
                        f"Execution attempt {attempt_id} is already finished"
                    )

            if job.attempts >= job.max_attempts:
                updated = await self._repository.move_to_dead_letter(
                    job_id, normalized_worker_id, error_message
                )
            else:
                next_run_at = self._retry_policy.next_run_at(job.attempts)
                updated = await self._repository.schedule_retry(
                    job_id,
                    normalized_worker_id,
                    error_message,
                    next_run_at,
                )
            if updated is None:
                raise InvalidJobTransitionError(
                    f"Job {job_id} can no longer be scheduled after failure"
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
