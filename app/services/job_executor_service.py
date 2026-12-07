"""Execute one claimed job through its registered handler."""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING

from sqlalchemy.ext.asyncio import AsyncSession

from app.models import Job, JobStatus
from app.repositories.job_repository import JobRepository
from app.workers.handler_registry import HandlerRegistry

if TYPE_CHECKING:
    from app.services.worker_service import WorkerService

logger = logging.getLogger(__name__)


class JobExecutorService:
    """Run a handler and persist its attempt outcome through worker lifecycle APIs."""

    def __init__(
        self,
        session: AsyncSession,
        handler_registry: HandlerRegistry,
        worker_service: WorkerService,
    ) -> None:
        self._session = session
        self._repository = JobRepository(session)
        self._handler_registry = handler_registry
        self._worker_service = worker_service

    async def execute(self, job: Job) -> Job:
        """Execute a claimed job once and persist success, retry, or dead status."""
        worker_id = job.worker_id
        if job.status is not JobStatus.RUNNING or worker_id is None:
            raise ValueError("job must be RUNNING and assigned to a worker")

        async with self._session.begin():
            started = await self._repository.begin_attempt(job.id, worker_id)
            if started is None:
                raise ValueError("job is no longer RUNNING under its assigned worker")
            current_job, attempt = started

        try:
            handler = self._handler_registry.get(current_job.name)
            result = await handler(current_job.payload)
        except Exception as error:
            error_message = str(error).strip() or type(error).__name__
            logger.warning(
                "job_handler_failed",
                extra={
                    "job_id": str(current_job.id),
                    "job_name": current_job.name,
                    "worker_id": worker_id,
                    "attempt": current_job.attempts,
                    "exception_type": type(error).__name__,
                },
            )
            return await self._worker_service.mark_failed(
                current_job.id,
                worker_id,
                error_message,
                attempt_id=attempt.id,
            )

        completed = await self._worker_service.mark_succeeded(
            current_job.id,
            worker_id,
            result,
            attempt_id=attempt.id,
        )
        logger.info(
            "job_handler_succeeded",
            extra={
                "job_id": str(current_job.id),
                "job_name": current_job.name,
                "worker_id": worker_id,
                "attempt": current_job.attempts,
            },
        )
        return completed
