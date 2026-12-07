"""Read-only job lookup and aggregate query services."""

from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.models import JobStatus
from app.repositories.job_repository import JobRepository
from app.schemas.jobs import JobDetailResponse, JobStatsResponse


class JobQueryService:
    """Map repository reads into client-facing job response DTOs."""

    def __init__(self, session: AsyncSession) -> None:
        self._repository = JobRepository(session)

    async def get_job(self, job_id: UUID) -> JobDetailResponse | None:
        """Return a job's public status details, if it exists."""
        job_and_start_time = await self._repository.get_with_started_at(job_id)
        if job_and_start_time is None:
            return None
        job, started_at = job_and_start_time
        return JobDetailResponse(
            job_id=job.id,
            name=job.name,
            status=job.status,
            priority=job.priority,
            run_at=job.run_at,
            attempts=job.attempts,
            max_attempts=job.max_attempts,
            created_at=job.created_at,
            started_at=started_at,
            completed_at=job.completed_at,
            result=job.result,
            last_error=job.error_message,
        )

    async def get_stats(self) -> JobStatsResponse:
        """Count all records, including retries in the pending bucket."""
        counts = await self._repository.count_by_status()
        pending_count = counts.get(JobStatus.PENDING, 0) + counts.get(
            JobStatus.RETRY, 0
        )
        total_count = sum(counts.values())
        metrics = await self._repository.operational_metrics(
            get_settings().worker_timeout_seconds
        )
        return JobStatsResponse(
            pending_jobs=pending_count,
            running_jobs=counts.get(JobStatus.RUNNING, 0),
            succeeded_jobs=counts.get(JobStatus.SUCCEEDED, 0),
            failed_jobs=counts.get(JobStatus.FAILED, 0),
            dead_jobs=counts.get(JobStatus.DEAD, 0),
            total_jobs=total_count,
            **metrics,
        )
