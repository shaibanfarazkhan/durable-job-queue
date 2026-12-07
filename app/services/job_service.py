"""Application service for client job submission."""

from datetime import UTC, datetime

from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.models import Job, JobPriority, JobStatus
from app.models.job import utc_now
from app.repositories.job_repository import JobRepository
from app.schemas.jobs import CreateJobRequest, CreateJobResponse


class JobRunAtInPastError(ValueError):
    """Raised when a job is submitted with a past run time."""


class JobService:
    """Validate submission requests and persist jobs."""

    def __init__(self, session: AsyncSession) -> None:
        self._session = session
        self._repository = JobRepository(session)

    async def submit(self, request: CreateJobRequest) -> CreateJobResponse:
        """Create a job or return the existing idempotent submission."""
        now = datetime.now(UTC)
        if request.run_at is not None and request.run_at <= now:
            raise JobRunAtInPastError("run_at must be in the future")

        if request.idempotency_key is not None:
            existing = await self._repository.get_by_idempotency_key(
                request.idempotency_key
            )
            if existing is not None:
                return self._to_response(existing)

        job = Job(
            name=request.name,
            payload=request.payload,
            priority=request.priority or JobPriority.NORMAL,
            run_at=request.run_at or utc_now(),
            max_attempts=get_settings().max_attempts,
            status=JobStatus.PENDING,
            attempts=0,
            idempotency_key=request.idempotency_key,
        )

        try:
            async with self._session.begin_nested():
                await self._repository.create(job)
        except IntegrityError:
            if request.idempotency_key is None:
                raise
            existing = await self._repository.get_by_idempotency_key(
                request.idempotency_key
            )
            if existing is None:
                raise
            return self._to_response(existing)

        await self._session.commit()
        return self._to_response(job)

    @staticmethod
    def _to_response(job: Job) -> CreateJobResponse:
        """Map persisted data to the stable submission response DTO."""
        return CreateJobResponse(
            job_id=job.id,
            status=job.status,
            created_at=job.created_at,
        )
