"""Persistence operations for jobs."""

from datetime import datetime
from typing import Any, TypedDict
from uuid import UUID

from sqlalchemy import case, func, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import (
    DeadLetterJob,
    Job,
    JobAttempt,
    JobPriority,
    JobStatus,
    WorkerHeartbeat,
)
from app.models.job import utc_now


class OperationalMetrics(TypedDict):
    """Aggregated operational values used by dashboard statistics."""

    active_workers: int
    queue_depth: int
    scheduled_jobs: int
    oldest_queued_age_seconds: float
    average_queue_latency_seconds: float
    average_processing_latency_seconds: float
    retry_count: int
    dead_letter_count: int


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

    async def get_with_started_at(
        self,
        job_id: UUID,
    ) -> tuple[Job, datetime | None] | None:
        """Fetch a job and its latest execution start, falling back to claim time."""
        latest_attempt_started_at = (
            select(JobAttempt.started_at)
            .where(JobAttempt.job_id == Job.id)
            .order_by(JobAttempt.started_at.desc())
            .limit(1)
            .scalar_subquery()
        )
        statement = select(
            Job,
            func.coalesce(latest_attempt_started_at, Job.claimed_at),
        ).where(Job.id == job_id)
        row = (await self._session.execute(statement)).one_or_none()
        if row is None:
            return None
        return row[0], row[1]

    async def count_by_status(self) -> dict[JobStatus, int]:
        """Return persisted job totals grouped by lifecycle status."""
        statement = select(Job.status, func.count(Job.id)).group_by(Job.status)
        result = await self._session.execute(statement)
        return {status: count for status, count in result.all()}

    async def heartbeat_worker(self, worker_id: str) -> None:
        """Insert or refresh a worker process liveness record."""
        statement = insert(WorkerHeartbeat).values(
            worker_id=worker_id, heartbeat_at=func.now()
        )
        statement = statement.on_conflict_do_update(
            index_elements=[WorkerHeartbeat.worker_id],
            set_={"heartbeat_at": func.now()},
        )
        await self._session.execute(statement)

    async def heartbeat_job(self, job_id: UUID, worker_id: str) -> bool:
        """Refresh the lease heartbeat for a job still owned by the worker."""
        statement = (
            update(Job)
            .where(
                Job.id == job_id,
                Job.status == JobStatus.RUNNING,
                Job.worker_id == worker_id,
            )
            .values(heartbeat_at=func.now(), updated_at=func.now())
            .returning(Job.id)
        )
        return (await self._session.scalar(statement)) is not None

    async def list_expired_running_jobs(self, timeout_seconds: float) -> list[Job]:
        """Lock running jobs whose latest heartbeat or claim has expired."""
        cutoff = func.now() - func.make_interval(0, 0, 0, 0, 0, 0, timeout_seconds)
        statement = (
            select(Job)
            .where(
                Job.status == JobStatus.RUNNING,
                func.coalesce(Job.heartbeat_at, Job.claimed_at) < cutoff,
            )
            .order_by(Job.id)
            .with_for_update(skip_locked=True)
        )
        result = await self._session.scalars(statement)
        return list(result.all())

    async def reclaim_expired_job(self, job: Job, error_message: str) -> Job:
        """Close a stale attempt and retry or dead-letter the exhausted job."""
        attempt_statement = (
            update(JobAttempt)
            .where(
                JobAttempt.job_id == job.id,
                JobAttempt.finished_at.is_(None),
            )
            .values(
                success=False,
                error_message=error_message,
                finished_at=func.now(),
            )
        )
        await self._session.execute(attempt_statement)
        job.error_message = error_message
        if job.attempts >= job.max_attempts:
            self._session.add(
                DeadLetterJob(
                    original_job_id=job.id,
                    payload=job.payload,
                    final_error=error_message,
                )
            )
            job.status = JobStatus.DEAD
            job.completed_at = utc_now()
        else:
            job.status = JobStatus.RETRY
            job.run_at = utc_now()
            job.completed_at = None
        job.worker_id = None
        job.claimed_at = None
        job.heartbeat_at = None
        job.updated_at = utc_now()
        await self._session.flush()
        return job

    async def count_due_jobs(self) -> int:
        """Count queued jobs eligible for immediate execution."""
        statement = select(func.count(Job.id)).where(
            Job.status.in_((JobStatus.PENDING, JobStatus.RETRY)),
            Job.run_at <= func.now(),
        )
        return int((await self._session.scalar(statement)) or 0)

    async def count_live_workers(self, timeout_seconds: float) -> int:
        """Count worker liveness records updated within the timeout window."""
        cutoff = func.now() - func.make_interval(0, 0, 0, 0, 0, 0, timeout_seconds)
        statement = select(func.count(WorkerHeartbeat.worker_id)).where(
            WorkerHeartbeat.heartbeat_at >= cutoff
        )
        return int((await self._session.scalar(statement)) or 0)

    async def queue_depth(self) -> int:
        """Count all waiting jobs, including scheduled jobs and retries."""
        statement = select(func.count(Job.id)).where(
            Job.status.in_((JobStatus.PENDING, JobStatus.RETRY))
        )
        return int((await self._session.scalar(statement)) or 0)

    async def operational_metrics(
        self, worker_timeout_seconds: float
    ) -> OperationalMetrics:
        """Aggregate worker liveness, queue age, execution latency, and failures."""
        first_attempts = (
            select(
                JobAttempt.job_id.label("job_id"),
                func.min(JobAttempt.started_at).label("first_started_at"),
            )
            .group_by(JobAttempt.job_id)
            .subquery()
        )
        queue_latency_statement = select(
            func.avg(
                func.extract(
                    "epoch", first_attempts.c.first_started_at - Job.created_at
                )
            )
        ).join(first_attempts, first_attempts.c.job_id == Job.id)
        processing_latency_statement = select(
            func.avg(
                func.extract("epoch", JobAttempt.finished_at - JobAttempt.started_at)
            )
        ).where(JobAttempt.finished_at.is_not(None))
        queue_age_statement = select(
            func.extract("epoch", func.now() - func.min(Job.created_at))
        ).where(Job.status.in_((JobStatus.PENDING, JobStatus.RETRY)))
        scheduled_statement = select(func.count(Job.id)).where(
            Job.status.in_((JobStatus.PENDING, JobStatus.RETRY)),
            Job.run_at > func.now(),
        )
        retries_statement = select(func.count(JobAttempt.id)).where(
            JobAttempt.success.is_(False)
        )
        dead_letters_statement = select(func.count(DeadLetterJob.id))

        queue_latency = await self._session.scalar(queue_latency_statement)
        processing_latency = await self._session.scalar(processing_latency_statement)
        oldest_queue_age = await self._session.scalar(queue_age_statement)
        scheduled_jobs = await self._session.scalar(scheduled_statement)
        retry_count = await self._session.scalar(retries_statement)
        dead_letter_count = await self._session.scalar(dead_letters_statement)
        return {
            "active_workers": await self.count_live_workers(worker_timeout_seconds),
            "queue_depth": await self.queue_depth(),
            "scheduled_jobs": int(scheduled_jobs or 0),
            "oldest_queued_age_seconds": float(oldest_queue_age or 0),
            "average_queue_latency_seconds": float(queue_latency or 0),
            "average_processing_latency_seconds": float(processing_latency or 0),
            "retry_count": int(retry_count or 0),
            "dead_letter_count": int(dead_letter_count or 0),
        }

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
        """Select the highest-ranked due pending or retry job while locking it.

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
            .where(
                Job.status.in_((JobStatus.PENDING, JobStatus.RETRY)),
                Job.run_at <= func.now(),
            )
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
        """Atomically transition a due PENDING or RETRY job to RUNNING."""
        statement = (
            update(Job)
            .where(
                Job.id == job_id,
                Job.status.in_((JobStatus.PENDING, JobStatus.RETRY)),
                Job.run_at <= func.now(),
            )
            .values(
                status=JobStatus.RUNNING,
                worker_id=worker_id,
                claimed_at=func.now(),
                heartbeat_at=None,
                error_message=None,
                updated_at=func.now(),
            )
            .returning(Job)
        )
        return await self._session.scalar(statement)

    async def mark_succeeded(
        self,
        job_id: UUID,
        worker_id: str,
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
                error_message=None,
                completed_at=func.now(),
                updated_at=func.now(),
            )
            .returning(Job)
        )
        return await self._session.scalar(statement)

    async def begin_attempt(
        self,
        job_id: UUID,
        worker_id: str,
    ) -> tuple[Job, JobAttempt] | None:
        """Increment the execution count and persist its attempt record."""
        statement = (
            update(Job)
            .where(
                Job.id == job_id,
                Job.status == JobStatus.RUNNING,
                Job.worker_id == worker_id,
            )
            .values(attempts=Job.attempts + 1, updated_at=func.now())
            .returning(Job)
        )
        job = await self._session.scalar(statement)
        if job is None:
            return None

        attempt = JobAttempt(job_id=job.id, worker_id=worker_id)
        self._session.add(attempt)
        await self._session.flush()
        return job, attempt

    async def finish_attempt(
        self,
        attempt_id: UUID,
        success: bool,
        error_message: str | None = None,
    ) -> JobAttempt | None:
        """Record the outcome and finish time for one execution attempt."""
        statement = (
            update(JobAttempt)
            .where(JobAttempt.id == attempt_id, JobAttempt.finished_at.is_(None))
            .values(
                success=success,
                error_message=error_message,
                finished_at=func.now(),
            )
            .returning(JobAttempt)
        )
        return await self._session.scalar(statement)

    async def save_execution_result(
        self,
        job_id: UUID,
        worker_id: str,
        result: dict[str, Any] | None,
    ) -> Job | None:
        """Persist a handler result for a job still owned by its worker."""
        statement = (
            update(Job)
            .where(
                Job.id == job_id,
                Job.status == JobStatus.RUNNING,
                Job.worker_id == worker_id,
            )
            .values(result=result, updated_at=func.now())
            .returning(Job)
        )
        return await self._session.scalar(statement)

    async def schedule_retry(
        self,
        job_id: UUID,
        worker_id: str,
        error_message: str,
        run_at: datetime,
    ) -> Job | None:
        """Persist a retry state and release its current worker claim."""
        statement = (
            update(Job)
            .where(
                Job.id == job_id,
                Job.status == JobStatus.RUNNING,
                Job.worker_id == worker_id,
            )
            .values(
                status=JobStatus.RETRY,
                run_at=run_at,
                error_message=error_message,
                worker_id=None,
                claimed_at=None,
                heartbeat_at=None,
                completed_at=None,
                updated_at=func.now(),
            )
            .returning(Job)
        )
        return await self._session.scalar(statement)

    async def move_to_dead_letter(
        self,
        job_id: UUID,
        worker_id: str,
        final_error: str,
    ) -> Job | None:
        """Persist a dead-letter copy and mark its owned job DEAD."""
        job_statement = (
            select(Job)
            .where(
                Job.id == job_id,
                Job.status == JobStatus.RUNNING,
                Job.worker_id == worker_id,
            )
            .with_for_update()
        )
        job = await self._session.scalar(job_statement)
        if job is None:
            return None

        dead_letter = DeadLetterJob(
            original_job_id=job.id,
            payload=job.payload,
            final_error=final_error,
        )
        self._session.add(dead_letter)
        job.status = JobStatus.DEAD
        job.error_message = final_error
        job.completed_at = utc_now()
        job.updated_at = utc_now()
        await self._session.flush()
        return job
