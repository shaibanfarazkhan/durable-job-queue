"""Recovery of jobs whose owning worker stopped sending heartbeats."""

from sqlalchemy.ext.asyncio import AsyncSession

from app.repositories.job_repository import JobRepository


class RecoveryService:
    """Reclaim expired worker leases within caller-owned transactions."""

    def __init__(self, session: AsyncSession, timeout_seconds: float) -> None:
        if timeout_seconds <= 0:
            raise ValueError("timeout_seconds must be greater than zero")
        self._session = session
        self._repository = JobRepository(session)
        self._timeout_seconds = timeout_seconds

    async def reclaim_expired_jobs(self) -> int:
        """Requeue every expired RUNNING lease and close its open attempt."""
        reclaimed_count = 0
        async with self._session.begin():
            expired_jobs = await self._repository.list_expired_running_jobs(
                self._timeout_seconds
            )
            for job in expired_jobs:
                await self._repository.reclaim_expired_job(
                    job,
                    "Worker heartbeat expired; job returned to retry queue",
                )
                reclaimed_count += 1
        return reclaimed_count
