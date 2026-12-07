"""Long-running worker process entry point."""

from __future__ import annotations

import asyncio
import importlib
import logging
import signal
from uuid import UUID, uuid4

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.core.config import get_settings
from app.core.logging import configure_logging
from app.db.session import get_engine
from app.services.job_executor_service import JobExecutorService
from app.services.recovery_service import RecoveryService
from app.services.worker_service import WorkerService
from app.workers.handler_registry import HandlerRegistry

logger = logging.getLogger(__name__)


class WorkerRunner:
    """Poll for work, refresh leases, and stop cleanly when requested."""

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        handler_registry: HandlerRegistry,
        *,
        worker_id: str | None = None,
        poll_interval_seconds: float | None = None,
        heartbeat_interval_seconds: float | None = None,
        worker_timeout_seconds: float | None = None,
    ) -> None:
        settings = get_settings()
        self._session_factory = session_factory
        self._handler_registry = handler_registry
        self.worker_id = worker_id or str(uuid4())
        self._poll_interval = (
            settings.worker_poll_interval_seconds
            if poll_interval_seconds is None
            else poll_interval_seconds
        )
        self._heartbeat_interval = (
            settings.worker_heartbeat_interval_seconds
            if heartbeat_interval_seconds is None
            else heartbeat_interval_seconds
        )
        self._worker_timeout = (
            settings.worker_timeout_seconds
            if worker_timeout_seconds is None
            else worker_timeout_seconds
        )
        if (
            min(self._poll_interval, self._heartbeat_interval, self._worker_timeout)
            <= 0
        ):
            raise ValueError("worker intervals and timeout must be greater than zero")
        if self._heartbeat_interval >= self._worker_timeout:
            raise ValueError("heartbeat interval must be below worker timeout")
        self._stop = asyncio.Event()

    def stop(self) -> None:
        """Request graceful shutdown after the current job finishes."""
        self._stop.set()

    async def run(self) -> None:
        """Continuously heartbeat, recover leases, and execute available jobs."""
        while not self._stop.is_set():
            try:
                async with self._session_factory() as session:
                    service = WorkerService(session, self._handler_registry)
                    await service.heartbeat(self.worker_id)
                    await RecoveryService(
                        session, self._worker_timeout
                    ).reclaim_expired_jobs()
                    claimed = await service.claim_next_job(self.worker_id)
                    if claimed is not None:
                        heartbeat_task = asyncio.create_task(
                            self._heartbeat_job(claimed.id)
                        )
                        try:
                            await JobExecutorService(
                                session, self._handler_registry, service
                            ).execute(claimed)
                        finally:
                            heartbeat_task.cancel()
                            try:
                                await heartbeat_task
                            except asyncio.CancelledError:
                                pass
                        continue
            except asyncio.CancelledError:
                self.stop()
                logger.info(
                    "worker_shutdown_requested", extra={"worker_id": self.worker_id}
                )
                raise
            except Exception:
                # The next iteration retries transient database/service errors.
                logger.exception(
                    "worker_iteration_failed",
                    extra={"worker_id": self.worker_id},
                )

            try:
                await asyncio.wait_for(self._stop.wait(), timeout=self._poll_interval)
            except TimeoutError:
                continue
        logger.info("worker_stopped", extra={"worker_id": self.worker_id})

    async def _heartbeat_job(self, job_id: UUID) -> None:
        """Refresh process and job lease heartbeats during handler execution."""
        while True:
            await asyncio.sleep(self._heartbeat_interval)
            async with self._session_factory() as session:
                service = WorkerService(session, self._handler_registry)
                await service.heartbeat(self.worker_id)
                if not await service.heartbeat_job(job_id, self.worker_id):
                    return


def create_handler_registry() -> HandlerRegistry:
    """Load registered application handlers from the configured module."""
    registry = HandlerRegistry()
    module_path = get_settings().worker_handler_module
    if not module_path:
        logger.critical("worker_handler_module_missing")
        raise RuntimeError(
            "WORKER_HANDLER_MODULE must configure at least one worker handler"
        )
    module = importlib.import_module(module_path)
    register = getattr(module, "register_handlers", None)
    if not callable(register):
        raise RuntimeError(
            f"worker handler module {module_path!r} must define register_handlers"
        )
    register(registry)
    if len(registry) == 0:
        logger.critical(
            "worker_handler_module_registered_no_handlers",
            extra={"handler_module": module_path},
        )
        raise RuntimeError(
            f"worker handler module {module_path!r} registered no handlers"
        )
    return registry


async def _run_process() -> None:
    """Run the default worker process until SIGINT or SIGTERM."""
    from sqlalchemy.ext.asyncio import async_sessionmaker

    from app.db.session import dispose_engine

    settings = get_settings()
    configure_logging(settings.log_level)
    factory = async_sessionmaker(
        get_engine(), class_=AsyncSession, expire_on_commit=False
    )
    runner = WorkerRunner(factory, create_handler_registry())
    loop = asyncio.get_running_loop()
    for termination_signal in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(termination_signal, runner.stop)
    try:
        await runner.run()
    finally:
        await dispose_engine()


def main() -> None:
    """Start the worker process."""
    asyncio.run(_run_process())


if __name__ == "__main__":
    main()
