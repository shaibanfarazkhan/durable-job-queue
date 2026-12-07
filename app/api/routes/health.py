"""Service and dependency health endpoint."""

import logging
from typing import Annotated, Literal, TypedDict

from fastapi import APIRouter, Depends, Request, Response, status
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.config import get_settings
from app.db.session import get_session
from app.repositories.job_repository import JobRepository

router = APIRouter()
logger = logging.getLogger(__name__)


class HealthResponse(TypedDict):
    """Health endpoint response with dependency and worker state."""

    status: Literal["ok", "degraded"]
    database_connected: bool
    worker_status: Literal["running", "offline"]
    queue_depth: int | None


@router.get(
    "/health",
    response_model=HealthResponse,
    responses={503: {"model": HealthResponse, "description": "Service degraded"}},
)
async def health_check(
    request: Request,
    response: Response,
    session: Annotated[AsyncSession, Depends(get_session)],
) -> HealthResponse:
    """Report database connectivity, active workers, and queued job depth."""
    try:
        await session.execute(text("SELECT 1"))
        repository = JobRepository(session)
        settings = get_settings()
        live_workers = await repository.count_live_workers(
            settings.worker_timeout_seconds
        )
        queue_depth = await repository.queue_depth()
    except SQLAlchemyError:
        logger.exception(
            "health_check_database_unavailable",
            extra={"request_id": getattr(request.state, "request_id", None)},
        )
        response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE
        return {
            "status": "degraded",
            "database_connected": False,
            "worker_status": "offline",
            "queue_depth": None,
        }

    worker_status: Literal["running", "offline"] = (
        "running" if live_workers > 0 else "offline"
    )
    health_status: Literal["ok", "degraded"] = (
        "ok" if worker_status == "running" else "degraded"
    )
    if health_status == "degraded":
        response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE
    return {
        "status": health_status,
        "database_connected": True,
        "worker_status": worker_status,
        "queue_depth": queue_depth,
    }
