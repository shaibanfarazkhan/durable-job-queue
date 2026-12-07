"""Read-only aggregate job statistics route."""

from typing import Annotated

from fastapi import APIRouter, Depends
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.session import get_session
from app.schemas.errors import ErrorResponse
from app.schemas.jobs import JobStatsResponse
from app.services.job_query_service import JobQueryService

router = APIRouter(tags=["stats"])


@router.get(
    "/stats",
    response_model=JobStatsResponse,
    responses={503: {"model": ErrorResponse, "description": "Database unavailable"}},
)
async def get_stats(
    session: Annotated[AsyncSession, Depends(get_session)],
) -> JobStatsResponse:
    """Return aggregate counts for all persisted jobs."""
    return await JobQueryService(session).get_stats()
