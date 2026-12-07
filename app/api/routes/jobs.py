"""Job submission HTTP route."""

from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, status
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.session import get_session
from app.schemas.errors import ErrorResponse
from app.schemas.jobs import (
    CreateJobRequest,
    CreateJobResponse,
    JobDetailResponse,
)
from app.services.job_query_service import JobQueryService
from app.services.job_service import JobRunAtInPastError, JobService

router = APIRouter(prefix="/jobs", tags=["jobs"])


@router.post(
    "",
    response_model=CreateJobResponse,
    status_code=status.HTTP_201_CREATED,
    responses={
        422: {"model": ErrorResponse, "description": "Invalid submission"},
        503: {"model": ErrorResponse, "description": "Database unavailable"},
    },
)
async def submit_job(
    request: CreateJobRequest,
    session: Annotated[AsyncSession, Depends(get_session)],
) -> CreateJobResponse:
    """Validate and persist a submitted job."""
    try:
        return await JobService(session).submit(request)
    except JobRunAtInPastError as error:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=str(error),
        ) from error


@router.get(
    "/{job_id}",
    response_model=JobDetailResponse,
    responses={
        404: {"model": ErrorResponse, "description": "Job not found"},
        503: {"model": ErrorResponse, "description": "Database unavailable"},
    },
)
async def get_job(
    job_id: UUID,
    session: Annotated[AsyncSession, Depends(get_session)],
) -> JobDetailResponse:
    """Return a job's current status details."""
    job = await JobQueryService(session).get_job(job_id)
    if job is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Job not found",
        )
    return job
