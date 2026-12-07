"""Job submission HTTP route."""

from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, status
from sqlalchemy.ext.asyncio import AsyncSession

from app.db.session import get_session
from app.schemas.jobs import CreateJobRequest, CreateJobResponse
from app.services.job_service import JobRunAtInPastError, JobService

router = APIRouter(prefix="/jobs", tags=["jobs"])


@router.post("", response_model=CreateJobResponse, status_code=status.HTTP_201_CREATED)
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
