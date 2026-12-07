"""Service liveness endpoint."""

from typing import TypedDict

from fastapi import APIRouter

router = APIRouter()


class HealthResponse(TypedDict):
    """Health endpoint response."""

    status: str


@router.get("/health", response_model=HealthResponse)
async def health_check() -> HealthResponse:
    """Report that the API process is running."""
    return {"status": "ok"}
