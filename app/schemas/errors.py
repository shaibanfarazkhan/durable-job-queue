"""Consistent error response models for the public HTTP API."""

from pydantic import BaseModel, ConfigDict


class ValidationIssue(BaseModel):
    """Safe, concise description of one invalid request field."""

    location: str
    message: str
    code: str


class ErrorDetail(BaseModel):
    """Machine-readable error code with a human-readable explanation."""

    code: str
    message: str
    details: list[ValidationIssue] | None = None


class ErrorResponse(BaseModel):
    """Public error envelope correlated with the request identifier."""

    model_config = ConfigDict(extra="forbid")

    error: ErrorDetail
    request_id: str
