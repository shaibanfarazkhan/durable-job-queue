"""HTTP exception handlers that keep public error responses consistent."""

import logging
from collections.abc import Mapping
from http import HTTPStatus
from uuid import uuid4

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from sqlalchemy.exc import SQLAlchemyError
from starlette.exceptions import HTTPException as StarletteHTTPException

from app.schemas.errors import ErrorDetail, ErrorResponse, ValidationIssue

logger = logging.getLogger(__name__)


def install_exception_handlers(app: FastAPI) -> None:
    """Register API validation, HTTP, database, and fallback error handlers."""

    @app.exception_handler(RequestValidationError)
    async def validation_error_handler(
        request: Request,
        error: RequestValidationError,
    ) -> JSONResponse:
        issues = [
            ValidationIssue(
                location=".".join(str(part) for part in item.get("loc", ())),
                message=str(item.get("msg", "Invalid value")),
                code=str(item.get("type", "value_error")),
            )
            for item in error.errors()
        ]
        return _error_response(
            request,
            status_code=422,
            code="invalid_request",
            message="Request validation failed",
            details=issues,
        )

    @app.exception_handler(StarletteHTTPException)
    async def http_error_handler(
        request: Request,
        error: StarletteHTTPException,
    ) -> JSONResponse:
        try:
            error_code = HTTPStatus(error.status_code).phrase.lower().replace(" ", "_")
        except ValueError:
            error_code = "http_error"
        message = error.detail if isinstance(error.detail, str) else "Request failed"
        return _error_response(
            request,
            status_code=error.status_code,
            code=error_code,
            message=message,
            headers=error.headers,
        )

    @app.exception_handler(SQLAlchemyError)
    async def database_error_handler(
        request: Request,
        error: SQLAlchemyError,
    ) -> JSONResponse:
        logger.exception(
            "database_operation_failed",
            exc_info=error,
            extra={"request_id": _request_id(request)},
        )
        return _error_response(
            request,
            status_code=503,
            code="database_unavailable",
            message="The database is temporarily unavailable",
        )

    @app.exception_handler(Exception)
    async def unhandled_error_handler(
        request: Request, error: Exception
    ) -> JSONResponse:
        logger.exception(
            "unhandled_request_error",
            exc_info=error,
            extra={"request_id": _request_id(request)},
        )
        return _error_response(
            request,
            status_code=500,
            code="internal_error",
            message="An unexpected error occurred",
        )


def _request_id(request: Request) -> str:
    """Return middleware correlation ID or create one for direct handler calls."""
    return str(getattr(request.state, "request_id", uuid4()))


def _error_response(
    request: Request,
    *,
    status_code: int,
    code: str,
    message: str,
    details: list[ValidationIssue] | None = None,
    headers: Mapping[str, str] | None = None,
) -> JSONResponse:
    """Build the standard error envelope without echoing submitted values."""
    body = ErrorResponse(
        error=ErrorDetail(code=code, message=message, details=details),
        request_id=_request_id(request),
    )
    return JSONResponse(
        status_code=status_code,
        content=body.model_dump(mode="json", exclude_none=True),
        headers=headers,
    )
