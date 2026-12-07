"""Tests for the dependency-aware health endpoint."""

from collections.abc import AsyncIterator, Iterator
from contextlib import contextmanager
from typing import cast
from unittest.mock import AsyncMock, Mock

import pytest
from fastapi.testclient import TestClient
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.routes import health
from app.db.session import get_session
from app.main import app


class HealthRepository:
    """Read-only health query substitute."""

    def __init__(self, _session: AsyncSession) -> None:
        pass

    async def count_live_workers(self, _timeout_seconds: float) -> int:
        return 1

    async def queue_depth(self) -> int:
        return 7


@contextmanager
def make_health_client(
    monkeypatch: pytest.MonkeyPatch,
    *,
    database_error: bool = False,
) -> Iterator[TestClient]:
    """Install isolated database dependencies for health route tests."""
    session = Mock()
    session.execute = AsyncMock(
        side_effect=SQLAlchemyError("database unavailable") if database_error else None
    )
    monkeypatch.setattr(health, "JobRepository", HealthRepository)

    async def override_session() -> AsyncIterator[AsyncSession]:
        yield cast(AsyncSession, session)

    app.dependency_overrides[get_session] = override_session
    try:
        with TestClient(app) as client:
            yield client
    finally:
        app.dependency_overrides.clear()


def test_health_reports_database_worker_and_queue_state(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with make_health_client(monkeypatch) as client:
        response = client.get("/health")
        assert response.status_code == 200
        assert response.json() == {
            "status": "ok",
            "database_connected": True,
            "worker_status": "running",
            "queue_depth": 7,
        }


def test_health_reports_database_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with make_health_client(monkeypatch, database_error=True) as client:
        response = client.get("/health")
        assert response.status_code == 503
        assert response.json() == {
            "status": "degraded",
            "database_connected": False,
            "worker_status": "offline",
            "queue_depth": None,
        }
