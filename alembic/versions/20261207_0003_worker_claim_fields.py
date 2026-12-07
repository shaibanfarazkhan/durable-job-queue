"""Add worker ownership and claim timestamps to jobs.

Revision ID: 20261207_0003
Revises: 20261207_0002
Create Date: 2026-12-07
"""

from collections.abc import Sequence

import sqlalchemy as sa

from alembic import op

revision: str = "20261207_0003"
down_revision: str | None = "20261207_0002"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Add worker claim metadata to existing jobs."""
    op.add_column("jobs", sa.Column("worker_id", sa.String(length=255)))
    op.add_column("jobs", sa.Column("claimed_at", sa.DateTime(timezone=True)))
    op.add_column("jobs", sa.Column("heartbeat_at", sa.DateTime(timezone=True)))


def downgrade() -> None:
    """Remove worker claim metadata from jobs."""
    op.drop_column("jobs", "heartbeat_at")
    op.drop_column("jobs", "claimed_at")
    op.drop_column("jobs", "worker_id")
