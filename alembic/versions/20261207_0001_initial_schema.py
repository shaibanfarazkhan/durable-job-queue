"""Initial PostgreSQL schema baseline.

Revision ID: 20261207_0001
Revises:
Create Date: 2026-12-07

The application does not define ORM tables yet, so this initial revision
establishes the migration history without creating business tables.
"""

revision: str = "20261207_0001"
down_revision: str | None = None
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    """Establish the initial schema baseline."""


def downgrade() -> None:
    """Remove the initial schema baseline."""
