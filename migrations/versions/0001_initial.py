"""Initial MetaFlow control plane and Bronze/Silver/Gold tables.

Revision ID: 0001_initial
Revises:
Create Date: 2026-12-26
"""

from __future__ import annotations

from alembic import op

from metaflow.infrastructure.database.models import Base

revision = "0001_initial"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    bind = op.get_bind()
    Base.metadata.create_all(bind=bind)


def downgrade() -> None:
    bind = op.get_bind()
    Base.metadata.drop_all(bind=bind)
