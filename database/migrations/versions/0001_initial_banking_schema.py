"""Initial 13-table banking OLTP and double-entry ledger schema.

Revision ID: 0001_initial_banking
Revises:
Create Date: 2026-12-13 00:15:00+00:00
"""

from __future__ import annotations

from alembic import op

from database.models import Base

revision = "0001_initial_banking"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    bind = op.get_bind()
    Base.metadata.create_all(bind=bind)


def downgrade() -> None:
    bind = op.get_bind()
    Base.metadata.drop_all(bind=bind)
