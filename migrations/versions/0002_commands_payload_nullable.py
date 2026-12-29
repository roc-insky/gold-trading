"""allow clearing command payloads

Revision ID: 0002
Revises: 0001
Create Date: 2026-12-29 10:28:00.000000
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0002"
down_revision: str | None = "0001"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.alter_column(
        "commands",
        "payload_json",
        existing_type=postgresql.JSONB(astext_type=sa.Text()),
        nullable=True,
    )


def downgrade() -> None:
    op.alter_column(
        "commands",
        "payload_json",
        existing_type=postgresql.JSONB(astext_type=sa.Text()),
        nullable=False,
    )
