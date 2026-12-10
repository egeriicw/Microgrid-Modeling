"""runs: indexes for the per-caller run-limit counts (L2-4): (owner, status) and (owner, created_at)

Revision ID: 0005
Revises: 0004
Create Date: 2026-12-10
"""

from __future__ import annotations

from alembic import op

revision = "0005"
down_revision = "0004"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_index("ix_runs_owner_status", "runs", ["owner", "status"])
    op.create_index("ix_runs_owner_created_at", "runs", ["owner", "created_at"])


def downgrade() -> None:
    op.drop_index("ix_runs_owner_created_at", table_name="runs")
    op.drop_index("ix_runs_owner_status", table_name="runs")
