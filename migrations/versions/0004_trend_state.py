"""trend state: guard active trend runs/orders, clear legacy trend params, add candles_state

Revision ID: 0004
Revises: 0003
Create Date: 2026-12-30 12:00:00.000000
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0004"
down_revision: str | None = "0003"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_TREND = "trend_following"
_ACTIVE_ORDER_STATUSES = ("submitting", "open", "partially_filled", "unknown")


def upgrade() -> None:
    bind = op.get_bind()
    active_runs = bind.execute(
        sa.text(
            """
            SELECT id, symbol, status FROM strategy_runs
             WHERE strategy_type = :trend AND status <> 'stopped'
            """
        ),
        {"trend": _TREND},
    ).fetchall()
    if active_runs:
        raise RuntimeError(f"存在 {len(active_runs)} 个未停止的趋势运行，请先停止后再执行迁移")
    active_orders = bind.execute(
        sa.text(
            """
            SELECT o.client_oid, o.symbol, o.status
              FROM orders o JOIN strategy_runs r ON r.id = o.run_id
             WHERE r.strategy_type = :trend
               AND o.status IN ('submitting', 'open', 'partially_filled', 'unknown')
            """
        ),
        {"trend": _TREND},
    ).fetchall()
    if active_orders:
        raise RuntimeError(f"存在 {len(active_orders)} 笔趋势活动挂单，请先停止运行或等待撤销完成")

    # Legacy trend parameters are incompatible with the daily Donchian rules;
    # clearing them shows the pair as "not configured" until a human saves.
    op.execute(
        sa.text(
            """
            UPDATE strategy_configs
               SET params_json = NULL
             WHERE strategy_type = :trend AND params_json IS NOT NULL
            """
        ).bindparams(trend=_TREND)
    )
    op.add_column(
        "pair_status",
        sa.Column("candles_state", sa.String(24), nullable=False, server_default="unknown"),
    )


def downgrade() -> None:
    op.drop_column("pair_status", "candles_state")
