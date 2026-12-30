"""multi-symbol: strategy_configs/risk_limits keyed by symbol, add pair_status

Revision ID: 0003
Revises: 0002
Create Date: 2026-12-30 00:00:00.000000
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0003"
down_revision: str | None = "0002"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_LEGACY_SYMBOL = "USDGO/USDT"


def upgrade() -> None:
    # 1. strategy_configs: symbol becomes the primary key; params_json becomes
    #    nullable (NULL = "not configured yet"); created_at is backfilled from
    #    the old updated_at so the legacy row keeps a stable ordering key.
    op.execute(
        """
        CREATE TABLE strategy_configs_new (
            symbol VARCHAR(32) NOT NULL,
            strategy_type VARCHAR(32) NOT NULL,
            params_json JSONB NULL,
            created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            PRIMARY KEY (symbol)
        )
        """
    )
    op.execute(
        """
        INSERT INTO strategy_configs_new
            (symbol, strategy_type, params_json, created_at, updated_at)
        SELECT symbol, strategy_type, params_json, updated_at, updated_at
        FROM strategy_configs
        """
    )
    op.execute("DROP TABLE strategy_configs")
    op.execute("ALTER TABLE strategy_configs_new RENAME TO strategy_configs")

    # 2. risk_limits: symbol becomes the primary key; the legacy id=1 row is
    #    copied as USDGO/USDT with its original values (never reset).
    op.execute(
        """
        CREATE TABLE risk_limits_new (
            symbol VARCHAR(32) NOT NULL,
            per_order_cap NUMERIC(28, 10) NOT NULL,
            exposure_cap NUMERIC(28, 10) NOT NULL,
            buy_cumulative_cap NUMERIC(28, 10) NOT NULL,
            window_hours INTEGER NOT NULL,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            PRIMARY KEY (symbol)
        )
        """
    )
    op.execute(
        f"""
        INSERT INTO risk_limits_new
            (symbol, per_order_cap, exposure_cap, buy_cumulative_cap, window_hours, updated_at)
        SELECT '{_LEGACY_SYMBOL}', per_order_cap, exposure_cap, buy_cumulative_cap,
               window_hours, updated_at
        FROM risk_limits
        WHERE id = 1
        """
    )
    op.execute("DROP TABLE risk_limits")
    op.execute("ALTER TABLE risk_limits_new RENAME TO risk_limits")

    # 3. pair_status: per-pair runtime status, seeded from the legacy
    #    single-pair EngineStatus row.
    op.create_table(
        "pair_status",
        sa.Column("symbol", sa.String(length=32), nullable=False),
        sa.Column("mode", sa.String(length=16), nullable=False),
        sa.Column("ws_public_state", sa.String(length=24), nullable=False),
        sa.Column("reconcile_state", sa.String(length=24), nullable=False),
        sa.Column("reconcile_detail", sa.Text(), nullable=True),
        sa.Column("active_run_id", sa.String(length=36), nullable=True),
        sa.Column("last_price", sa.Numeric(precision=28, scale=10), nullable=True),
        sa.Column("last_bid", sa.Numeric(precision=28, scale=10), nullable=True),
        sa.Column("last_ask", sa.Numeric(precision=28, scale=10), nullable=True),
        sa.Column("last_price_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("symbol"),
    )
    op.execute(
        f"""
        INSERT INTO pair_status
            (symbol, mode, ws_public_state, reconcile_state, reconcile_detail,
             active_run_id, last_price, last_bid, last_ask, last_price_at, updated_at)
        SELECT '{_LEGACY_SYMBOL}', mode, ws_public_state, reconcile_state, reconcile_detail,
               active_run_id, last_price, last_bid, last_ask, last_price_at, now()
        FROM engine_status
        WHERE id = 1
        """
    )


def downgrade() -> None:
    bound = op.get_bind()
    legacy = bound.execute(
        sa.text("SELECT count(*) FROM strategy_configs WHERE symbol = :symbol"),
        {"symbol": _LEGACY_SYMBOL},
    ).scalar_one()
    if not legacy:
        raise RuntimeError(
            "cannot downgrade multi-symbol migration without a USDGO/USDT strategy config"
        )

    # Write the legacy pair's runtime status back to the single-row EngineStatus
    # before dropping pair_status.
    op.execute(
        f"""
        UPDATE engine_status
        SET ws_public_state = ps.ws_public_state,
            reconcile_state = ps.reconcile_state,
            reconcile_detail = ps.reconcile_detail,
            active_run_id = ps.active_run_id,
            last_price = ps.last_price,
            last_bid = ps.last_bid,
            last_ask = ps.last_ask,
            last_price_at = ps.last_price_at
        FROM pair_status ps
        WHERE ps.symbol = '{_LEGACY_SYMBOL}' AND engine_status.id = 1
        """
    )
    op.execute("DROP TABLE pair_status")

    # Restore the legacy strategy_configs shape (only USDGO/USDT survives).
    op.execute(
        """
        CREATE TABLE strategy_configs_old (
            id INTEGER NOT NULL,
            strategy_type VARCHAR(32) NOT NULL,
            symbol VARCHAR(32) NOT NULL,
            params_json JSONB NOT NULL,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            PRIMARY KEY (id)
        )
        """
    )
    op.execute(
        f"""
        INSERT INTO strategy_configs_old
            (id, strategy_type, symbol, params_json, updated_at)
        SELECT 1, strategy_type, symbol, COALESCE(params_json, '{{}}'::jsonb), updated_at
        FROM strategy_configs
        WHERE symbol = '{_LEGACY_SYMBOL}'
        """
    )
    op.execute("DROP TABLE strategy_configs")
    op.execute("ALTER TABLE strategy_configs_old RENAME TO strategy_configs")

    # Restore the legacy risk_limits shape (only USDGO/USDT survives).
    op.execute(
        """
        CREATE TABLE risk_limits_old (
            id INTEGER NOT NULL,
            per_order_cap NUMERIC(28, 10) NOT NULL,
            exposure_cap NUMERIC(28, 10) NOT NULL,
            buy_cumulative_cap NUMERIC(28, 10) NOT NULL,
            window_hours INTEGER NOT NULL,
            updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
            PRIMARY KEY (id)
        )
        """
    )
    op.execute(
        f"""
        INSERT INTO risk_limits_old
            (id, per_order_cap, exposure_cap, buy_cumulative_cap, window_hours, updated_at)
        SELECT 1, per_order_cap, exposure_cap, buy_cumulative_cap, window_hours, updated_at
        FROM risk_limits
        WHERE symbol = '{_LEGACY_SYMBOL}'
        """
    )
    op.execute("DROP TABLE risk_limits")
    op.execute("ALTER TABLE risk_limits_old RENAME TO risk_limits")
