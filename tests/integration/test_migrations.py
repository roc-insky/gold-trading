"""Integration test for the initial Alembic migration."""

from __future__ import annotations

import asyncio
import os
import subprocess
import sys
from decimal import Decimal
from pathlib import Path

import asyncpg

ROOT = Path(__file__).resolve().parents[2]
TEST_URL = os.environ.get(
    "GRIDBOT_TEST_DATABASE_URL",
    "postgresql+asyncpg://localhost:5432/gridbot_test",
)

EXPECTED_TABLES = {
    "strategy_runs",
    "strategy_configs",
    "intents",
    "orders",
    "fills",
    "risk_limits",
    "risk_state",
    "reservations",
    "position_state",
    "commands",
    "engine_status",
    "balances",
    "exchange_credentials",
    "system_logs",
    "fee_snapshots",
    "paper_balances",
    "paper_orders",
    "paper_fills",
}


def _run_alembic(*args: str) -> None:
    env = {**os.environ, "GRIDBOT_DATABASE_URL": TEST_URL}
    subprocess.run(
        [sys.executable, "-m", "alembic", *args],
        cwd=ROOT,
        env=env,
        check=True,
        capture_output=True,
        text=True,
    )


async def _assert_schema() -> None:
    dsn = TEST_URL.replace("postgresql+asyncpg://", "postgresql://")
    conn = await asyncpg.connect(dsn)
    try:
        rows = await conn.fetch(
            "select table_name from information_schema.tables where table_schema = 'public'"
        )
        tables = {row["table_name"] for row in rows}
        assert EXPECTED_TABLES <= tables

        limits = await conn.fetchrow(
            "select per_order_cap, exposure_cap, buy_cumulative_cap, window_hours "
            "from risk_limits where id = 1"
        )
        assert limits is not None
        assert (
            limits["per_order_cap"],
            limits["exposure_cap"],
            limits["buy_cumulative_cap"],
            limits["window_hours"],
        ) == (Decimal("30"), Decimal("100"), Decimal("300"), 24)

        engine = await conn.fetchrow(
            "select mode, ws_public_state, ws_private_state, reconcile_state "
            "from engine_status where id = 1"
        )
        assert engine is not None
        assert (
            engine["mode"],
            engine["ws_public_state"],
            engine["ws_private_state"],
            engine["reconcile_state"],
        ) == ("paper", "disconnected", "disconnected", "unknown")

        cfg = await conn.fetchrow(
            "select strategy_type, symbol, params_json->>'profit_ticks' as profit_ticks "
            "from strategy_configs where id = 1"
        )
        assert cfg is not None
        assert (cfg["strategy_type"], cfg["symbol"], cfg["profit_ticks"]) == (
            "grid",
            "USDGO/USDT",
            "2",
        )
    finally:
        await conn.close()


def test_migrations_create_tables_and_defaults():
    _run_alembic("downgrade", "base")
    _run_alembic("upgrade", "head")
    _run_alembic("upgrade", "head")
    asyncio.run(_assert_schema())
