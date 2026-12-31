"""Integration test for the initial Alembic migration."""

from __future__ import annotations

import asyncio
import os
import subprocess
import sys
import time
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
    "pair_status",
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
            "from risk_limits where symbol = 'USDGO/USDT'"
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
            "from strategy_configs where symbol = 'USDGO/USDT'"
        )
        assert cfg is not None
        assert (cfg["strategy_type"], cfg["symbol"], cfg["profit_ticks"]) == (
            "grid",
            "USDGO/USDT",
            "2",
        )

        pair = await conn.fetchrow(
            "select mode, ws_public_state, reconcile_state from pair_status "
            "where symbol = 'USDGO/USDT'"
        )
        assert pair is not None
        assert (pair["mode"], pair["ws_public_state"], pair["reconcile_state"]) == (
            "paper",
            "disconnected",
            "unknown",
        )
    finally:
        await conn.close()


def test_migrations_create_tables_and_defaults():
    _run_alembic("downgrade", "base")
    _run_alembic("upgrade", "head")
    _run_alembic("upgrade", "head")
    asyncio.run(_assert_schema())


LEGACY_TS = "2026-01-02T03:04:05+00:00"
LEGACY_PARAMS = {
    "buy_levels": [
        {"price": "1.0007", "quote_amount": "25"},
        {"price": "1.0006", "quote_amount": "25"},
    ],
    "profit_ticks": 5,
    "guard_low": "0.9990",
    "guard_high": "1.0020",
    "rearm": False,
}


async def _seed_legacy_single_pair() -> None:
    """Write non-default legacy rows while the schema is still at revision 0002."""
    import json
    from datetime import datetime

    dsn = TEST_URL.replace("postgresql+asyncpg://", "postgresql://")
    conn = await asyncpg.connect(dsn)
    try:
        await conn.execute(
            "UPDATE strategy_configs SET params_json = $1::jsonb, updated_at = $2 "
            "WHERE id = 1 AND symbol = 'USDGO/USDT'",
            json.dumps(LEGACY_PARAMS),
            datetime.fromisoformat(LEGACY_TS),
        )
        await conn.execute(
            "UPDATE risk_limits SET per_order_cap = 45, exposure_cap = 150, "
            "buy_cumulative_cap = 400, window_hours = 8, updated_at = $1 WHERE id = 1",
            datetime.fromisoformat(LEGACY_TS),
        )
        await conn.execute(
            "UPDATE engine_status SET mode = 'paper', ws_public_state = 'connected', "
            "reconcile_state = 'ok', reconcile_detail = 'legacy detail', "
            "active_run_id = 'legacy-run-1', last_price = 1.0008, last_bid = 1.0007, "
            "last_ask = 1.0009, last_price_at = $1 WHERE id = 1",
            datetime.fromisoformat(LEGACY_TS),
        )
    finally:
        await conn.close()


async def _assert_legacy_rows_preserved() -> None:
    from datetime import UTC, datetime

    dsn = TEST_URL.replace("postgresql+asyncpg://", "postgresql://")
    ts = datetime.fromisoformat(LEGACY_TS).astimezone(UTC)
    conn = await asyncpg.connect(dsn)
    try:
        configs = await conn.fetch(
            "select symbol, strategy_type, params_json->>'profit_ticks' as profit_ticks, "
            "params_json->'buy_levels'->1->>'quote_amount' as second_quote, "
            "created_at, updated_at from strategy_configs"
        )
        assert len(configs) == 1
        cfg = configs[0]
        assert (cfg["symbol"], cfg["strategy_type"], cfg["profit_ticks"], cfg["second_quote"]) == (
            "USDGO/USDT",
            "grid",
            "5",
            "25",
        )
        assert cfg["created_at"] == ts
        assert cfg["updated_at"] == ts

        limits = await conn.fetch(
            "select symbol, per_order_cap, exposure_cap, buy_cumulative_cap, window_hours, "
            "updated_at from risk_limits"
        )
        assert len(limits) == 1
        lim = limits[0]
        assert lim["symbol"] == "USDGO/USDT"
        assert (
            lim["per_order_cap"],
            lim["exposure_cap"],
            lim["buy_cumulative_cap"],
            lim["window_hours"],
        ) == (Decimal("45"), Decimal("150"), Decimal("400"), 8)
        assert lim["updated_at"] == ts

        status = await conn.fetch(
            "select symbol, mode, ws_public_state, reconcile_state, reconcile_detail, "
            "active_run_id, last_price, last_bid, last_ask, last_price_at from pair_status"
        )
        assert len(status) == 1
        pair = status[0]
        assert pair["symbol"] == "USDGO/USDT"
        assert pair["mode"] == "paper"
        assert pair["ws_public_state"] == "connected"
        assert pair["reconcile_state"] == "ok"
        assert pair["reconcile_detail"] == "legacy detail"
        assert pair["active_run_id"] == "legacy-run-1"
        assert (pair["last_price"], pair["last_bid"], pair["last_ask"]) == (
            Decimal("1.0008"),
            Decimal("1.0007"),
            Decimal("1.0009"),
        )
        assert pair["last_price_at"] == ts

        # The new schema accepts additional pairs keyed by symbol.
        await conn.execute(
            "INSERT INTO strategy_configs (symbol, strategy_type, params_json) "
            "VALUES ('BTC/USDT', 'grid', NULL)"
        )
        await conn.execute(
            "INSERT INTO risk_limits (symbol, per_order_cap, exposure_cap, "
            "buy_cumulative_cap, window_hours) VALUES ('BTC/USDT', 30, 100, 300, 24)"
        )
        await conn.execute(
            "INSERT INTO pair_status (symbol, mode, ws_public_state, reconcile_state) "
            "VALUES ('BTC/USDT', 'paper', 'disconnected', 'unknown')"
        )
        added = await conn.fetchrow(
            "select count(*) as n from strategy_configs where symbol = 'BTC/USDT' "
            "and params_json is null"
        )
        assert added is not None and added["n"] == 1
        await conn.execute("DELETE FROM pair_status WHERE symbol = 'BTC/USDT'")
        await conn.execute("DELETE FROM risk_limits WHERE symbol = 'BTC/USDT'")
        await conn.execute("DELETE FROM strategy_configs WHERE symbol = 'BTC/USDT'")
    finally:
        await conn.close()


def test_migration_0003_preserves_single_pair_data():
    _run_alembic("upgrade", "head")
    _run_alembic("downgrade", "0002")
    asyncio.run(_seed_legacy_single_pair())
    _run_alembic("upgrade", "head")
    asyncio.run(_assert_legacy_rows_preserved())


LEGACY_RUN_ID = "legacy-run-1"
LEGACY_BUY_ID = "legacy-buy-1"
LEGACY_QTY = "24.9825"
LEGACY_FILL_QUOTE = "24.99998775"


async def _seed_legacy_runtime_rows() -> None:
    """Seed a running legacy run with a filled grid buy, fill and position at 0002."""
    import json
    from datetime import datetime

    dsn = TEST_URL.replace("postgresql+asyncpg://", "postgresql://")
    ts = datetime.fromisoformat(LEGACY_TS)
    conn = await asyncpg.connect(dsn)
    try:
        await conn.execute(
            "INSERT INTO strategy_runs (id, strategy_type, symbol, mode, params_json, status, "
            "created_at, started_at, updated_at) "
            "VALUES ($1, 'grid', 'USDGO/USDT', 'paper', $2::jsonb, 'running', $3, $3, $3)",
            LEGACY_RUN_ID,
            json.dumps(LEGACY_PARAMS),
            ts,
        )
        await conn.execute(
            "INSERT INTO orders (id, run_id, mode, client_oid, exchange_order_id, symbol, side, "
            "order_type, price, quantity, quote_amount, filled_qty, avg_fill_price, status, "
            "purpose, grid_level_price, is_plan, created_at, updated_at) "
            "VALUES ($1, $2, 'paper', $3, 'ex-legacy-buy-1', 'USDGO/USDT', 'buy', 'limit', "
            "1.0007, $4, $5, $4, 1.0007, 'filled', 'grid_buy:1.0007', 1.0007, false, $6, $6)",
            LEGACY_BUY_ID,
            LEGACY_RUN_ID,
            "legacybuy00000000000000000000000000",
            Decimal(LEGACY_QTY),
            Decimal(LEGACY_FILL_QUOTE),
            ts,
        )
        await conn.execute(
            "INSERT INTO fills (id, order_id, mode, side, exchange_trade_id, price, quantity, "
            "quote_amount, filled_at) "
            "VALUES ('legacy-fill-1', $1, 'paper', 'buy', 'legacy-trade-1', 1.0007, $2, $3, $4)",
            LEGACY_BUY_ID,
            Decimal(LEGACY_QTY),
            Decimal(LEGACY_FILL_QUOTE),
            ts,
        )
        await conn.execute(
            "INSERT INTO position_state (mode, symbol, robot_qty, robot_cost) "
            "VALUES ('paper', 'USDGO/USDT', $1, $2)",
            Decimal(LEGACY_QTY),
            Decimal(LEGACY_FILL_QUOTE),
        )
    finally:
        await conn.close()


async def _assert_engine_resumes_legacy_run(tmp_path: Path) -> None:
    from gridbot.config import Settings
    from gridbot.db.session import create_engine, create_session_factory
    from gridbot.engine.app import Engine
    from tests.support.fake_adapter import FakeAdapter

    dsn = TEST_URL.replace("postgresql+asyncpg://", "postgresql://")
    adapter = FakeAdapter()
    adapter.set_balance("USDGO", LEGACY_QTY)
    db_engine = create_engine(TEST_URL)
    session_factory = create_session_factory(db_engine)
    settings = Settings(
        _env_file=None,
        database_url=TEST_URL,
        master_key_file=tmp_path / "master.key",
        heartbeat_s=0.1,
        market_poll_s=0.1,
        reconcile_period_s=60.0,
        strategy_eval_s=0.2,
        unknown_order_grace_s=60,
        command_poll_s=0.05,
    )
    engine = Engine(settings, adapter=adapter, session_factory=session_factory)
    try:
        await engine.start()
        deadline = time.monotonic() + 8.0
        sell = None
        while time.monotonic() < deadline:
            conn = await asyncpg.connect(dsn)
            try:
                sell = await conn.fetchrow(
                    "select side, purpose, price, quantity, status from orders "
                    "where run_id = $1 and side = 'sell'",
                    LEGACY_RUN_ID,
                )
            finally:
                await conn.close()
            if sell is not None:
                break
            await asyncio.sleep(0.05)
        assert sell is not None, "legacy run did not resume and place its grid sell order"
        # profit_ticks=5 from the migrated legacy params: 1.0007 + 5 * 0.0001 = 1.0012.
        assert sell["purpose"] == "grid_sell:1.0007"
        assert sell["price"] == Decimal("1.0012")
        assert sell["quantity"] == Decimal(LEGACY_QTY)
        assert sell["status"] in ("submitting", "open")

        conn = await asyncpg.connect(dsn)
        try:
            run = await conn.fetchrow(
                "select status from strategy_runs where id = $1", LEGACY_RUN_ID
            )
            assert run is not None and run["status"] == "running"
            legacy_buy = await conn.fetchrow(
                "select status, filled_qty from orders where id = $1", LEGACY_BUY_ID
            )
            assert legacy_buy is not None
            assert legacy_buy["status"] == "filled"
            assert legacy_buy["filled_qty"] == Decimal(LEGACY_QTY)
            fills = await conn.fetch(
                "select count(*) as n from fills where order_id = $1", LEGACY_BUY_ID
            )
            assert fills[0]["n"] == 1
            position = await conn.fetchrow(
                "select robot_qty from position_state "
                "where mode = 'paper' and symbol = 'USDGO/USDT'"
            )
            assert position is not None
            assert position["robot_qty"] == Decimal(LEGACY_QTY)
        finally:
            await conn.close()
    finally:
        await engine.shutdown()
        await db_engine.dispose()


def test_migration_0003_resumes_legacy_run_after_upgrade(tmp_path: Path):
    """A running run + filled buy + fill + position seeded at 0002 keep running after upgrade."""
    _run_alembic("downgrade", "base")
    _run_alembic("upgrade", "head")
    _run_alembic("downgrade", "0002")
    asyncio.run(_seed_legacy_single_pair())
    asyncio.run(_seed_legacy_runtime_rows())
    _run_alembic("upgrade", "head")
    try:
        asyncio.run(_assert_engine_resumes_legacy_run(tmp_path))
    finally:
        _run_alembic("downgrade", "base")
        _run_alembic("upgrade", "head")


def _run_alembic_expect_fail(*args: str) -> str:
    env = {**os.environ, "GRIDBOT_DATABASE_URL": TEST_URL}
    result = subprocess.run(
        [sys.executable, "-m", "alembic", *args],
        cwd=ROOT,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode != 0, f"alembic {' '.join(args)} unexpectedly succeeded"
    return result.stderr + result.stdout


TREND_LEGACY_PARAMS = {
    "granularity": "4h",
    "fast": 10,
    "slow": 30,
    "entry_window": 20,
    "exit_window": 10,
    "quote_amount": "25",
}


async def _connect() -> asyncpg.Connection:
    dsn = TEST_URL.replace("postgresql+asyncpg://", "postgresql://")
    return await asyncpg.connect(dsn)


async def _seed_0004_rows() -> None:
    """Seed legacy trend config, pair row and runs while at revision 0003."""
    import json
    from datetime import datetime

    ts = datetime.fromisoformat(LEGACY_TS)
    conn = await _connect()
    try:
        await conn.execute(
            "UPDATE strategy_configs SET params_json = $1::jsonb, updated_at = $2 "
            "WHERE symbol = 'USDGO/USDT'",
            json.dumps(LEGACY_PARAMS),
            ts,
        )
        await conn.execute(
            "INSERT INTO strategy_configs (symbol, strategy_type, params_json) "
            "VALUES ('ETH/USDT', 'trend_following', $1::jsonb)",
            json.dumps(TREND_LEGACY_PARAMS),
        )
        await conn.execute(
            "INSERT INTO pair_status (symbol, mode, ws_public_state, reconcile_state) "
            "VALUES ('ETH/USDT', 'paper', 'disconnected', 'unknown')"
        )
        await conn.execute(
            "INSERT INTO strategy_runs (id, strategy_type, symbol, mode, params_json, status, "
            "created_at, started_at, updated_at) "
            "VALUES ('grid-run-1', 'grid', 'USDGO/USDT', 'paper', $1::jsonb, 'running', $2, $2, $2)",
            json.dumps(LEGACY_PARAMS),
            ts,
        )
        await conn.execute(
            "INSERT INTO strategy_runs (id, strategy_type, symbol, mode, params_json, status, "
            "created_at, started_at, updated_at) "
            "VALUES ('trend-stopped-1', 'trend_following', 'ETH/USDT', 'paper', $1::jsonb, "
            "'stopped', $2, $2, $2)",
            json.dumps(TREND_LEGACY_PARAMS),
            ts,
        )
    finally:
        await conn.close()


async def _assert_0004_upgraded() -> None:
    import json

    conn = await _connect()
    try:
        configs = {
            row["symbol"]: row
            for row in await conn.fetch(
                "select symbol, strategy_type, params_json from strategy_configs"
            )
        }
        # Legacy trend params are cleared; the grid config is untouched.
        assert configs["ETH/USDT"]["strategy_type"] == "trend_following"
        assert configs["ETH/USDT"]["params_json"] is None
        grid_params = configs["USDGO/USDT"]["params_json"]
        if isinstance(grid_params, str):
            grid_params = json.loads(grid_params)
        assert grid_params == LEGACY_PARAMS

        states = {
            row["symbol"]: row["candles_state"]
            for row in await conn.fetch("select symbol, candles_state from pair_status")
        }
        assert states == {"USDGO/USDT": "unknown", "ETH/USDT": "unknown"}

        runs = {
            row["id"]: row["status"]
            for row in await conn.fetch("select id, status from strategy_runs")
        }
        assert runs == {"grid-run-1": "running", "trend-stopped-1": "stopped"}
    finally:
        await conn.close()


async def _assert_0004_downgraded() -> None:
    import json

    conn = await _connect()
    try:
        columns = await conn.fetch(
            "select column_name from information_schema.columns "
            "where table_schema = 'public' and table_name = 'pair_status' "
            "and column_name = 'candles_state'"
        )
        assert columns == []
        trend = await conn.fetchrow(
            "select params_json from strategy_configs where symbol = 'ETH/USDT'"
        )
        assert trend is not None and trend["params_json"] is None
        grid = await conn.fetchrow(
            "select params_json from strategy_configs where symbol = 'USDGO/USDT'"
        )
        assert grid is not None
        grid_params = grid["params_json"]
        if isinstance(grid_params, str):
            grid_params = json.loads(grid_params)
        assert grid_params == LEGACY_PARAMS
        assert (
            await conn.fetchval("select count(*) from pair_status where symbol = 'ETH/USDT'") == 1
        )
    finally:
        await conn.close()


def test_migration_0004_clears_legacy_trend_params_and_adds_candles_state():
    _run_alembic("downgrade", "base")
    _run_alembic("upgrade", "0003")
    asyncio.run(_seed_0004_rows())
    _run_alembic("upgrade", "head")
    asyncio.run(_assert_0004_upgraded())
    _run_alembic("downgrade", "0003")
    asyncio.run(_assert_0004_downgraded())
    _run_alembic("upgrade", "head")


async def _assert_0004_untouched_by_failed_upgrade() -> None:
    import json

    conn = await _connect()
    try:
        trend = await conn.fetchrow(
            "select params_json from strategy_configs where symbol = 'ETH/USDT'"
        )
        assert trend is not None
        params = trend["params_json"]
        if isinstance(params, str):
            params = json.loads(params)
        assert params == TREND_LEGACY_PARAMS
        column = await conn.fetchval(
            "select count(*) from information_schema.columns "
            "where table_schema = 'public' and table_name = 'pair_status' "
            "and column_name = 'candles_state'"
        )
        assert column == 0
    finally:
        await conn.close()


def test_migration_0004_blocks_active_trend_run():
    _run_alembic("downgrade", "base")
    _run_alembic("upgrade", "0003")
    asyncio.run(_seed_0004_rows())

    async def make_active() -> None:
        conn = await _connect()
        try:
            await conn.execute(
                "UPDATE strategy_runs SET status = 'running' WHERE id = 'trend-stopped-1'"
            )
        finally:
            await conn.close()

    async def make_stopped() -> None:
        conn = await _connect()
        try:
            await conn.execute(
                "UPDATE strategy_runs SET status = 'stopped' WHERE id = 'trend-stopped-1'"
            )
        finally:
            await conn.close()

    asyncio.run(make_active())
    output = _run_alembic_expect_fail("upgrade", "head")
    assert "未停止的趋势运行" in output
    asyncio.run(_assert_0004_untouched_by_failed_upgrade())

    asyncio.run(make_stopped())
    _run_alembic("upgrade", "head")
    asyncio.run(_assert_0004_upgraded())


def test_migration_0004_blocks_active_trend_order():
    _run_alembic("downgrade", "base")
    _run_alembic("upgrade", "0003")
    asyncio.run(_seed_0004_rows())

    async def seed_order(status: str) -> None:
        from datetime import datetime

        ts = datetime.fromisoformat(LEGACY_TS)
        conn = await _connect()
        try:
            await conn.execute(
                "INSERT INTO orders (id, run_id, mode, client_oid, symbol, side, order_type, "
                "price, quantity, quote_amount, filled_qty, status, purpose, created_at, "
                "updated_at) "
                "VALUES ('trend-order-1', 'trend-stopped-1', 'paper', "
                "'trendorder0000000000000000000000000', 'ETH/USDT', 'buy', 'market', "
                "2000, 0.01, 20, 0, $1, 'trend_buy', $2, $2)",
                status,
                ts,
            )
        finally:
            await conn.close()

    async def set_order_status(status: str) -> None:
        conn = await _connect()
        try:
            await conn.execute("UPDATE orders SET status = $1 WHERE id = 'trend-order-1'", status)
        finally:
            await conn.close()

    asyncio.run(seed_order("open"))
    output = _run_alembic_expect_fail("upgrade", "head")
    assert "趋势活动挂单" in output
    asyncio.run(_assert_0004_untouched_by_failed_upgrade())

    asyncio.run(set_order_status("filled"))
    _run_alembic("upgrade", "head")
    asyncio.run(_assert_0004_upgraded())
