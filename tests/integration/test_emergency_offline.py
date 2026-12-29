"""Integration test: a pending emergency_stop command executes on engine startup."""

from __future__ import annotations

import asyncio
import time
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import pytest
from sqlalchemy import select

from gridbot.config import Settings
from gridbot.db.commands import enqueue_command
from gridbot.db.defaults import ensure_defaults
from gridbot.db.models import Command, Order, StrategyRun
from gridbot.domain.types import MarketEvent, Mode, OrderStatus, Ticker
from gridbot.engine.app import Engine
from gridbot.strategy.grid import GridParams
from tests.support.fake_adapter import FakeAdapter

D = Decimal
SYMBOL = "USDGO/USDT"


def _utcnow() -> datetime:
    return datetime.now(UTC)


def _settings() -> Settings:
    return Settings(
        _env_file=None,
        database_url="postgresql+asyncpg://localhost:5432/gridbot",
        master_key_file=Path("/nonexistent/gridbot-test-master.key"),
        heartbeat_s=0.1,
        market_poll_s=0.2,
        reconcile_period_s=60.0,
        strategy_eval_s=0.2,
        command_poll_s=0.05,
        unknown_order_grace_s=60,
    )


def _ticker() -> Ticker:
    return Ticker(
        symbol=SYMBOL,
        last=D("1.0008"),
        bid=D("1.0007"),
        ask=D("1.0009"),
        high_24h=D("0"),
        low_24h=D("0"),
        ts=_utcnow(),
    )


async def _wait_until(
    predicate: Callable[[], Awaitable[bool] | bool],
    *,
    timeout: float = 8.0,
    interval: float = 0.02,
) -> None:
    deadline = time.monotonic() + timeout
    while True:
        result = predicate()
        if asyncio.iscoroutine(result):
            result = await result
        if result:
            return
        if time.monotonic() >= deadline:
            raise AssertionError("condition not met before timeout")
        await asyncio.sleep(interval)


async def _orders(session_factory) -> list[Order]:
    async with session_factory() as session:
        return list((await session.execute(select(Order))).scalars())


@pytest.fixture
async def seeded(session_factory) -> None:
    async with session_factory() as session:
        await ensure_defaults(session)
        await session.commit()


async def test_offline_emergency_stop_executes_on_startup(session_factory, seeded) -> None:
    adapter = FakeAdapter()
    engine1 = Engine(_settings(), adapter=adapter, session_factory=session_factory)
    await engine1.start()
    try:
        adapter.push_market(MarketEvent(kind="ticker", symbol=SYMBOL, ticker=_ticker()))
        await _wait_until(lambda: engine1.latest_price() == D("1.0008"))
        assert engine1.runtime is not None
        run_id = await engine1.runtime.start(GridParams.default(), Mode.PAPER, SYMBOL)
        assert len(await _orders(session_factory)) == 4
    finally:
        await engine1.shutdown()

    async with session_factory() as session:
        command_id = await enqueue_command(session, "emergency_stop", {})
        await session.commit()

    engine2 = Engine(_settings(), adapter=adapter, session_factory=session_factory)
    await engine2.start()
    try:

        async def command_done() -> bool:
            async with session_factory() as session:
                row = await session.get(Command, command_id)
            return row is not None and row.status == "done"

        await _wait_until(command_done)

        async with session_factory() as session:
            command = await session.get(Command, command_id)
            run = await session.get(StrategyRun, run_id)
        assert command is not None
        assert command.status == "done"
        assert command.error is None
        assert command.result_json == {"canceled": 4}
        assert run is not None
        assert run.status == "stopped"
        assert run.status_reason == "emergency_stop"

        rows = await _orders(session_factory)
        assert len(rows) == 4
        assert all(row.status == OrderStatus.CANCELED.value for row in rows)
        assert await adapter.open_orders(SYMBOL) == []
    finally:
        await engine2.shutdown()
