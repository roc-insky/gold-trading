"""Integration tests for multi-pair runtime isolation and per-pair risk limits."""

from __future__ import annotations

import asyncio
import dataclasses
import time
from collections.abc import Awaitable, Callable
from contextlib import suppress
from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import select

from gridbot.config import Settings
from gridbot.db.commands import enqueue_command
from gridbot.db.defaults import ensure_defaults
from gridbot.db.models import (
    Balance,
    Command,
    EngineStatus,
    IntentRow,
    Order,
    PairStatus,
    PositionState,
    Reservation,
    RiskLimitsRow,
    StrategyConfig,
    StrategyRun,
    SystemLog,
)
from gridbot.domain.types import (
    Candle,
    MarketEvent,
    OrderStatus,
    RunStatus,
    Side,
    SymbolRules,
    Ticker,
)
from gridbot.engine.app import Engine
from gridbot.risk import RiskLimits, RiskManager
from tests.support.fake_adapter import FakeAdapter

D = Decimal
SYMBOL = "USDGO/USDT"
BTC = "BTC/USDT"
ETHBTC = "ETH/BTC"

RULES_USDGO = SymbolRules(
    symbol=SYMBOL,
    base_asset="USDGO",
    quote_asset="USDT",
    price_tick=D("0.0001"),
    price_precision=4,
    quantity_precision=4,
    min_trade_usdt=D("1"),
    min_trade_amount=D("0"),
    max_limit_amount=D("20000000"),
    max_market_amount=D("1000000"),
)

RULES_BTC = SymbolRules(
    symbol=BTC,
    base_asset="BTC",
    quote_asset="USDT",
    price_tick=D("0.1"),
    price_precision=1,
    quantity_precision=5,
    min_trade_usdt=D("10"),
    min_trade_amount=D("0"),
    max_limit_amount=D("100"),
    max_market_amount=D("10"),
)

DEFAULT_GRID_PARAMS = {
    "buy_levels": [
        {"price": "1.0007", "quote_amount": "25"},
        {"price": "1.0006", "quote_amount": "25"},
        {"price": "1.0005", "quote_amount": "25"},
        {"price": "1.0004", "quote_amount": "25"},
    ],
    "profit_ticks": 2,
    "guard_low": "0.9990",
    "guard_high": "1.0020",
    "rearm": True,
}

BTC_PARAMS = {
    "buy_levels": [
        {"price": "59900", "quote_amount": "50"},
        {"price": "59800", "quote_amount": "50"},
        {"price": "59700", "quote_amount": "50"},
        {"price": "59600", "quote_amount": "50"},
    ],
    "profit_ticks": 2,
    "guard_low": "50000",
    "guard_high": "70000",
    "rearm": True,
}

RULES_ETHBTC = SymbolRules(
    symbol=ETHBTC,
    base_asset="ETH",
    quote_asset="BTC",
    price_tick=D("0.00001"),
    price_precision=5,
    quantity_precision=2,
    min_trade_usdt=D("1"),
    min_trade_amount=D("0"),
    max_limit_amount=D("1"),
    max_market_amount=D("1"),
)

ETHBTC_PARAMS = {
    "buy_levels": [{"price": "0.03208", "quote_amount": "0.00033"}],
    "profit_ticks": 2,
    "guard_low": "0.02000",
    "guard_high": "0.05000",
    "rearm": True,
}

ETHUSDT = "ETH/USDT"
RULES_ETHUSDT = SymbolRules(
    symbol=ETHUSDT,
    base_asset="ETH",
    quote_asset="USDT",
    price_tick=D("0.01"),
    price_precision=2,
    quantity_precision=4,
    min_trade_usdt=D("10"),
    min_trade_amount=D("0"),
    max_limit_amount=D("100"),
    max_market_amount=D("10"),
)
TREND_PARAMS = {
    "granularity": "1day",
    "entry_window": 3,
    "exit_window": 2,
    "quote_amount": "25",
}


def _daily_candles(closes: list[str], *, last_open: datetime) -> tuple[Candle, ...]:
    start = last_open - timedelta(days=len(closes) - 1)
    return tuple(
        Candle(
            symbol=ETHUSDT,
            ts=start + timedelta(days=index),
            open=D(close),
            high=D(close),
            low=D(close),
            close=D(close),
            volume=D("1"),
        )
        for index, close in enumerate(closes)
    )


def _candles_from_closes(closes: list[str]) -> tuple[Candle, ...]:
    """Closed UTC+8 daily candles ending with the most recent completed day."""
    local = _utcnow().astimezone(timezone(timedelta(hours=8)))
    day_start_utc = datetime(local.year, local.month, local.day, tzinfo=UTC) - timedelta(hours=8)
    return _daily_candles(closes, last_open=day_start_utc - timedelta(days=1))


def _eth_event(last: str = "2050.00") -> MarketEvent:
    return MarketEvent(
        kind="ticker",
        symbol=ETHUSDT,
        ticker=_ticker(ETHUSDT, last, "2049.99", "2050.01"),
    )


def _utcnow() -> datetime:
    return datetime.now(UTC)


def _settings(tmp_path: Path) -> Settings:
    return Settings(
        _env_file=None,
        database_url="postgresql+asyncpg://localhost:5432/gridbot",
        master_key_file=tmp_path / "master.key",
        heartbeat_s=0.1,
        market_poll_s=0.1,
        reconcile_period_s=60.0,
        strategy_eval_s=0.2,
        unknown_order_grace_s=60,
        command_poll_s=0.05,
    )


def _ticker(symbol: str, last: str, bid: str, ask: str) -> Ticker:
    return Ticker(
        symbol=symbol,
        last=D(last),
        bid=D(bid),
        ask=D(ask),
        high_24h=D("0"),
        low_24h=D("0"),
        ts=_utcnow(),
    )


async def _wait_until(
    predicate: Callable[[], Awaitable[bool] | bool],
    *,
    timeout: float = 5.0,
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


@pytest.fixture
async def seeded(session_factory) -> None:
    async with session_factory() as session:
        await ensure_defaults(session)
        await session.commit()


async def _seed_btc(session_factory) -> None:
    now = _utcnow()
    async with session_factory() as session:
        session.add(
            StrategyConfig(
                symbol=BTC,
                strategy_type="grid",
                params_json=BTC_PARAMS,
                created_at=now,
                updated_at=now,
            )
        )
        session.add(
            RiskLimitsRow(
                symbol=BTC,
                per_order_cap=D("100"),
                exposure_cap=D("500"),
                buy_cumulative_cap=D("1000"),
                window_hours=12,
            )
        )
        session.add(PairStatus(symbol=BTC, mode="paper"))
        await session.commit()


async def _drain(consumer: Any, *, limit: int = 20) -> int:
    processed = 0
    while await consumer.poll_once():
        processed += 1
        if processed > limit:
            raise AssertionError("command consumer did not settle")
    return processed


async def _run_command(
    session_factory,
    consumer: Any,
    command_type: str,
    payload: dict[str, Any] | None = None,
) -> Command:
    async with session_factory() as session:
        command_id = await enqueue_command(session, command_type, payload or {})
        await session.commit()
    await _drain(consumer)
    async with session_factory() as session:
        row = await session.get(Command, command_id)
    assert row is not None
    return row


async def _orders(session_factory, run_id: str) -> list[Order]:
    async with session_factory() as session:
        stmt = select(Order).where(Order.run_id == run_id).order_by(Order.client_oid)
        return list((await session.execute(stmt)).scalars())


async def _pair_status(session_factory, symbol: str) -> PairStatus:
    async with session_factory() as session:
        row = await session.get(PairStatus, symbol)
    assert row is not None
    return row


async def _run_row(session_factory, run_id: str) -> StrategyRun:
    async with session_factory() as session:
        row = await session.get(StrategyRun, run_id)
    assert row is not None
    return row


def _command_payload(command: Command) -> dict[str, Any]:
    assert command.status == "done", (command.status, command.error, command.result_json)
    payload = command.result_json
    assert isinstance(payload, dict)
    return payload


async def _start_engine(
    adapter: FakeAdapter,
    session_factory,
    tmp_path: Path,
    *,
    tickers: list[MarketEvent] | None = None,
    clock: Callable[[], datetime] | None = None,
) -> Engine:
    extra: dict[str, Any] = {"clock": clock} if clock is not None else {}
    engine = Engine(_settings(tmp_path), adapter=adapter, session_factory=session_factory, **extra)
    await engine.start()
    assert engine.consumer is not None
    # Drive commands deterministically through poll_once in these tests.
    await engine.consumer.stop()
    for event in tickers or []:
        adapter.push_market(event)
    return engine


def _usdgo_event(last: str = "1.0008") -> MarketEvent:
    return MarketEvent(
        kind="ticker",
        symbol=SYMBOL,
        ticker=_ticker(SYMBOL, last, "1.0007", "1.0009"),
    )


def _btc_event(last: str = "60000") -> MarketEvent:
    return MarketEvent(
        kind="ticker",
        symbol=BTC,
        ticker=_ticker(BTC, last, "59990", "60010"),
    )


def _ethbtc_event(last: str = "0.03208") -> MarketEvent:
    return MarketEvent(
        kind="ticker",
        symbol=ETHBTC,
        ticker=_ticker(ETHBTC, last, "0.03207", "0.03209"),
    )


async def _seed_ethbtc(session_factory) -> None:
    now = _utcnow()
    async with session_factory() as session:
        session.add(
            StrategyConfig(
                symbol=ETHBTC,
                strategy_type="grid",
                params_json=ETHBTC_PARAMS,
                created_at=now,
                updated_at=now,
            )
        )
        session.add(
            RiskLimitsRow(
                symbol=ETHBTC,
                per_order_cap=D("1"),
                exposure_cap=D("10"),
                buy_cumulative_cap=D("10"),
                window_hours=24,
            )
        )
        session.add(PairStatus(symbol=ETHBTC, mode="paper"))
        await session.commit()


async def _order_by_id(session_factory, order_id: str) -> Order:
    async with session_factory() as session:
        row = await session.get(Order, order_id)
    assert row is not None
    return row


async def _intents(session_factory, run_id: str) -> list[IntentRow]:
    async with session_factory() as session:
        rows = (
            await session.scalars(
                select(IntentRow)
                .where(IntentRow.run_id == run_id)
                .order_by(IntentRow.created_at, IntentRow.id)
            )
        ).all()
    return list(rows)


async def _reservation(session_factory, order_id: str) -> Reservation:
    async with session_factory() as session:
        row = (
            await session.scalars(select(Reservation).where(Reservation.order_id == order_id))
        ).one()
    return row


async def _market_logs(session_factory) -> list[SystemLog]:
    async with session_factory() as session:
        rows = (
            await session.scalars(
                select(SystemLog).where(SystemLog.source == "market").order_by(SystemLog.id)
            )
        ).all()
    return list(rows)


async def _add_configure_start_trend(
    engine: Engine,
    session_factory,
    *,
    push_ticker: bool = True,
) -> str:
    await _run_command(
        session_factory,
        engine.consumer,
        "add_pair",
        {"symbol": "eth/usdt", "strategy_type": "trend_following"},
    )
    await _run_command(
        session_factory,
        engine.consumer,
        "update_strategy_config",
        {"symbol": ETHUSDT, "params": TREND_PARAMS},
    )
    if push_ticker:
        engine.adapter.push_market(_eth_event())
        await _wait_until(lambda: engine.latest_price(ETHUSDT) == D("2050.00"))
        await _wait_until(lambda: _runtime_has_ticker(engine, ETHUSDT))
    started = _command_payload(
        await _run_command(session_factory, engine.consumer, "start_strategy", {"symbol": ETHUSDT})
    )
    return started["run_id"]


async def test_non_usdt_pair_min_notional_passes_when_usdt_value_above_threshold(
    seeded, session_factory, tmp_path: Path
) -> None:
    """ETH/BTC buy of 0.01 ETH costs 0.0003208 BTC (~15.45 USDT), clearing minTradeUSDT=1."""
    adapter = FakeAdapter()
    await adapter.add_symbol(ETHBTC, RULES_ETHBTC)
    adapter.set_ticker("48162.64", "48162.00", "48163.00", symbol="BTC/USDT")
    await _seed_ethbtc(session_factory)
    engine = await _start_engine(adapter, session_factory, tmp_path, tickers=[_ethbtc_event()])
    try:
        await _wait_until(lambda: engine.latest_price(ETHBTC) == D("0.03208"))
        started = _command_payload(
            await _run_command(
                session_factory, engine.consumer, "start_strategy", {"symbol": ETHBTC}
            )
        )
        orders = await _orders(session_factory, started["run_id"])
        assert len(orders) == 1
        order = orders[0]
        assert order.symbol == ETHBTC
        assert order.status == OrderStatus.OPEN.value
        assert order.purpose == "grid_buy:0.03208"
        assert order.quantity == D("0.01")
        assert order.quote_amount == D("0.0003208")
    finally:
        await engine.shutdown()


async def test_non_usdt_pair_min_notional_rejects_when_usdt_value_below_threshold(
    seeded, session_factory, tmp_path: Path
) -> None:
    adapter = FakeAdapter()
    await adapter.add_symbol(ETHBTC, dataclasses.replace(RULES_ETHBTC, min_trade_usdt=D("20")))
    adapter.set_ticker("48162.64", "48162.00", "48163.00", symbol="BTC/USDT")
    await _seed_ethbtc(session_factory)
    engine = await _start_engine(adapter, session_factory, tmp_path, tickers=[_ethbtc_event()])
    try:
        await _wait_until(lambda: engine.latest_price(ETHBTC) == D("0.03208"))
        started = _command_payload(
            await _run_command(
                session_factory, engine.consumer, "start_strategy", {"symbol": ETHBTC}
            )
        )
        assert await _orders(session_factory, started["run_id"]) == []
        async with session_factory() as session:
            rows = list(
                (
                    await session.execute(
                        select(IntentRow).where(IntentRow.run_id == started["run_id"])
                    )
                ).scalars()
            )
        assert rows, "expected a rejected grid intent"
        assert {row.reject_code for row in rows} == {"below_min_trade_usdt"}
        assert all("USDT" in (row.reject_detail or "") for row in rows)
    finally:
        await engine.shutdown()


async def test_non_usdt_pair_min_notional_uses_fresh_quote_rate_at_order_time(
    seeded, session_factory, tmp_path: Path
) -> None:
    """QA repro: engine starts at BTC/USDT=3000, rate moves to 3200 before start.

    The 0.0003208 BTC buy is worth 0.9624 USDT at the startup rate (below the
    1 USDT floor) and 1.02656 USDT at the current rate (above it).  The order
    must be judged with the rate current when the order is placed.
    """
    adapter = FakeAdapter()
    await adapter.add_symbol(ETHBTC, RULES_ETHBTC)
    adapter.set_ticker("3000", "2999", "3001", symbol="BTC/USDT")
    await _seed_ethbtc(session_factory)
    engine = await _start_engine(adapter, session_factory, tmp_path, tickers=[_ethbtc_event()])
    try:
        await _wait_until(lambda: engine.latest_price(ETHBTC) == D("0.03208"))
        adapter.set_ticker("3200", "3199", "3201", symbol="BTC/USDT")
        assert (await adapter.ticker("BTC/USDT")).last == D("3200")
        started = _command_payload(
            await _run_command(
                session_factory, engine.consumer, "start_strategy", {"symbol": ETHBTC}
            )
        )
        orders = await _orders(session_factory, started["run_id"])
        assert len(orders) == 1
        assert orders[0].purpose == "grid_buy:0.03208"
        assert orders[0].quote_amount == D("0.0003208")
        async with session_factory() as session:
            rows = list(
                (
                    await session.execute(
                        select(IntentRow).where(IntentRow.run_id == started["run_id"])
                    )
                ).scalars()
            )
        assert not [row for row in rows if row.reject_code == "below_min_trade_usdt"]
    finally:
        await engine.shutdown()


async def test_non_usdt_pair_min_notional_rejects_buy_when_quote_rate_unavailable(
    seeded, session_factory, tmp_path: Path
) -> None:
    """A missing quote must not silently skip the local USDT floor for a buy."""
    adapter = FakeAdapter()
    await adapter.add_symbol(ETHBTC, RULES_ETHBTC)
    adapter.set_ticker("3200", "3199", "3201", symbol="BTC/USDT")
    await _seed_ethbtc(session_factory)
    engine = await _start_engine(adapter, session_factory, tmp_path, tickers=[_ethbtc_event()])
    original_ticker = adapter.ticker

    async def failing_ticker(symbol: str) -> Ticker:
        if symbol == "BTC/USDT":
            raise RuntimeError("BTC/USDT quote unavailable")
        return await original_ticker(symbol)

    adapter.ticker = failing_ticker  # type: ignore[method-assign]
    try:
        await _wait_until(lambda: engine.latest_price(ETHBTC) == D("0.03208"))
        started = _command_payload(
            await _run_command(
                session_factory, engine.consumer, "start_strategy", {"symbol": ETHBTC}
            )
        )
        orders = await _orders(session_factory, started["run_id"])
        assert orders == []
        async with session_factory() as session:
            rows = list(
                (
                    await session.execute(
                        select(IntentRow).where(IntentRow.run_id == started["run_id"])
                    )
                ).scalars()
            )
        assert rows, "expected a rejected grid intent"
        assert {row.reject_code for row in rows} == {"price_unavailable"}
    finally:
        await engine.shutdown()


async def test_non_usdt_pair_min_notional_rejects_buy_when_quote_rate_times_out(
    seeded, session_factory, tmp_path: Path
) -> None:
    """A slow quote fetch must not hang, and the buy must be rejected."""
    adapter = FakeAdapter()
    await adapter.add_symbol(ETHBTC, RULES_ETHBTC)
    adapter.set_ticker("3200", "3199", "3201", symbol="BTC/USDT")
    await _seed_ethbtc(session_factory)
    engine = await _start_engine(adapter, session_factory, tmp_path, tickers=[_ethbtc_event()])
    original_ticker = adapter.ticker

    async def hanging_ticker(symbol: str) -> Ticker:
        if symbol == "BTC/USDT":
            await asyncio.sleep(1.0)
        return await original_ticker(symbol)

    adapter.ticker = hanging_ticker  # type: ignore[method-assign]
    try:
        await _wait_until(lambda: engine.latest_price(ETHBTC) == D("0.03208"))
        pair = engine.pairs[ETHBTC]
        assert pair.runtime is not None
        pair.runtime._quote_usdt_rate_timeout_s = 0.05
        started = _command_payload(
            await _run_command(
                session_factory, engine.consumer, "start_strategy", {"symbol": ETHBTC}
            )
        )
        orders = await _orders(session_factory, started["run_id"])
        assert orders == []
        async with session_factory() as session:
            rows = list(
                (
                    await session.execute(
                        select(IntentRow).where(IntentRow.run_id == started["run_id"])
                    )
                ).scalars()
            )
        assert rows, "expected a rejected grid intent"
        assert {row.reject_code for row in rows} == {"price_unavailable"}
    finally:
        await engine.shutdown()


async def test_emergency_stop_works_when_default_pair_runtime_unavailable(
    seeded, session_factory, tmp_path: Path
) -> None:
    """H-1 regression: default-pair runtime is None, BTC run must still stop."""
    await _seed_btc(session_factory)
    adapter = FakeAdapter()
    adapter._rules.pop(SYMBOL)  # default pair has no symbol rules -> runtime None
    await adapter.add_symbol(BTC, RULES_BTC)
    engine = await _start_engine(adapter, session_factory, tmp_path, tickers=[_btc_event()])
    try:
        assert engine.runtime is None
        await _wait_until(lambda: engine.latest_price(BTC) == D("60000"))
        started = _command_payload(
            await _run_command(session_factory, engine.consumer, "start_strategy", {"symbol": BTC})
        )
        run_id = started["run_id"]
        orders = await _orders(session_factory, run_id)
        assert len(orders) == 4

        stopped = await _run_command(session_factory, engine.consumer, "emergency_stop", {})
        assert stopped.status == "done"
        assert stopped.result_json == {"canceled": 4}

        run = await _run_row(session_factory, run_id)
        assert run.status == RunStatus.STOPPED.value
        orders = await _orders(session_factory, run_id)
        assert all(o.status == OrderStatus.CANCELED.value for o in orders)
    finally:
        await engine.shutdown()


async def test_two_pairs_commands_run_isolated_and_pause(
    seeded, session_factory, tmp_path: Path
) -> None:
    await _seed_btc(session_factory)
    adapter = FakeAdapter()
    await adapter.add_symbol(BTC, RULES_BTC)
    engine = await _start_engine(
        adapter, session_factory, tmp_path, tickers=[_usdgo_event(), _btc_event()]
    )
    try:
        await _wait_until(lambda: engine.latest_price(SYMBOL) == D("1.0008"))
        await _wait_until(lambda: engine.latest_price(BTC) == D("60000"))

        usdgo_start = _command_payload(
            await _run_command(
                session_factory, engine.consumer, "start_strategy", {"symbol": SYMBOL}
            )
        )
        btc_start = _command_payload(
            await _run_command(session_factory, engine.consumer, "start_strategy", {"symbol": BTC})
        )
        usdgo_run = usdgo_start["run_id"]
        btc_run = btc_start["run_id"]
        assert usdgo_run != btc_run

        # Each pair places its own four orders under its own risk limits: BTC's per-order cap
        # is 100 (not the USDGO default 30), so its 50 USDT orders are accepted only if
        # limits are resolved per symbol.
        usdgo_orders = await _orders(session_factory, usdgo_run)
        btc_orders = await _orders(session_factory, btc_run)
        assert len(usdgo_orders) == 4
        assert len(btc_orders) == 4
        assert {order.symbol for order in usdgo_orders} == {SYMBOL}
        assert {order.symbol for order in btc_orders} == {BTC}
        assert {order.status for order in usdgo_orders} == {OrderStatus.OPEN.value}
        assert {order.status for order in btc_orders} == {OrderStatus.OPEN.value}
        assert {str(order.purpose) for order in btc_orders} == {
            "grid_buy:59900.0",
            "grid_buy:59800.0",
            "grid_buy:59700.0",
            "grid_buy:59600.0",
        }

        paused = _command_payload(
            await _run_command(session_factory, engine.consumer, "pause_strategy", {"symbol": BTC})
        )
        assert paused["run_id"] == btc_run
        assert (await _run_row(session_factory, btc_run)).status == "paused"
        assert (await _run_row(session_factory, usdgo_run)).status == "running"
        # Pausing BTC must leave the USDGO run and orders untouched.
        assert {o.status for o in await _orders(session_factory, usdgo_run)} == {
            OrderStatus.OPEN.value
        }
        assert {o.status for o in await _orders(session_factory, btc_run)} == {
            OrderStatus.OPEN.value
        }

        resumed = _command_payload(
            await _run_command(session_factory, engine.consumer, "resume_strategy", {"symbol": BTC})
        )
        assert resumed["run_id"] == btc_run
        assert (await _run_row(session_factory, btc_run)).status == "running"

        stopped = _command_payload(
            await _run_command(
                session_factory, engine.consumer, "stop_strategy", {"symbol": SYMBOL}
            )
        )
        assert stopped["run_id"] == usdgo_run
        # Stopping USDGO cancels only the USDGO run and its orders.
        await _wait_until(lambda: _run_row(session_factory, usdgo_run))
        assert (await _run_row(session_factory, usdgo_run)).status == "stopped"
        assert (await _run_row(session_factory, btc_run)).status == "running"
        await _wait_until(lambda: _orders_open_closed(session_factory, usdgo_run))
        btc_after = await _orders(session_factory, btc_run)
        assert {o.status for o in btc_after} == {OrderStatus.OPEN.value}

        # Heartbeat publishes per-pair status: last price and active run id never mix.
        await _wait_until(lambda: _usdgo_heartbeat_settled(session_factory))
        usdgo_status = await _pair_status(session_factory, SYMBOL)
        btc_status = await _pair_status(session_factory, BTC)
        assert usdgo_status.active_run_id is None
        assert usdgo_status.last_price == D("1.0008")
        assert btc_status.active_run_id == btc_run
        assert btc_status.last_price == D("60000")
    finally:
        await engine.shutdown()


async def _orders_open_closed(session_factory, run_id: str) -> bool:
    return {o.status for o in await _orders(session_factory, run_id)} == {
        OrderStatus.CANCELED.value
    }


async def _usdgo_heartbeat_settled(session_factory) -> bool:
    row = await _pair_status(session_factory, SYMBOL)
    return row.active_run_id is None and row.last_price == D("1.0008")


async def test_add_pair_then_configure_and_start(seeded, session_factory, tmp_path: Path) -> None:
    adapter = FakeAdapter()
    await adapter.add_symbol(BTC, RULES_BTC)
    engine = await _start_engine(adapter, session_factory, tmp_path, tickers=[_usdgo_event()])
    try:
        await _wait_until(lambda: engine.latest_price(SYMBOL) == D("1.0008"))
        assert set(engine.pairs) == {SYMBOL}

        added = _command_payload(
            await _run_command(
                session_factory,
                engine.consumer,
                "add_pair",
                {"symbol": "btc/usdt", "strategy_type": "grid"},
            )
        )
        assert added["symbol"] == BTC
        assert added["strategy_type"] == "grid"
        assert added["configured"] is False
        assert added["limits"] == {
            "per_order_cap": "30",
            "exposure_cap": "100",
            "buy_cumulative_cap": "300",
            "window_hours": 24,
        }
        async with session_factory() as session:
            config = await session.get(StrategyConfig, BTC)
            limits = await session.get(RiskLimitsRow, BTC)
            status_row = await session.get(PairStatus, BTC)
        assert config is not None and config.params_json is None
        assert limits is not None
        assert D(limits.per_order_cap) == D("30")
        assert limits.window_hours == 24
        assert status_row is not None and status_row.mode == "paper"
        assert BTC in engine.pairs
        assert engine.pairs[BTC].config_ready is False
        assert engine.pair_runtime(BTC) is None

        configured = _command_payload(
            await _run_command(
                session_factory,
                engine.consumer,
                "update_strategy_config",
                {"symbol": BTC, "params": BTC_PARAMS},
            )
        )
        assert configured["symbol"] == BTC
        assert configured["params"] == BTC_PARAMS
        assert engine.pair_runtime(BTC) is not None
        assert engine.pairs[BTC].config_ready is True

        # New pairs start with the default caps (30/100/300/24); raise BTC's caps so its
        # 50 USDT grid orders fit the per-order limit.
        updated_limits = _command_payload(
            await _run_command(
                session_factory,
                engine.consumer,
                "update_limits",
                {
                    "symbol": BTC,
                    "per_order_cap": "100",
                    "exposure_cap": "500",
                    "buy_cumulative_cap": "1000",
                    "window_hours": 12,
                },
            )
        )
        assert updated_limits == {
            "symbol": BTC,
            "limits": {
                "per_order_cap": "100",
                "exposure_cap": "500",
                "buy_cumulative_cap": "1000",
                "window_hours": 12,
            },
        }

        # The BTC gateway may have consumed the replay; push a fresh ticker for the new runtime.
        adapter.push_market(_btc_event())
        await _wait_until(lambda: engine.latest_price(BTC) == D("60000"))
        await _wait_until(lambda: _runtime_has_ticker(engine, BTC))

        started = _command_payload(
            await _run_command(session_factory, engine.consumer, "start_strategy", {"symbol": BTC})
        )
        btc_run = started["run_id"]
        assert len(await _orders(session_factory, btc_run)) == 4
        assert (await _run_row(session_factory, btc_run)).symbol == BTC
        # The pre-existing default pair was not started by the BTC command.
        async with session_factory() as session:
            runs = list(
                (
                    await session.execute(select(StrategyRun).where(StrategyRun.symbol == SYMBOL))
                ).scalars()
            )
        assert runs == []
    finally:
        await engine.shutdown()


def _runtime_has_ticker(engine: Engine, symbol: str) -> bool:
    runtime = engine.pair_runtime(symbol)
    return runtime is not None and runtime._ticker is not None


async def test_trend_following_pair_places_buy_then_sells_on_death_cross(
    seeded, session_factory, tmp_path: Path
) -> None:
    adapter = FakeAdapter()
    await adapter.add_symbol(ETHUSDT, RULES_ETHUSDT)
    adapter.set_candles(ETHUSDT, _candles_from_closes(["2000", "2000", "2000", "2050"]))
    engine = await _start_engine(adapter, session_factory, tmp_path, tickers=[_usdgo_event()])
    try:
        await _wait_until(lambda: engine.latest_price(SYMBOL) == D("1.0008"))
        added = _command_payload(
            await _run_command(
                session_factory,
                engine.consumer,
                "add_pair",
                {"symbol": ETHUSDT, "strategy_type": "trend_following"},
            )
        )
        assert added["symbol"] == ETHUSDT
        assert added["strategy_type"] == "trend_following"
        assert added["configured"] is False
        assert ETHUSDT in engine.pairs

        await _run_command(
            session_factory,
            engine.consumer,
            "update_strategy_config",
            {"symbol": ETHUSDT, "params": TREND_PARAMS},
        )
        adapter.push_market(_eth_event())
        await _wait_until(lambda: engine.latest_price(ETHUSDT) == D("2050.00"))
        started = _command_payload(
            await _run_command(
                session_factory, engine.consumer, "start_strategy", {"symbol": ETHUSDT}
            )
        )
        run_id = started["run_id"]
        orders = await _orders(session_factory, run_id)
        assert len(orders) == 1
        buy = orders[0]
        assert buy.side == Side.BUY.value
        assert buy.purpose == "trend_buy"
        assert buy.price == D("2050.01")
        assert buy.quantity == D("0.0121")
        assert buy.quote_amount == D("24.805121")
        assert buy.status == OrderStatus.OPEN.value

        await adapter.fill_order(buy.client_oid, update_balance=True)
        await _wait_until(lambda: engine.pair_runtime(ETHUSDT) is not None)
        adapter.set_candles(ETHUSDT, _candles_from_closes(["2000", "2000", "2000", "1900"]))
        runtime = engine.pair_runtime(ETHUSDT)
        assert runtime is not None
        runtime._candle_cache.clear()

        deadline = time.monotonic() + 5
        sell = None
        while time.monotonic() < deadline:
            async with session_factory() as session:
                rows = list(
                    (
                        await session.execute(
                            select(Order).where(
                                Order.run_id == run_id, Order.side == Side.SELL.value
                            )
                        )
                    ).scalars()
                )
            if rows:
                sell = rows[0]
                break
            await asyncio.sleep(0.05)
        assert sell is not None
        assert sell.purpose == "trend_sell"
        assert sell.price == D("2049.99")
        assert sell.quantity == D("0.0121")
    finally:
        await engine.shutdown()


async def test_trend_following_waits_for_forming_candle_to_close(
    seeded, session_factory, tmp_path: Path
) -> None:
    now = [datetime(2026, 12, 30, 3, 34, 51, tzinfo=UTC)]

    def clock() -> datetime:
        return now[0]

    adapter = FakeAdapter(clock=clock)
    await adapter.add_symbol(ETHUSDT, RULES_ETHUSDT)
    # The 2026-12-29 16:00 UTC daily candle closes at 2026-12-30 16:00 UTC.
    adapter.set_candles(
        ETHUSDT,
        _daily_candles(
            ["2000", "2000", "2000", "2050"],
            last_open=datetime(2026, 12, 29, 16, 0, tzinfo=UTC),
        ),
    )
    engine = await _start_engine(
        adapter, session_factory, tmp_path, tickers=[_usdgo_event()], clock=clock
    )
    try:
        await _wait_until(lambda: engine.latest_price(SYMBOL) == D("1.0008"))
        await _run_command(
            session_factory,
            engine.consumer,
            "add_pair",
            {"symbol": ETHUSDT, "strategy_type": "trend_following"},
        )
        await _run_command(
            session_factory,
            engine.consumer,
            "update_strategy_config",
            {"symbol": ETHUSDT, "params": TREND_PARAMS},
        )
        adapter.push_market(_eth_event())
        await _wait_until(lambda: engine.latest_price(ETHUSDT) == D("2050.00"))
        started = _command_payload(
            await _run_command(
                session_factory, engine.consumer, "start_strategy", {"symbol": ETHUSDT}
            )
        )
        run_id = started["run_id"]
        # The 12-29 daily candle is still forming at 12-30 03:34:51, so only
        # three daily candles are closed and no order may be placed yet.
        await asyncio.sleep(0.4)
        assert await _orders(session_factory, run_id) == []

        runtime = engine.pair_runtime(ETHUSDT)
        assert runtime is not None
        # At the boundary the 5s settle delay still judges the decision at
        # 15:59:58, before the candle's 16:00 close.
        now[0] = datetime(2026, 12, 30, 16, 0, 3, tzinfo=UTC)
        adapter.push_market(_eth_event())
        await _wait_until(lambda: runtime._last_eval == now[0])
        assert await _orders(session_factory, run_id) == []

        now[0] = datetime(2026, 12, 30, 16, 0, 6, tzinfo=UTC)
        adapter.push_market(_eth_event())
        deadline = time.monotonic() + 5
        orders = []
        while time.monotonic() < deadline:
            orders = await _orders(session_factory, run_id)
            if orders:
                break
            await asyncio.sleep(0.05)
        assert len(orders) == 1
        assert orders[0].purpose == "trend_buy"
        assert orders[0].side == Side.BUY.value
        assert orders[0].price == D("2050.01")
    finally:
        await engine.shutdown()


async def test_trend_daily_boundary_settle_refetches_cached_snapshot(
    seeded, session_factory, tmp_path: Path
) -> None:
    now = [datetime(2026, 12, 29, 16, 0, 2, tzinfo=UTC)]

    def clock() -> datetime:
        return now[0]

    last_open = datetime(2026, 12, 28, 16, 0, tzinfo=UTC)

    def daily(last_close: str) -> tuple[Candle, ...]:
        return _daily_candles(["2000", "2000", "2000", last_close], last_open=last_open)

    adapter = FakeAdapter(clock=clock)
    await adapter.add_symbol(ETHUSDT, RULES_ETHUSDT)
    adapter.set_candles(ETHUSDT, daily("1990"))
    candle_requests: list[str] = []
    original_candles = adapter.candles

    async def counting_candles(symbol: str, granularity: str, limit: int = 200):
        candle_requests.append(granularity)
        return await original_candles(symbol, granularity, limit)

    adapter.candles = counting_candles  # type: ignore[method-assign]
    engine = await _start_engine(
        adapter, session_factory, tmp_path, tickers=[_usdgo_event()], clock=clock
    )
    try:
        await _wait_until(lambda: engine.latest_price(SYMBOL) == D("1.0008"))
        await _run_command(
            session_factory,
            engine.consumer,
            "add_pair",
            {"symbol": ETHUSDT, "strategy_type": "trend_following"},
        )
        await _run_command(
            session_factory,
            engine.consumer,
            "update_strategy_config",
            {"symbol": ETHUSDT, "params": TREND_PARAMS},
        )
        adapter.push_market(_eth_event())
        await _wait_until(lambda: engine.latest_price(ETHUSDT) == D("2050.00"))
        started = _command_payload(
            await _run_command(
                session_factory, engine.consumer, "start_strategy", {"symbol": ETHUSDT}
            )
        )
        run_id = started["run_id"]
        runtime = engine.pair_runtime(ETHUSDT)
        assert runtime is not None
        # Requested at 16:00:02, judged at 15:59:57: the 12-28 16:00 UTC
        # candle that closes at 16:00:00 is excluded, so only three candles
        # are closed and the 1990 close cannot trigger a buy.
        await asyncio.sleep(0.4)
        assert await _orders(session_factory, run_id) == []
        assert candle_requests == ["1day"]

        # At 16:00:03 the settle-delayed decision time is 15:59:58, still
        # before the close, so the cached snapshot stays valid with no refetch.
        adapter.set_candles(ETHUSDT, daily("2050"))
        now[0] = datetime(2026, 12, 29, 16, 0, 3, tzinfo=UTC)
        adapter.push_market(_eth_event())
        await _wait_until(lambda: runtime._last_eval == now[0])
        assert await _orders(session_factory, run_id) == []
        assert candle_requests == ["1day"]

        # At 16:00:07 the decision time is 16:00:02: the pure time boundary
        # check sees the 16:00 close after cached_as_of=15:59:57 and refetches,
        # even though the cached snapshot already contained that candle.
        now[0] = datetime(2026, 12, 29, 16, 0, 7, tzinfo=UTC)
        adapter.push_market(_eth_event())
        deadline = time.monotonic() + 5
        orders = []
        while time.monotonic() < deadline:
            orders = await _orders(session_factory, run_id)
            if orders:
                break
            await asyncio.sleep(0.05)
        assert len(orders) == 1
        assert orders[0].purpose == "trend_buy"
        assert orders[0].side == Side.BUY.value
        assert orders[0].price == D("2050.01")
        assert candle_requests == ["1day", "1day"]
    finally:
        await engine.shutdown()


async def test_trend_stale_when_refetch_lacks_latest_closed_daily_candle(
    seeded, session_factory, tmp_path: Path
) -> None:
    now = [datetime(2026, 12, 29, 16, 0, 2, tzinfo=UTC)]

    def clock() -> datetime:
        return now[0]

    def daily(closes: list[str], last_open: datetime) -> tuple[Candle, ...]:
        return _daily_candles(closes, last_open=last_open)

    adapter = FakeAdapter(clock=clock)
    await adapter.add_symbol(ETHUSDT, RULES_ETHUSDT)
    # Covers closes up to 12-28 16:00 only; the 12-29 16:00 close is missing.
    adapter.set_candles(
        ETHUSDT,
        daily(["2000", "2000", "2000"], datetime(2026, 12, 27, 16, 0, tzinfo=UTC)),
    )
    candle_requests: list[str] = []
    original_candles = adapter.candles

    async def counting_candles(symbol: str, granularity: str, limit: int = 200):
        candle_requests.append(granularity)
        return await original_candles(symbol, granularity, limit)

    adapter.candles = counting_candles  # type: ignore[method-assign]
    engine = await _start_engine(
        adapter, session_factory, tmp_path, tickers=[_usdgo_event()], clock=clock
    )

    async def db_candles_is(expected: str) -> bool:
        return ((await _pair_status(session_factory, ETHUSDT)).candles_state or "") == expected

    try:
        await _wait_until(lambda: engine.latest_price(SYMBOL) == D("1.0008"))
        await _run_command(
            session_factory,
            engine.consumer,
            "add_pair",
            {"symbol": ETHUSDT, "strategy_type": "trend_following"},
        )
        await _run_command(
            session_factory,
            engine.consumer,
            "update_strategy_config",
            {"symbol": ETHUSDT, "params": TREND_PARAMS},
        )
        adapter.push_market(_eth_event())
        await _wait_until(lambda: engine.latest_price(ETHUSDT) == D("2050.00"))
        started = _command_payload(
            await _run_command(
                session_factory, engine.consumer, "start_strategy", {"symbol": ETHUSDT}
            )
        )
        run_id = started["run_id"]
        runtime = engine.pair_runtime(ETHUSDT)
        assert runtime is not None
        await asyncio.sleep(0.4)
        assert await _orders(session_factory, run_id) == []
        assert candle_requests == ["1day"]
        assert runtime.candles_state == "ok"

        # 16:00:07 request must refetch (16:00 close crossed); the response
        # still lacks the candle that closed at 16:00 -> stale, no signal.
        now[0] = datetime(2026, 12, 29, 16, 0, 7, tzinfo=UTC)
        adapter.push_market(_eth_event())
        await _wait_until(lambda: candle_requests == ["1day", "1day"])
        await _wait_until(lambda: runtime.candles_state == "stale")
        assert await _orders(session_factory, run_id) == []
        await _wait_until(lambda: db_candles_is("stale"))

        # Within the 10s backoff no request is issued and still no signal.
        now[0] = datetime(2026, 12, 29, 16, 0, 8, tzinfo=UTC)
        adapter.push_market(_eth_event())
        await _wait_until(lambda: runtime._last_eval == now[0])
        assert candle_requests == ["1day", "1day"]
        assert await _orders(session_factory, run_id) == []
        assert runtime.candles_state == "stale"

        # After the backoff the complete response recovers and buys.
        adapter.set_candles(
            ETHUSDT,
            daily(
                ["2000", "2000", "2000", "2050"],
                datetime(2026, 12, 28, 16, 0, tzinfo=UTC),
            ),
        )
        now[0] = datetime(2026, 12, 29, 16, 0, 18, tzinfo=UTC)
        adapter.push_market(_eth_event())
        deadline = time.monotonic() + 5
        orders: list[Order] = []
        while time.monotonic() < deadline:
            orders = await _orders(session_factory, run_id)
            if orders:
                break
            await asyncio.sleep(0.05)
        assert len(orders) == 1
        assert orders[0].purpose == "trend_buy"
        assert orders[0].price == D("2050.01")
        assert candle_requests == ["1day", "1day", "1day"]
        assert runtime.candles_state == "ok"
        await _wait_until(lambda: db_candles_is("ok"))
    finally:
        await engine.shutdown()


async def test_trend_daily_rollover_cancels_partial_fill_then_sells_net_position(
    seeded, session_factory, tmp_path: Path
) -> None:
    now = [datetime(2026, 12, 29, 16, 0, 7, tzinfo=UTC)]

    def clock() -> datetime:
        return now[0]

    adapter = FakeAdapter(clock=clock)
    await adapter.add_symbol(ETHUSDT, RULES_ETHUSDT)
    adapter.set_candles(
        ETHUSDT,
        _daily_candles(
            ["2000", "2000", "2000", "2050"],
            last_open=datetime(2026, 12, 28, 16, 0, tzinfo=UTC),
        ),
    )
    # The periodic loop calls evaluate(force=True) every strategy_eval_s.
    # Use a large value so only ticker-driven, non-forced evaluations run;
    # otherwise the forced periodic pass would bypass the risk backoff.
    settings = _settings(tmp_path).model_copy(update={"strategy_eval_s": 3600.0})
    engine = Engine(settings, adapter=adapter, session_factory=session_factory, clock=clock)
    await engine.start()
    assert engine.consumer is not None
    await engine.consumer.stop()
    adapter.push_market(_usdgo_event())
    try:
        run_id = await _add_configure_start_trend(engine, session_factory)
        runtime = engine.pair_runtime(ETHUSDT)
        assert runtime is not None

        await _wait_until(lambda: _has_purpose(session_factory, run_id, "trend_buy"))
        (buy,) = await _orders(session_factory, run_id)
        assert (buy.side, buy.price, buy.quantity) == ("buy", D("2050.01"), D("0.0121"))
        assert (await _reservation(session_factory, buy.id)).state == "active"

        # From here on, count every USDT quote lookup. Cancel-only intents must
        # not need it; a placing intent must fetch it.
        quote_calls: list[Decimal] = []

        async def counting_quote() -> Decimal:
            quote_calls.append(D("1"))
            return D("1")

        runtime._quote_usdt_rate_provider = counting_quote

        await adapter.fill_order(buy.client_oid, quantity=D("0.005"), update_balance=True)
        await _wait_until(
            lambda: _order_status_is(session_factory, buy.id, OrderStatus.PARTIALLY_FILLED.value)
        )
        assert len(await _orders(session_factory, run_id)) == 1
        assert [row.payload_json["purpose"] for row in await _intents(session_factory, run_id)] == [
            "trend_buy"
        ]

        # Next daily close: the stale remainder is canceled and no new buy is
        # placed, even though the fresh close (2060) is above the exit window.
        now[0] = datetime(2026, 12, 30, 16, 0, 7, tzinfo=UTC)
        adapter.set_candles(
            ETHUSDT,
            _daily_candles(
                ["2000", "2000", "2000", "2050", "2060"],
                last_open=datetime(2026, 12, 29, 16, 0, tzinfo=UTC),
            ),
        )
        adapter.push_market(_eth_event())
        await _wait_until(lambda: runtime._last_eval == now[0])
        await _wait_until(
            lambda: _order_status_is(session_factory, buy.id, OrderStatus.CANCELED.value)
        )
        canceled = await _order_by_id(session_factory, buy.id)
        assert canceled.filled_qty == D("0.005")
        assert (await _reservation(session_factory, buy.id)).state == "released"
        await asyncio.sleep(0.35)
        assert len(await _orders(session_factory, run_id)) == 1
        intents = await _intents(session_factory, run_id)
        assert [row.payload_json["purpose"] for row in intents] == ["trend_buy", "trend_rollover"]
        assert intents[1].kind == "cancel_orders"
        assert quote_calls == []

        # The following close breaks below the exit window: sell the net
        # position that was actually filled, fetching the USDT rate once.
        now[0] = datetime(2026, 12, 31, 16, 0, 7, tzinfo=UTC)
        adapter.set_candles(
            ETHUSDT,
            _daily_candles(
                ["2000", "2000", "2050", "2060", "1950"],
                last_open=datetime(2026, 12, 30, 16, 0, tzinfo=UTC),
            ),
        )
        adapter.push_market(_eth_event())
        await _wait_until(lambda: runtime._last_eval == now[0])
        await _wait_until(lambda: _has_open_purpose(session_factory, run_id, "trend_sell"))
        sell = next(
            order
            for order in await _orders(session_factory, run_id)
            if order.purpose == "trend_sell"
        )
        assert (sell.side, sell.price, sell.quantity, sell.status) == (
            "sell",
            D("2049.99"),
            D("0.005"),
            OrderStatus.OPEN.value,
        )
        assert len(quote_calls) == 1
    finally:
        await engine.shutdown()


async def _order_status_is(session_factory, order_id: str, status: str) -> bool:
    return (await _order_by_id(session_factory, order_id)).status == status


async def _has_open_purpose(session_factory, run_id: str, purpose: str) -> bool:
    return any(
        order.purpose == purpose and order.status == OrderStatus.OPEN.value
        for order in await _orders(session_factory, run_id)
    )


async def test_trend_pause_resume_and_restart_keep_one_open_order(
    seeded, session_factory, tmp_path: Path
) -> None:
    now = datetime(2026, 12, 29, 16, 0, 7, tzinfo=UTC)
    adapter = FakeAdapter(clock=lambda: now)
    await adapter.add_symbol(ETHUSDT, RULES_ETHUSDT)
    adapter.set_candles(
        ETHUSDT,
        _daily_candles(
            ["2000", "2000", "2000", "2050"],
            last_open=datetime(2026, 12, 28, 16, 0, tzinfo=UTC),
        ),
    )
    engine = await _start_engine(
        adapter,
        session_factory,
        tmp_path,
        tickers=[_usdgo_event()],
        clock=lambda: now,
    )
    try:
        run_id = await _add_configure_start_trend(engine, session_factory)
        runtime = engine.pair_runtime(ETHUSDT)
        assert runtime is not None
        await _wait_until(lambda: _has_purpose(session_factory, run_id, "trend_buy"))
        (buy,) = await _orders(session_factory, run_id)

        # Pause: the existing order stays untouched and no evaluation runs.
        await _run_command(session_factory, engine.consumer, "pause_strategy", {"symbol": ETHUSDT})
        assert (await _run_row(session_factory, run_id)).status == "paused"
        assert runtime.candles_state == "unknown"
        await asyncio.sleep(0.35)
        orders = await _orders(session_factory, run_id)
        assert [(order.id, order.status) for order in orders] == [(buy.id, OrderStatus.OPEN.value)]

        # Resume re-evaluates the still-current order and must not re-place it.
        await _run_command(session_factory, engine.consumer, "resume_strategy", {"symbol": ETHUSDT})
        assert (await _run_row(session_factory, run_id)).status == "running"
        await _wait_until(lambda: runtime._last_eval == now)
        await asyncio.sleep(0.35)
        orders = await _orders(session_factory, run_id)
        assert [(order.id, order.status) for order in orders] == [(buy.id, OrderStatus.OPEN.value)]
        assert [row.payload_json["purpose"] for row in await _intents(session_factory, run_id)] == [
            "trend_buy"
        ]

        # Restart a new Engine on the same database: the running run resumes
        # from storage and the still-open order is not duplicated.
        await engine.shutdown()
        engine = await _start_engine(
            adapter, session_factory, tmp_path / "restart", clock=lambda: now
        )
        runtime2 = engine.pair_runtime(ETHUSDT)
        assert runtime2 is not None
        await _wait_until(lambda: runtime2._last_eval == now)
        adapter.push_market(_eth_event())
        await _wait_until(lambda: engine.latest_price(ETHUSDT) == D("2050.00"))
        await _wait_until(lambda: _runtime_has_ticker(engine, ETHUSDT))
        await asyncio.sleep(0.35)
        orders = await _orders(session_factory, run_id)
        assert [(order.id, order.status) for order in orders] == [(buy.id, OrderStatus.OPEN.value)]
        assert [row.payload_json["purpose"] for row in await _intents(session_factory, run_id)] == [
            "trend_buy"
        ]
        assert (await _run_row(session_factory, run_id)).status == "running"
    finally:
        await engine.shutdown()


async def test_trend_missing_quote_skips_action_until_a_ticker_arrives(
    seeded, session_factory, tmp_path: Path
) -> None:
    now = [datetime(2026, 12, 29, 16, 0, 7, tzinfo=UTC)]

    def clock() -> datetime:
        return now[0]

    started_at = now[0]
    adapter = FakeAdapter(clock=clock)
    await adapter.add_symbol(ETHUSDT, RULES_ETHUSDT)
    adapter.set_candles(
        ETHUSDT,
        _daily_candles(
            ["2000", "2000", "2000", "2050"],
            last_open=datetime(2026, 12, 28, 16, 0, tzinfo=UTC),
        ),
    )
    # A persisted running trend run is resumed at startup before any ETH
    # ticker has arrived, so evaluations run with candles but no quote.
    async with session_factory() as session:
        session.add(
            StrategyConfig(
                symbol=ETHUSDT,
                strategy_type="trend_following",
                params_json=TREND_PARAMS,
                created_at=started_at,
                updated_at=started_at,
            )
        )
        session.add(
            RiskLimitsRow(
                symbol=ETHUSDT,
                per_order_cap=D("30"),
                exposure_cap=D("100"),
                buy_cumulative_cap=D("300"),
                window_hours=24,
            )
        )
        session.add(PairStatus(symbol=ETHUSDT, mode="paper"))
        session.add(
            StrategyRun(
                strategy_type="trend_following",
                symbol=ETHUSDT,
                mode="paper",
                params_json=TREND_PARAMS,
                status="running",
                started_at=started_at,
                created_at=started_at,
                updated_at=started_at,
            )
        )
        await session.commit()

    engine = await _start_engine(adapter, session_factory, tmp_path, clock=clock)
    try:
        runtime = engine.pair_runtime(ETHUSDT)
        assert runtime is not None
        async with session_factory() as session:
            run = (
                await session.scalars(select(StrategyRun).where(StrategyRun.symbol == ETHUSDT))
            ).one()
        await _wait_until(lambda: runtime.candles_state == "ok")
        await _wait_until(lambda: runtime._last_eval == started_at)
        await asyncio.sleep(0.35)
        assert runtime._ticker is None
        assert await _orders(session_factory, run.id) == []
        assert await _intents(session_factory, run.id) == []
        assert (await _run_row(session_factory, run.id)).status == "running"

        # The same breakout signal places an order once a quote is available.
        now[0] = datetime(2026, 12, 29, 16, 0, 8, tzinfo=UTC)
        adapter.push_market(_eth_event())
        await _wait_until(lambda: runtime._last_eval == now[0])
        await _wait_until(lambda: _has_purpose(session_factory, run.id, "trend_buy"))
        (buy,) = await _orders(session_factory, run.id)
        assert (buy.price, buy.quantity) == (D("2050.01"), D("0.0121"))
    finally:
        await engine.shutdown()


async def test_trend_candle_failure_backs_off_logs_once_and_recovers(
    seeded, session_factory, tmp_path: Path
) -> None:
    now = [datetime(2026, 12, 29, 16, 0, 20, tzinfo=UTC)]

    def clock() -> datetime:
        return now[0]

    adapter = FakeAdapter(clock=clock)
    await adapter.add_symbol(ETHUSDT, RULES_ETHUSDT)
    candles = _daily_candles(
        ["2000", "2000", "2000", "2050"],
        last_open=datetime(2026, 12, 28, 16, 0, tzinfo=UTC),
    )
    state = {"fail": True, "calls": 0}

    async def flaky_candles(symbol: str, granularity: str, limit: int = 200):
        state["calls"] += 1
        if state["fail"]:
            raise RuntimeError("provider down")
        return list(candles)

    adapter.candles = flaky_candles  # type: ignore[method-assign]
    engine = await _start_engine(
        adapter, session_factory, tmp_path, tickers=[_usdgo_event()], clock=clock
    )
    try:
        run_id = await _add_configure_start_trend(engine, session_factory)
        runtime = engine.pair_runtime(ETHUSDT)
        assert runtime is not None
        await _wait_until(lambda: runtime.candles_state == "error")
        assert state["calls"] == 1
        assert await _orders(session_factory, run_id) == []

        async def error_logged() -> bool:
            return any(
                row.message == "日线数据不可用" for row in await _market_logs(session_factory)
            )

        await _wait_until(error_logged)
        logs = await _market_logs(session_factory)
        assert [(row.level, row.message) for row in logs] == [("warning", "日线数据不可用")]
        assert logs[0].detail_json is not None
        detail = logs[0].detail_json
        assert (detail["symbol"], detail["granularity"], detail["state"]) == (
            ETHUSDT,
            "1day",
            "error",
        )
        assert "provider down" in detail["error"]
        await _wait_until(lambda: _pair_status_candles_is(session_factory, ETHUSDT, "error"))

        # Inside the 10 s backoff the provider is not called again.
        now[0] = datetime(2026, 12, 29, 16, 0, 24, tzinfo=UTC)
        adapter.push_market(_eth_event())
        await _wait_until(lambda: runtime._last_eval == now[0])
        await asyncio.sleep(0.25)
        assert state["calls"] == 1
        assert runtime.candles_state == "error"
        assert await _orders(session_factory, run_id) == []
        assert [row.message for row in await _market_logs(session_factory)] == ["日线数据不可用"]

        # After the backoff the provider is retried; the signal fires and the
        # recovery is logged exactly once.
        state["fail"] = False
        now[0] = datetime(2026, 12, 29, 16, 0, 31, tzinfo=UTC)
        adapter.push_market(_eth_event())
        await _wait_until(lambda: runtime._last_eval == now[0])

        async def recovered() -> bool:
            return (
                runtime.candles_state == "ok" and len(await _orders(session_factory, run_id)) == 1
            )

        await _wait_until(recovered)
        assert state["calls"] == 2
        logs = await _market_logs(session_factory)
        assert [(row.level, row.message) for row in logs] == [
            ("warning", "日线数据不可用"),
            ("info", "日线数据恢复正常"),
        ]
        assert logs[1].detail_json is not None
        assert logs[1].detail_json["state"] == "ok"
        assert logs[1].detail_json["error"] is None
        assert (await _orders(session_factory, run_id))[0].purpose == "trend_buy"
    finally:
        await engine.shutdown()


async def _pair_status_candles_is(session_factory, symbol: str, expected: str) -> bool:
    return ((await _pair_status(session_factory, symbol)).candles_state or "") == expected


async def test_add_pair_rejects_unknown_symbol_without_residue(
    seeded, session_factory, tmp_path: Path
) -> None:
    adapter = FakeAdapter()
    engine = await _start_engine(adapter, session_factory, tmp_path, tickers=[_usdgo_event()])
    try:
        await _wait_until(lambda: engine.latest_price(SYMBOL) == D("1.0008"))

        rejected = await _run_command(
            session_factory,
            engine.consumer,
            "add_pair",
            {"symbol": "ETH/USDT", "strategy_type": "grid"},
        )
        assert rejected.status == "failed"
        assert rejected.error == "symbol_not_supported"
        assert "unknown symbol" in str(rejected.result_json)
        async with session_factory() as session:
            assert await session.get(StrategyConfig, "ETH/USDT") is None
            assert await session.get(RiskLimitsRow, "ETH/USDT") is None
            assert await session.get(PairStatus, "ETH/USDT") is None
        assert "ETH/USDT" not in engine.pairs

        unavailable = await _run_command(
            session_factory,
            engine.consumer,
            "add_pair",
            {"symbol": BTC, "strategy_type": "dca"},
        )
        assert unavailable.status == "failed"
        assert unavailable.error == "strategy_type_unavailable"
        assert BTC not in engine.pairs
    finally:
        await engine.shutdown()


async def test_add_pair_concurrent_duplicate_maps_to_symbol_exists(
    seeded, session_factory, tmp_path: Path
) -> None:
    """Two concurrent add_pair requests: the loser sees a stable symbol_exists error."""
    adapter = FakeAdapter()
    await adapter.add_symbol(BTC, RULES_BTC)
    engine = await _start_engine(adapter, session_factory, tmp_path, tickers=[_usdgo_event()])
    original_symbol_rules = adapter.symbol_rules

    async def racing_symbol_rules(symbol: str) -> SymbolRules:
        rules = await original_symbol_rules(symbol)
        now = _utcnow()
        async with session_factory() as session:
            session.add(
                StrategyConfig(
                    symbol=symbol,
                    strategy_type="grid",
                    params_json=None,
                    created_at=now,
                    updated_at=now,
                )
            )
            await session.commit()
        return rules

    adapter.symbol_rules = racing_symbol_rules  # type: ignore[method-assign]
    try:
        await _wait_until(lambda: engine.latest_price(SYMBOL) == D("1.0008"))

        rejected = await _run_command(
            session_factory,
            engine.consumer,
            "add_pair",
            {"symbol": BTC, "strategy_type": "grid"},
        )
        assert rejected.status == "failed"
        assert rejected.error == "symbol_exists"
        assert "已存在" in str(rejected.result_json)
        async with session_factory() as session:
            assert await session.get(StrategyConfig, BTC) is not None
            assert await session.get(RiskLimitsRow, BTC) is None
            assert await session.get(PairStatus, BTC) is None
        assert BTC not in engine.pairs
    finally:
        await engine.shutdown()


async def test_recovered_pair_clears_stale_unavailable_reconcile_state(
    seeded, session_factory, tmp_path: Path
) -> None:
    adapter = FakeAdapter()
    await _seed_btc(session_factory)
    engine = await _start_engine(adapter, session_factory, tmp_path, tickers=[_usdgo_event()])
    try:
        await _wait_until(lambda: engine.latest_price(SYMBOL) == D("1.0008"))
        assert engine.pair_runtime(BTC) is None

        # A retry that still fails keeps the pair in the unavailable state.
        await engine._retry_unavailable_pairs()
        assert engine._pair_reconcile[BTC][0] == "unavailable"
        await engine._heartbeat_once()
        stale = await _pair_status(session_factory, BTC)
        assert stale.reconcile_state == "unavailable"

        # Once the exchange knows the symbol, the rebuilt runner must not keep
        # publishing the stale unavailable state until the next reconcile.
        await adapter.add_symbol(BTC, RULES_BTC)
        await engine._retry_unavailable_pairs()
        assert engine.pair_runtime(BTC) is not None
        assert engine._pair_errors.get(BTC) is None
        assert engine._pair_reconcile[BTC] == ("unknown", None)

        await engine._heartbeat_once()
        recovered = await _pair_status(session_factory, BTC)
        assert recovered.reconcile_state == "unknown"
        assert recovered.reconcile_detail is None
    finally:
        await engine.shutdown()


async def test_heartbeat_snapshot_tolerates_pair_added_during_await(
    seeded, session_factory, tmp_path: Path
) -> None:
    adapter = FakeAdapter()
    await adapter.add_symbol(BTC, RULES_BTC)
    engine = await _start_engine(adapter, session_factory, tmp_path, tickers=[_usdgo_event()])
    try:
        await _wait_until(lambda: engine.latest_price(SYMBOL) == D("1.0008"))
        # Drive heartbeats deterministically instead of relying on the loop.
        tasks = list(engine._tasks)
        engine._tasks = []
        for task in tasks:
            task.cancel()
        for task in tasks:
            with suppress(asyncio.CancelledError):
                await task

        runtime = engine.pair_runtime(SYMBOL)
        assert runtime is not None
        entered = asyncio.Event()
        release = asyncio.Event()
        original_active_run = runtime.active_run

        async def slow_active_run() -> Any:
            entered.set()
            await release.wait()
            return await original_active_run()

        runtime.active_run = slow_active_run  # type: ignore[method-assign]
        heartbeat = asyncio.create_task(engine._heartbeat_once())
        try:
            await asyncio.wait_for(entered.wait(), timeout=5)
            now = _utcnow()
            async with session_factory() as session:
                session.add(
                    StrategyConfig(
                        symbol=BTC,
                        strategy_type="grid",
                        params_json=None,
                        created_at=now,
                        updated_at=now,
                    )
                )
                await session.commit()
            runner = await engine.refresh_pair_runner(BTC)
            assert runner is not None
            assert BTC in engine.pairs
        finally:
            release.set()
        await asyncio.wait_for(heartbeat, timeout=5)

        async with session_factory() as session:
            usdgo_status = await session.get(PairStatus, SYMBOL)
            btc_status = await session.get(PairStatus, BTC)
            engine_status = await session.get(EngineStatus, 1)
        assert usdgo_status is not None and usdgo_status.updated_at is not None
        assert engine_status is not None and engine_status.heartbeat_at is not None
        # The in-flight heartbeat uses its start-of-tick snapshot; the pair
        # added during the await is picked up by the next heartbeat.
        assert btc_status is None

        await engine._heartbeat_once()
        async with session_factory() as session:
            btc_status = await session.get(PairStatus, BTC)
        assert btc_status is not None
        assert btc_status.mode == "paper"
        assert btc_status.reconcile_state == "unknown"
    finally:
        await engine.shutdown()


async def test_risk_limits_and_usage_are_isolated_per_pair(session_factory) -> None:
    async with session_factory() as session:
        await ensure_defaults(session)
        session.add(
            RiskLimitsRow(
                symbol=BTC,
                per_order_cap=D("100"),
                exposure_cap=D("100"),
                buy_cumulative_cap=D("1000"),
                window_hours=12,
            )
        )
        session.add(Balance(mode="paper", asset="USDGO", available=D("0"), frozen=D("0")))
        session.add(Balance(mode="paper", asset="BTC", available=D("0"), frozen=D("0")))
        for order_id, symbol, price in (
            ("btc-1", BTC, D("59900")),
            ("btc-2", BTC, D("59800")),
            ("btc-3", BTC, D("59700")),
            ("usdgo-1", SYMBOL, D("1.0007")),
        ):
            session.add(
                Order(
                    id=order_id,
                    run_id=None,
                    mode="paper",
                    client_oid=f"cid-{order_id}",
                    symbol=symbol,
                    side="buy",
                    order_type="limit",
                    price=price,
                    quantity=D("1"),
                    quote_amount=D("50") if symbol == BTC else D("25"),
                    status="submitting",
                    purpose="test",
                )
            )
        await session.commit()

    risk = RiskManager(session_factory)
    async with session_factory() as session:
        usdgo_limits = await risk.get_limits(session, SYMBOL)
        btc_limits = await risk.get_limits(session, BTC)
    assert (usdgo_limits.per_order_cap, usdgo_limits.exposure_cap, usdgo_limits.window_hours) == (
        D("30"),
        D("100"),
        24,
    )
    assert (btc_limits.per_order_cap, btc_limits.exposure_cap, btc_limits.window_hours) == (
        D("100"),
        D("100"),
        12,
    )

    async with session_factory() as session:
        assert (
            await risk.check_and_reserve(
                session,
                order_id="btc-1",
                mode="paper",
                symbol=BTC,
                notional=D("50"),
                reference_price=D("60000"),
            )
            is None
        )
        assert (
            await risk.check_and_reserve(
                session,
                order_id="btc-2",
                mode="paper",
                symbol=BTC,
                notional=D("50"),
                reference_price=D("60000"),
            )
            is None
        )
        await session.commit()

    async with session_factory() as session:
        btc_usage = await risk.usage(session, mode="paper", symbol=BTC, reference_price=D("60000"))
        usdgo_usage = await risk.usage(
            session, mode="paper", symbol=SYMBOL, reference_price=D("1.0008")
        )
    assert btc_usage.exposure_used == D("100")
    assert btc_usage.window_used == D("100")
    assert usdgo_usage.exposure_used == D("0")
    assert usdgo_usage.window_used == D("0")

    # BTC is at its exposure cap; a further BTC buy is rejected, while USDGO can still buy.
    async with session_factory() as session:
        btc_rejection = await risk.check_and_reserve(
            session,
            order_id="btc-3",
            mode="paper",
            symbol=BTC,
            notional=D("50"),
            reference_price=D("60000"),
        )
        assert btc_rejection is not None
        assert btc_rejection.code == "risk_exposure_cap"
        assert (
            await risk.check_and_reserve(
                session,
                order_id="usdgo-1",
                mode="paper",
                symbol=SYMBOL,
                notional=D("25"),
                reference_price=D("1.0008"),
            )
            is None
        )
        await session.commit()
    async with session_factory() as session:
        usdgo_usage = await risk.usage(
            session, mode="paper", symbol=SYMBOL, reference_price=D("1.0008")
        )
        btc_usage = await risk.usage(session, mode="paper", symbol=BTC, reference_price=D("60000"))
    assert usdgo_usage.exposure_used == D("25")
    assert btc_usage.exposure_used == D("100")

    # Updating one pair's limits never freezes below its usage nor touches the other pair.
    rejected_update = await risk.update_limits(
        RiskLimits(
            per_order_cap=D("100"),
            exposure_cap=D("50"),
            buy_cumulative_cap=D("1000"),
            window_hours=12,
        ),
        symbol=BTC,
        reference_price=D("60000"),
    )
    assert rejected_update.ok is False
    assert rejected_update.rejection is not None
    assert rejected_update.rejection.code == "limit_below_usage"
    accepted_update = await risk.update_limits(
        RiskLimits(
            per_order_cap=D("120"),
            exposure_cap=D("200"),
            buy_cumulative_cap=D("1200"),
            window_hours=6,
        ),
        symbol=BTC,
        reference_price=D("60000"),
    )
    assert accepted_update.ok is True
    async with session_factory() as session:
        btc_row = await session.get(RiskLimitsRow, BTC)
        usdgo_row = await session.get(RiskLimitsRow, SYMBOL)
    assert btc_row is not None and usdgo_row is not None
    assert (btc_row.per_order_cap, btc_row.exposure_cap, btc_row.buy_cumulative_cap) == (
        D("120"),
        D("200"),
        D("1200"),
    )
    assert btc_row.window_hours == 6
    assert (usdgo_row.per_order_cap, usdgo_row.exposure_cap, usdgo_row.window_hours) == (
        D("30"),
        D("100"),
        24,
    )


async def _position_qty(session_factory, symbol: str) -> Decimal:
    async with session_factory() as session:
        row = await session.get(PositionState, ("paper", symbol))
    return D(row.robot_qty) if row is not None else D("0")


async def _engine_status_row(session_factory) -> EngineStatus:
    async with session_factory() as session:
        row = await session.get(EngineStatus, 1)
    assert row is not None
    return row


async def test_private_fill_updates_only_its_pair_position(
    seeded, session_factory, tmp_path: Path
) -> None:
    await _seed_btc(session_factory)
    adapter = FakeAdapter()
    await adapter.add_symbol(BTC, RULES_BTC)
    engine = await _start_engine(
        adapter, session_factory, tmp_path, tickers=[_usdgo_event(), _btc_event()]
    )
    try:
        await _wait_until(lambda: engine.latest_price(SYMBOL) == D("1.0008"))
        await _wait_until(lambda: engine.latest_price(BTC) == D("60000"))
        usdgo_run = _command_payload(
            await _run_command(
                session_factory, engine.consumer, "start_strategy", {"symbol": SYMBOL}
            )
        )["run_id"]
        btc_run = _command_payload(
            await _run_command(session_factory, engine.consumer, "start_strategy", {"symbol": BTC})
        )["run_id"]
        usdgo_buy = next(
            o for o in await _orders(session_factory, usdgo_run) if o.purpose == "grid_buy:1.0007"
        )
        btc_buy = next(
            o for o in await _orders(session_factory, btc_run) if o.purpose == "grid_buy:59900.0"
        )

        # A private fill for USDGO/USDT must only move USDGO/USDT's position.
        await adapter.fill_order(usdgo_buy.client_oid, update_balance=True)
        await _wait_until(lambda: _position_qty(session_factory, SYMBOL))
        assert await _position_qty(session_factory, SYMBOL) == D(usdgo_buy.quantity)
        assert await _position_qty(session_factory, BTC) == D("0")
        btc_orders = await _orders(session_factory, btc_run)
        assert all(o.purpose.startswith("grid_buy:") for o in btc_orders)

        # The reverse direction too: a BTC fill leaves USDGO/USDT untouched.
        usdgo_before = await _position_qty(session_factory, SYMBOL)
        await adapter.fill_order(btc_buy.client_oid, update_balance=True)
        await _wait_until(lambda: _position_qty(session_factory, BTC))
        assert await _position_qty(session_factory, BTC) == D(btc_buy.quantity)
        assert await _position_qty(session_factory, SYMBOL) == usdgo_before
        assert (await _run_row(session_factory, usdgo_run)).status == "running"
        assert (await _run_row(session_factory, btc_run)).status == "running"
    finally:
        await engine.shutdown()


async def test_reconcile_failure_is_isolated_to_one_pair(
    seeded, session_factory, tmp_path: Path
) -> None:
    await _seed_btc(session_factory)
    adapter = FakeAdapter()
    await adapter.add_symbol(BTC, RULES_BTC)
    engine = await _start_engine(
        adapter, session_factory, tmp_path, tickers=[_usdgo_event(), _btc_event()]
    )
    try:
        await _wait_until(lambda: engine.latest_price(SYMBOL) == D("1.0008"))
        await _wait_until(lambda: engine.latest_price(BTC) == D("60000"))
        usdgo_run = _command_payload(
            await _run_command(
                session_factory, engine.consumer, "start_strategy", {"symbol": SYMBOL}
            )
        )["run_id"]
        btc_run = _command_payload(
            await _run_command(session_factory, engine.consumer, "start_strategy", {"symbol": BTC})
        )["run_id"]

        original_open_orders = adapter.open_orders

        async def failing_open_orders(symbol: str | None = None):
            if symbol == BTC:
                raise RuntimeError("btc reconcile down")
            return await original_open_orders(symbol)

        adapter.open_orders = failing_open_orders  # type: ignore[method-assign]
        assert await engine._reconcile_now("manual") is False

        btc_status = await _pair_status(session_factory, BTC)
        usdgo_status = await _pair_status(session_factory, SYMBOL)
        assert btc_status.reconcile_state == "failed"
        assert "btc reconcile down" in (btc_status.reconcile_detail or "")
        assert usdgo_status.reconcile_state == "ok"
        assert usdgo_status.reconcile_detail is None
        engine_status = await _engine_status_row(session_factory)
        assert engine_status.reconcile_state == "degraded"

        btc_row = await _run_row(session_factory, btc_run)
        assert btc_row.status == "needs_attention"
        assert btc_row.status_reason == "reconcile_failed"
        assert (await _run_row(session_factory, usdgo_run)).status == "running"

        # The healthy pair keeps operating: a USDGO fill still produces its sell order
        # and the BTC pair's orders are not touched.
        usdgo_buy = next(
            o for o in await _orders(session_factory, usdgo_run) if o.purpose == "grid_buy:1.0007"
        )
        await adapter.fill_order(usdgo_buy.client_oid, update_balance=True)
        await _wait_until(lambda: _has_purpose(session_factory, usdgo_run, "grid_sell:1.0007"))
        btc_orders = await _orders(session_factory, btc_run)
        assert len(btc_orders) == 4
        assert {o.status for o in btc_orders} == {OrderStatus.OPEN.value}

        # Once the failing adapter call recovers, both pairs reconcile cleanly again.
        adapter.open_orders = original_open_orders  # type: ignore[method-assign]
        assert await engine._reconcile_now("manual") is True
        assert (await _pair_status(session_factory, BTC)).reconcile_state == "ok"
        assert (await _pair_status(session_factory, SYMBOL)).reconcile_state == "ok"
        assert (await _engine_status_row(session_factory)).reconcile_state == "ok"
    finally:
        await engine.shutdown()


async def _has_purpose(session_factory, run_id: str, purpose: str) -> bool:
    return any(o.purpose == purpose for o in await _orders(session_factory, run_id))
