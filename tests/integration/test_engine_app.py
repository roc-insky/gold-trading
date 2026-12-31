"""Integration tests for the engine process wiring (gateways, heartbeat, recovery)."""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import suppress
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import select

from gridbot.config import Settings
from gridbot.db.defaults import ensure_defaults
from gridbot.db.models import (
    EngineStatus,
    Fill,
    Order,
    PairStatus,
    RiskLimitsRow,
    StrategyRun,
    SystemLog,
)
from gridbot.domain.types import (
    MarketEvent,
    Mode,
    OrderStatus,
    PrivateEvent,
    RunStatus,
    Side,
    SymbolRules,
    Ticker,
)
from gridbot.engine.app import Engine
from gridbot.engine.runtime import StrategyRuntime
from gridbot.execution.orders import OrderManager
from gridbot.execution.protocol import ExchangeRejected, ExchangeTransportError
from gridbot.resolver import IntentResolver
from gridbot.risk import RiskManager
from gridbot.strategy.grid import GridParams, GridStrategy
from tests.support.fake_adapter import FakeAdapter

D = Decimal
SYMBOL = "USDGO/USDT"

RULES = SymbolRules(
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
        unknown_order_grace_s=60,
    )


def _ticker(last: str = "1.0008", bid: str = "1.0007", ask: str = "1.0009") -> Ticker:
    return Ticker(
        symbol=SYMBOL,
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


async def _engine_status(session_factory) -> EngineStatus:
    async with session_factory() as session:
        row = await session.get(EngineStatus, 1)
    assert row is not None
    return row


async def _orders(session_factory, run_id: str | None = None) -> list[Order]:
    async with session_factory() as session:
        stmt = select(Order).order_by(Order.created_at, Order.client_oid)
        if run_id is not None:
            stmt = stmt.where(Order.run_id == run_id)
        return list((await session.execute(stmt)).scalars())


async def _fills(session_factory, run_id: str | None = None) -> list[Fill]:
    async with session_factory() as session:
        stmt = select(Fill).order_by(Fill.filled_at)
        if run_id is not None:
            order_ids = select(Order.id).where(Order.run_id == run_id)
            stmt = stmt.where(Fill.order_id.in_(order_ids))
        return list((await session.execute(stmt)).scalars())


async def test_failed_switch_mode_rolls_back_to_previous_mode(seeded, session_factory, monkeypatch):
    engine = Engine(_settings(), adapter=FakeAdapter(), session_factory=session_factory)
    await engine.start()
    try:

        async def fake_creds():
            return {"api_key": "k", "secret": "s", "passphrase": "p"}

        builds: list[Mode] = []

        async def fake_build(symbols=None):
            builds.append(engine.mode)
            if engine.mode is Mode.LIVE:
                raise ExchangeRejected("40009", "sign signature error")
            return FakeAdapter()

        monkeypatch.setattr(engine, "_load_credentials", fake_creds)
        monkeypatch.setattr(engine, "_build_adapter", fake_build)

        with pytest.raises(ExchangeRejected):
            await engine.switch_mode(Mode.LIVE)

        assert engine.mode is Mode.PAPER
        assert builds == [Mode.LIVE, Mode.PAPER]
        assert (await _engine_status(session_factory)).mode == Mode.PAPER.value
        assert engine.adapter is not None
        assert engine.market_gateway is not None
        assert engine.private_gateway is not None
    finally:
        await engine.shutdown()


async def test_engine_paper_adapter_uses_settings_fee_rate(session_factory) -> None:
    engine = Engine(_settings(), adapter=None, session_factory=session_factory)
    adapter = await engine._build_adapter(["USDGO/USDT"])
    try:
        rates = await adapter.fee_rates("USDGO/USDT")
        assert (rates.maker, rates.taker) == (Decimal("0.001"), Decimal("0.001"))
    finally:
        await adapter.close()

    zero_settings = _settings().model_copy(update={"paper_fee_rate": Decimal("0")})
    zero_engine = Engine(zero_settings, adapter=None, session_factory=session_factory)
    zero_adapter = await zero_engine._build_adapter(["USDGO/USDT"])
    try:
        rates = await zero_adapter.fee_rates("USDGO/USDT")
        assert (rates.maker, rates.taker) == (Decimal("0"), Decimal("0"))
    finally:
        await zero_adapter.close()


@pytest.fixture
async def seeded(session_factory) -> None:
    async with session_factory() as session:
        await ensure_defaults(session)
        await session.commit()


class FlakyPrivateAdapter:
    """Proxy around FakeAdapter whose private stream can be dropped on demand."""

    def __init__(self, inner: FakeAdapter, *, fail_after_drop: bool = False) -> None:
        self._inner = inner
        self._drop = asyncio.Event()
        self._fail_after_drop = fail_after_drop
        self.fail_permanently = False
        self.private_connections = 0

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)

    def drop_private(self) -> None:
        self._drop.set()

    async def start(self) -> None:
        await self._inner.start()

    async def close(self) -> None:
        await self._inner.close()

    async def private_stream(self) -> AsyncIterator[PrivateEvent]:
        self.private_connections += 1
        if self.fail_permanently:
            raise ExchangeTransportError("private stream permanently down")
        iterator = self._inner.private_stream().__aiter__()
        pending: asyncio.Future[PrivateEvent] | None = None
        drop_waiter = asyncio.ensure_future(self._drop.wait())
        try:
            while True:
                pending = asyncio.ensure_future(iterator.__anext__())
                await asyncio.wait({pending, drop_waiter}, return_when=asyncio.FIRST_COMPLETED)
                if drop_waiter.done():
                    self._drop.clear()
                    if self._fail_after_drop:
                        self.fail_permanently = True
                    pending.cancel()
                    with suppress(asyncio.CancelledError):
                        await pending
                    raise ExchangeTransportError("private stream dropped")
                try:
                    event = pending.result()
                except StopAsyncIteration:
                    return
                yield event
        finally:
            if pending is not None and not pending.done():
                pending.cancel()
                with suppress(asyncio.CancelledError):
                    await pending
            if not drop_waiter.done():
                drop_waiter.cancel()
                with suppress(asyncio.CancelledError):
                    await drop_waiter
            await iterator.aclose()


async def _discard_queued_private(adapter: FakeAdapter) -> None:
    stream = adapter.private_stream()
    try:
        event = await stream.__anext__()
        assert event.kind == "fill"
    finally:
        await stream.aclose()


async def _heartbeat_present(session_factory) -> bool:
    status = await _engine_status(session_factory)
    return status.heartbeat_at is not None


async def _engine_started_logged(session_factory) -> bool:
    async with session_factory() as session:
        row = (
            (
                await session.execute(
                    select(SystemLog).where(
                        SystemLog.source == "engine",
                        SystemLog.message == "engine_started",
                    )
                )
            )
            .scalars()
            .first()
        )
    return row is not None


async def test_start_heartbeat_and_status(session_factory, seeded) -> None:
    adapter = FakeAdapter()
    adapter.push_market(MarketEvent(kind="ticker", symbol=SYMBOL, ticker=_ticker()))
    engine = Engine(_settings(), adapter=adapter, session_factory=session_factory)

    await engine.start()
    try:
        # The private stream is only considered connected once it yields an item.
        adapter.push_private(PrivateEvent(kind="balance", balances=()))
        await _wait_until(lambda: engine.latest_price() == D("1.0008"))
        await _wait_until(lambda: _engine_started_logged(session_factory))

        async def heartbeat_ready() -> bool:
            status = await _engine_status(session_factory)
            async with session_factory() as session:
                pair_status = await session.get(PairStatus, SYMBOL)
            return (
                status.heartbeat_at is not None
                and status.ws_private_state == "connected"
                and pair_status is not None
                and pair_status.last_price == D("1.0008")
            )

        await _wait_until(heartbeat_ready)
        status = await _engine_status(session_factory)
        async with session_factory() as session:
            pair_status = await session.get(PairStatus, SYMBOL)
        assert pair_status is not None
        assert status.mode == Mode.PAPER.value
        assert status.ws_private_state == "connected"
        assert pair_status.last_price == D("1.0008")
        assert pair_status.last_bid == D("1.0007")
        assert pair_status.active_run_id is None
    finally:
        await engine.shutdown()


async def _has_purpose(session_factory, run_id: str, purpose: str) -> bool:
    orders = await _orders(session_factory, run_id)
    return any(o.purpose == purpose for o in orders)


async def test_private_fill_event_updates_orders_and_runtime(session_factory, seeded) -> None:
    adapter = FakeAdapter()
    engine = Engine(_settings(), adapter=adapter, session_factory=session_factory)
    await engine.start()
    try:
        adapter.push_market(MarketEvent(kind="ticker", symbol=SYMBOL, ticker=_ticker()))
        await _wait_until(lambda: engine.latest_price() == D("1.0008"))
        assert engine.runtime is not None

        run_id = await engine.runtime.start(GridParams.default(), Mode.PAPER, SYMBOL)
        orders = await _orders(session_factory, run_id)
        assert len(orders) == 4
        buy = next(o for o in orders if o.purpose == "grid_buy:1.0007")

        await adapter.fill_order(buy.client_oid, update_balance=True)

        async def sell_open() -> bool:
            async with session_factory() as session:
                row = await session.scalar(
                    select(Order).where(
                        Order.run_id == run_id,
                        Order.purpose == "grid_sell:1.0007",
                        Order.status == OrderStatus.OPEN.value,
                    )
                )
            return row is not None

        await _wait_until(sell_open)
        orders = await _orders(session_factory, run_id)
        filled_buy = next(o for o in orders if o.purpose == "grid_buy:1.0007")
        assert filled_buy.status == OrderStatus.FILLED.value
        sell = next(o for o in orders if o.purpose == "grid_sell:1.0007")
        assert sell.side == Side.SELL.value
        assert sell.status == OrderStatus.OPEN.value
        assert sell.price == D("1.0009")
        fills = await _fills(session_factory, run_id)
        assert len(fills) == 1
        assert fills[0].order_id == buy.id
    finally:
        await engine.shutdown()


async def _order_count(session_factory) -> int:
    return len(await _orders(session_factory))


async def test_market_tick_flows_to_runtime(session_factory, seeded) -> None:
    adapter = FakeAdapter()
    now = _utcnow()
    async with session_factory() as session:
        session.add(
            StrategyRun(
                id="run-market-tick",
                strategy_type="usdgo_anchor_grid",
                symbol=SYMBOL,
                mode=Mode.PAPER.value,
                params_json=GridParams.default().to_dict(),
                status=RunStatus.RUNNING.value,
                created_at=now,
                started_at=now,
                updated_at=now,
            )
        )
        await session.commit()

    engine = Engine(_settings(), adapter=adapter, session_factory=session_factory)
    await engine.start()
    try:
        await asyncio.sleep(0.4)
        assert await _orders(session_factory) == []

        adapter.push_market(MarketEvent(kind="ticker", symbol=SYMBOL, ticker=_ticker()))

        async def has_four() -> bool:
            return await _order_count(session_factory) == 4

        await _wait_until(has_four)
        assert engine.latest_price() == D("1.0008")
        buys = await _orders(session_factory)
        assert {o.purpose for o in buys} == {
            "grid_buy:1.0007",
            "grid_buy:1.0006",
            "grid_buy:1.0005",
            "grid_buy:1.0004",
        }
    finally:
        await engine.shutdown()


async def test_private_disconnect_blocks_new_intents_and_reconnect_reconciles(
    session_factory, seeded
) -> None:
    inner = FakeAdapter()
    adapter = FlakyPrivateAdapter(inner)
    engine = Engine(_settings(), adapter=adapter, session_factory=session_factory)
    await engine.start()
    try:
        inner.push_market(MarketEvent(kind="ticker", symbol=SYMBOL, ticker=_ticker()))
        await _wait_until(lambda: engine.latest_price() == D("1.0008"))
        assert engine.runtime is not None
        run_id = await engine.runtime.start(GridParams.default(), Mode.PAPER, SYMBOL)
        assert len(await _orders(session_factory, run_id)) == 4

        adapter.drop_private()
        await _wait_until(lambda: engine.private_gateway.state == "reconnecting")
        await _wait_until(lambda: engine.runtime._degraded)
        status = await _engine_status(session_factory)
        assert status.ws_private_state == "reconnecting"

        async with session_factory() as session:
            row = await session.get(StrategyRun, run_id)
            assert row is not None
            params = GridParams.default().to_dict()
            params["buy_levels"].append({"price": "1.0003", "quote_amount": "25"})
            row.params_json = params
            limits = await session.get(RiskLimitsRow, "USDGO/USDT")
            assert limits is not None
            limits.exposure_cap = D("200")
            await session.commit()

        marker = _ticker()
        inner.push_market(MarketEvent(kind="ticker", symbol=SYMBOL, ticker=marker))
        await _wait_until(lambda: engine.market_gateway.snapshot().ticker.ts == marker.ts)
        await asyncio.sleep(0.2)
        assert len(await _orders(session_factory, run_id)) == 4

        # The reconnected stream must yield an item before it is trusted.
        inner.push_private(PrivateEvent(kind="balance", balances=()))

        async def recovered() -> bool:
            if engine.private_gateway.state != "connected":
                return False
            if engine.runtime._degraded:
                return False
            return await _has_purpose(session_factory, run_id, "grid_buy:1.0003")

        await _wait_until(recovered, timeout=6.0)
        status = await _engine_status(session_factory)
        assert status.reconcile_state == "ok"
        assert status.ws_private_state == "connected"
        assert adapter.private_connections >= 2
        assert len(await _orders(session_factory, run_id)) == 5
    finally:
        await engine.shutdown()


async def test_persistent_private_failure_keeps_degraded_and_blocks_orders(
    session_factory, seeded
) -> None:
    inner = FakeAdapter()
    adapter = FlakyPrivateAdapter(inner, fail_after_drop=True)
    engine = Engine(_settings(), adapter=adapter, session_factory=session_factory)
    await engine.start()
    try:
        inner.push_private(PrivateEvent(kind="balance", balances=()))
        await _wait_until(lambda: engine.private_gateway.state == "connected")
        inner.push_market(MarketEvent(kind="ticker", symbol=SYMBOL, ticker=_ticker()))
        await _wait_until(lambda: engine.latest_price() == D("1.0008"))
        assert engine.runtime is not None
        run_id = await engine.runtime.start(GridParams.default(), Mode.PAPER, SYMBOL)
        assert len(await _orders(session_factory, run_id)) == 4

        adapter.drop_private()
        await _wait_until(lambda: engine.private_gateway.state == "reconnecting")
        await _wait_until(lambda: engine.runtime._degraded)

        async with session_factory() as session:
            row = await session.get(StrategyRun, run_id)
            assert row is not None
            params = GridParams.default().to_dict()
            params["buy_levels"].append({"price": "1.0003", "quote_amount": "25"})
            row.params_json = params
            limits = await session.get(RiskLimitsRow, "USDGO/USDT")
            assert limits is not None
            limits.exposure_cap = D("200")
            await session.commit()

        marker = _ticker()
        inner.push_market(MarketEvent(kind="ticker", symbol=SYMBOL, ticker=marker))
        await _wait_until(lambda: engine.market_gateway.snapshot().ticker.ts == marker.ts)

        # Several reconnect attempts fail (backoff 1s then 2s); none may
        # clear degraded state or allow new intents while the private stream
        # has not produced any event.
        await _wait_until(lambda: adapter.private_connections >= 3, timeout=6.0)
        assert engine.private_gateway.state == "reconnecting"
        assert engine.runtime._degraded is True
        assert len(await _orders(session_factory, run_id)) == 4
        assert await _has_purpose(session_factory, run_id, "grid_buy:1.0003") is False
    finally:
        await engine.shutdown()


async def test_startup_reconciles_and_resumes_run(session_factory, seeded) -> None:
    adapter = FakeAdapter()
    clock = _utcnow
    risk = RiskManager(session_factory, clock=clock)
    orders = OrderManager(adapter, risk, session_factory, clock=clock)
    resolver = IntentResolver(clock=clock)
    grid = GridStrategy(SYMBOL, RULES.price_tick, RULES.quantity_precision, clock=clock)
    runtime = StrategyRuntime(
        session_factory, adapter, resolver, orders, risk, grid, RULES, clock=clock
    )
    await adapter.start()
    await runtime.refresh_balances(Mode.PAPER)
    await runtime.on_market(_ticker())
    run_id = await runtime.start(GridParams.default(), Mode.PAPER, SYMBOL)
    rows = await _orders(session_factory, run_id)
    assert len(rows) == 4
    buy = next(o for o in rows if o.purpose == "grid_buy:1.0007")

    fill = await adapter.fill_order(buy.client_oid, update_balance=True)
    await _discard_queued_private(adapter)
    await orders.apply_fill(fill, mode=Mode.PAPER)
    assert [o for o in await _orders(session_factory, run_id) if o.side == Side.SELL.value] == []

    engine = Engine(_settings(), adapter=adapter, session_factory=session_factory)
    await engine.start()
    try:
        await _wait_until(lambda: _has_purpose(session_factory, run_id, "grid_sell:1.0007"))
        status = await _engine_status(session_factory)
        assert status.reconcile_state == "ok"
        async with session_factory() as session:
            run = await session.get(StrategyRun, run_id)
        assert run is not None
        assert run.status == RunStatus.RUNNING.value
        rows = await _orders(session_factory, run_id)
        sells = [o for o in rows if o.side == Side.SELL.value]
        assert len(sells) == 1
        assert sells[0].purpose == "grid_sell:1.0007"
        assert sells[0].price == D("1.0009")
        filled_buy = next(o for o in rows if o.purpose == "grid_buy:1.0007")
        assert filled_buy.status == OrderStatus.FILLED.value
        assert len(await _fills(session_factory, run_id)) == 1
    finally:
        await engine.shutdown()
