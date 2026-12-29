"""Integration tests: engine restart recovery preserves orders, reservations and resumes."""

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
from gridbot.db.defaults import ensure_defaults
from gridbot.db.models import EngineStatus, Order, Reservation, StrategyRun
from gridbot.domain.types import (
    MarketEvent,
    Mode,
    OrderStatus,
    OrderType,
    PlaceOrderRequest,
    Side,
    Ticker,
)
from gridbot.engine.app import Engine
from gridbot.risk import RiskManager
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


async def _orders(session_factory, run_id: str | None = None) -> list[Order]:
    async with session_factory() as session:
        stmt = select(Order).order_by(Order.created_at, Order.client_oid)
        if run_id is not None:
            stmt = stmt.where(Order.run_id == run_id)
        return list((await session.execute(stmt)).scalars())


async def _reservations(session_factory) -> list[Reservation]:
    async with session_factory() as session:
        stmt = select(Reservation).order_by(Reservation.created_at)
        return list((await session.execute(stmt)).scalars())


async def _engine_status(session_factory) -> EngineStatus:
    async with session_factory() as session:
        row = await session.get(EngineStatus, 1)
    assert row is not None
    return row


async def _risk_usage(session_factory, mode: str):
    risk = RiskManager(session_factory)
    async with session_factory() as session:
        return await risk.usage(
            session,
            mode=mode,
            symbol=SYMBOL,
            reference_price=D("1.0008"),
        )


@pytest.fixture
async def seeded(session_factory) -> None:
    async with session_factory() as session:
        await ensure_defaults(session)
        await session.commit()


async def test_restart_preserves_orders_reservations_and_auto_resumes(
    session_factory, seeded
) -> None:
    adapter = FakeAdapter()
    engine1 = Engine(_settings(), adapter=adapter, session_factory=session_factory)
    await engine1.start()
    try:
        adapter.push_market(MarketEvent(kind="ticker", symbol=SYMBOL, ticker=_ticker()))
        await _wait_until(lambda: engine1.latest_price() == D("1.0008"))
        assert engine1.runtime is not None
        run_id = await engine1.runtime.start(GridParams.default(), Mode.PAPER, SYMBOL)

        orders = await _orders(session_factory, run_id)
        assert len(orders) == 4
        buy_first = next(o for o in orders if o.purpose == "grid_buy:1.0007")
        buy_second = next(o for o in orders if o.purpose == "grid_buy:1.0006")

        await adapter.fill_order(buy_first.client_oid, update_balance=True)

        async def sell_placed() -> bool:
            rows = await _orders(session_factory, run_id)
            return any(
                o.purpose == "grid_sell:1.0007" and o.status == OrderStatus.OPEN.value for o in rows
            )

        await _wait_until(sell_placed)
    finally:
        await engine1.shutdown()

    # Fill happens while the engine is down: only the exchange knows about it.
    # The restarted engine must backfill the fill and re-place the missing sell.
    await adapter.fill_order(buy_second.client_oid, update_balance=True)

    engine2 = Engine(_settings(), adapter=adapter, session_factory=session_factory)
    await engine2.start()
    try:
        adapter.push_market(MarketEvent(kind="ticker", symbol=SYMBOL, ticker=_ticker()))

        async def resumed() -> bool:
            rows = await _orders(session_factory, run_id)
            return any(
                o.purpose == "grid_sell:1.0006" and o.status == OrderStatus.OPEN.value for o in rows
            )

        await _wait_until(resumed)
        status = await _engine_status(session_factory)
        assert status.reconcile_state == "ok", status.reconcile_detail

        async with session_factory() as session:
            run = await session.get(StrategyRun, run_id)
        assert run is not None
        assert run.status == "running"

        rows = await _orders(session_factory, run_id)
        client_oids = [o.client_oid for o in rows]
        assert len(client_oids) == len(set(client_oids))
        by_purpose = {o.purpose: o for o in rows}
        assert sorted(by_purpose) == sorted(
            [
                "grid_buy:1.0007",
                "grid_buy:1.0006",
                "grid_buy:1.0005",
                "grid_buy:1.0004",
                "grid_sell:1.0007",
                "grid_sell:1.0006",
            ]
        )
        assert by_purpose["grid_buy:1.0007"].status == OrderStatus.FILLED.value
        assert by_purpose["grid_buy:1.0006"].status == OrderStatus.FILLED.value
        assert by_purpose["grid_buy:1.0005"].status == OrderStatus.OPEN.value
        assert by_purpose["grid_buy:1.0004"].status == OrderStatus.OPEN.value
        assert by_purpose["grid_sell:1.0007"].status == OrderStatus.OPEN.value
        assert by_purpose["grid_sell:1.0006"].status == OrderStatus.OPEN.value
        assert by_purpose["grid_sell:1.0006"].price == D("1.0008")

        adapter_open = {order.client_oid for order in await adapter.open_orders(SYMBOL)}
        db_open = {o.client_oid for o in rows if o.status == OrderStatus.OPEN.value}
        assert adapter_open == db_open

        reservations = await _reservations(session_factory)
        assert {r.order_id: r.state for r in reservations} == {
            by_purpose["grid_buy:1.0007"].id: "consumed",
            by_purpose["grid_buy:1.0006"].id: "consumed",
            by_purpose["grid_buy:1.0005"].id: "active",
            by_purpose["grid_buy:1.0004"].id: "active",
        }

        # A further reconcile is idempotent and does not duplicate orders or fills.
        result = await engine2.reconciler.reconcile(mode=Mode.PAPER, symbol=SYMBOL)
        assert result.ok is True
        assert result.warnings == ()
        assert len(await _orders(session_factory, run_id)) == 6
        assert len(await adapter.open_orders(SYMBOL)) == 4
    finally:
        await engine2.shutdown()


async def test_restart_with_unknown_order_recovers_by_client_oid(session_factory, seeded) -> None:
    adapter = FakeAdapter()
    ack = await adapter.place_order(
        PlaceOrderRequest(
            order_id="legacy-order-1",
            client_oid="gbot-unknown-order-1",
            symbol=SYMBOL,
            side=Side.BUY,
            order_type=OrderType.LIMIT,
            quantity=D("24.9825"),
            price=D("1.0007"),
        )
    )
    now = _utcnow()
    async with session_factory() as session:
        session.add(
            Order(
                id="local-unknown-1",
                mode=Mode.PAPER.value,
                client_oid="gbot-unknown-order-1",
                symbol=SYMBOL,
                side=Side.BUY.value,
                order_type=OrderType.LIMIT.value,
                price=D("1.0007"),
                quantity=D("24.9825"),
                quote_amount=D("25"),
                status=OrderStatus.UNKNOWN.value,
                purpose="grid_buy:1.0007",
                created_at=now,
                updated_at=now,
            )
        )
        await session.flush()
        session.add(
            Reservation(
                order_id="local-unknown-1",
                mode=Mode.PAPER.value,
                amount=D("25"),
                consumed_amount=D("0"),
                state="active",
                created_at=now,
            )
        )
        await session.commit()

    engine = Engine(_settings(), adapter=adapter, session_factory=session_factory)
    await engine.start()
    try:

        async def recovered() -> bool:
            async with session_factory() as session:
                row = await session.get(Order, "local-unknown-1")
            return row is not None and row.status == OrderStatus.OPEN.value

        await _wait_until(recovered)

        async with session_factory() as session:
            row = await session.get(Order, "local-unknown-1")
            reservation = await session.scalar(
                select(Reservation).where(Reservation.order_id == "local-unknown-1")
            )
        assert row is not None
        assert row.exchange_order_id == ack.exchange_order_id
        assert reservation is not None
        assert reservation.state == "active"

        status = await _engine_status(session_factory)
        assert status.reconcile_state == "ok", status.reconcile_detail

        usage = await _risk_usage(session_factory, Mode.PAPER.value)
        assert usage.active_buy_reserved == D("25")
        assert usage.exposure_used == D("25")
    finally:
        await engine.shutdown()
