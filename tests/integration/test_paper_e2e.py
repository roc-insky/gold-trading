"""Integration tests: paper end-to-end grid flow and mode isolation."""

from __future__ import annotations

import asyncio
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import pytest
from sqlalchemy import select

from gridbot.config import Settings
from gridbot.db.defaults import ensure_defaults
from gridbot.db.models import Fill, Order, PositionState, Reservation
from gridbot.domain.types import (
    MarketEvent,
    Mode,
    OrderBook,
    OrderStatus,
    SymbolRules,
    Ticker,
)
from gridbot.engine.app import Engine
from gridbot.execution.paper import PaperAdapter
from gridbot.risk import RiskManager
from gridbot.strategy.grid import GridParams
from tests.support.fake_market import make_orderbook, make_rules, make_ticker

D = Decimal
SYMBOL = "USDGO/USDT"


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


def _ticker_event(last: str, *, bid: str, ask: str) -> MarketEvent:
    return MarketEvent(
        kind="ticker",
        symbol=SYMBOL,
        ticker=make_ticker(SYMBOL, last=last, bid=bid, ask=ask),
    )


class BroadcastMarket:
    """Public market source that fans out every event to all subscribers."""

    def __init__(self) -> None:
        self._rules: SymbolRules = make_rules(SYMBOL)
        self._ticker: Ticker = make_ticker(SYMBOL, last="1.0008", bid="1.0007", ask="1.0009")
        self._orderbook: OrderBook = make_orderbook(SYMBOL, bid="1.0007", ask="1.0009")
        self._subscribers: list[asyncio.Queue[MarketEvent | None]] = []

    @property
    def subscriber_count(self) -> int:
        return len(self._subscribers)

    async def push(self, event: MarketEvent) -> None:
        if event.ticker is not None:
            self._ticker = event.ticker
        if event.orderbook is not None:
            self._orderbook = event.orderbook
        for queue in list(self._subscribers):
            queue.put_nowait(event)

    async def close(self) -> None:
        for queue in list(self._subscribers):
            queue.put_nowait(None)

    async def symbol_rules(self, symbol: str) -> SymbolRules:
        return self._rules

    async def ticker(self, symbol: str) -> Ticker:
        return self._ticker

    async def orderbook(self, symbol: str, depth: int = 5) -> OrderBook:
        book = self._orderbook
        return OrderBook(
            symbol=symbol,
            bids=book.bids[:depth],
            asks=book.asks[:depth],
            ts=book.ts,
        )

    async def market_stream(
        self, symbol: str, channels: Sequence[str]
    ) -> AsyncIterator[MarketEvent]:
        queue: asyncio.Queue[MarketEvent | None] = asyncio.Queue()
        self._subscribers.append(queue)
        try:
            while True:
                event = await queue.get()
                if event is None:
                    return
                if event.symbol != symbol:
                    continue
                yield event
        finally:
            self._subscribers.remove(queue)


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


async def _orders(session_factory, run_id: str) -> list[Order]:
    async with session_factory() as session:
        stmt = select(Order).where(Order.run_id == run_id).order_by(Order.created_at)
        return list((await session.execute(stmt)).scalars())


async def _fills(session_factory, run_id: str) -> list[Fill]:
    async with session_factory() as session:
        order_ids = select(Order.id).where(Order.run_id == run_id)
        stmt = select(Fill).where(Fill.order_id.in_(order_ids)).order_by(Fill.filled_at)
        return list((await session.execute(stmt)).scalars())


@pytest.fixture
async def seeded(session_factory) -> None:
    async with session_factory() as session:
        await ensure_defaults(session)
        await session.commit()


async def test_paper_e2e_strategy_to_reconcile(session_factory, seeded) -> None:
    market = BroadcastMarket()
    adapter = PaperAdapter(
        session_factory,
        market,
        symbol=SYMBOL,
        initial_usdt=D("100"),
        initial_usdgo=D("0"),
    )
    engine = Engine(_settings(), adapter=adapter, session_factory=session_factory)
    await engine.start()
    try:
        # PaperAdapter's matching loop and the engine market gateway each subscribe.
        await _wait_until(lambda: market.subscriber_count >= 2)
        await market.push(_ticker_event("1.0008", bid="1.0007", ask="1.0009"))
        await _wait_until(lambda: engine.latest_price() == D("1.0008"))
        assert engine.runtime is not None

        run_id = await engine.runtime.start(GridParams.default(), Mode.PAPER, SYMBOL)

        async def four_open_buys() -> bool:
            rows = await _orders(session_factory, run_id)
            return len(rows) == 4 and all(r.status == OrderStatus.OPEN.value for r in rows)

        await _wait_until(four_open_buys)
        rows = await _orders(session_factory, run_id)
        assert {r.purpose for r in rows} == {
            "grid_buy:1.0007",
            "grid_buy:1.0006",
            "grid_buy:1.0005",
            "grid_buy:1.0004",
        }, [(r.purpose, str(r.price), r.status) for r in rows]

        # Ask drops to 1.0007: the 1.0007 buy fills and a sell at 1.0009 appears.
        await market.push(_ticker_event("1.0007", bid="1.0006", ask="1.0007"))

        async def sell_placed() -> bool:
            rows = await _orders(session_factory, run_id)
            return any(
                r.purpose == "grid_sell:1.0007" and r.status == OrderStatus.OPEN.value for r in rows
            )

        await _wait_until(sell_placed)
        rows = await _orders(session_factory, run_id)
        sell = next(r for r in rows if r.purpose == "grid_sell:1.0007")
        assert sell.price == D("1.0009")
        assert sell.quantity == D("24.9825")

        # Bid rises to 1.0009: the sell fills and the buy is re-armed at 1.0007.
        await market.push(_ticker_event("1.0009", bid="1.0009", ask="1.0010"))

        async def buy_rearmed() -> bool:
            rows = await _orders(session_factory, run_id)
            active = [
                r
                for r in rows
                if r.purpose == "grid_buy:1.0007" and r.status == OrderStatus.OPEN.value
            ]
            return bool(active) and len(await _fills(session_factory, run_id)) == 2

        await _wait_until(buy_rearmed)

        fills = await _fills(session_factory, run_id)
        assert len(fills) == 2
        assert fills[0].side == "buy"
        assert fills[0].price == D("1.0007")
        assert fills[1].side == "sell"
        assert fills[1].price == D("1.0009")

        async with session_factory() as session:
            position = await session.get(PositionState, (Mode.PAPER.value, SYMBOL))
        assert position is not None
        assert position.robot_qty == D("0")
        assert position.robot_cost == D("0")

        rows = await _orders(session_factory, run_id)
        open_rows = [r for r in rows if r.status == OrderStatus.OPEN.value]
        assert sorted(r.purpose for r in open_rows) == sorted(
            [
                "grid_buy:1.0007",
                "grid_buy:1.0006",
                "grid_buy:1.0005",
                "grid_buy:1.0004",
            ]
        )
        assert len(rows) == 6

        result = await engine.reconciler.reconcile(mode=Mode.PAPER, symbol=SYMBOL)
        assert result.ok is True
        assert result.warnings == ()
        assert result.fills_added == 0

        risk = RiskManager(session_factory)
        async with session_factory() as session:
            usage = await risk.usage(
                session,
                mode=Mode.PAPER,
                symbol=SYMBOL,
                reference_price=D("1.0009"),
            )
        expected_reserved = sum(
            (r.price * r.quantity for r in open_rows if r.side == "buy"),
            D("0"),
        )
        assert usage.active_buy_reserved == expected_reserved
        assert usage.exposure_used <= D("100")
        assert usage.window_used <= D("300")
        assert usage.exposure_used == (
            usage.robot_cost + usage.external_value + usage.active_buy_reserved
        )
        assert usage.window_used == usage.window_filled + usage.window_reserved
    finally:
        await engine.shutdown()
        await adapter.close()
        await market.close()


async def test_paper_mode_isolated_from_live_state(session_factory, seeded) -> None:
    now = datetime.now(UTC)
    async with session_factory() as session:
        session.add(
            Order(
                id="live-order-1",
                mode=Mode.LIVE.value,
                client_oid="gbot-live-order-1",
                symbol=SYMBOL,
                side="buy",
                order_type="limit",
                price=D("1.0008"),
                quantity=D("24.98"),
                quote_amount=D("25"),
                status="open",
                purpose="manual",
                created_at=now,
                updated_at=now,
            )
        )
        await session.flush()
        session.add(
            Reservation(
                order_id="live-order-1",
                mode=Mode.LIVE.value,
                amount=D("25"),
                consumed_amount=D("0"),
                state="active",
                created_at=now,
            )
        )
        session.add(
            PositionState(
                mode=Mode.LIVE.value,
                symbol=SYMBOL,
                robot_qty=D("10"),
                robot_cost=D("10.008"),
            )
        )
        await session.commit()

    risk = RiskManager(session_factory)
    async with session_factory() as session:
        paper = await risk.usage(
            session,
            mode=Mode.PAPER,
            symbol=SYMBOL,
            reference_price=D("1.0008"),
            now=now,
        )
        live = await risk.usage(
            session,
            mode=Mode.LIVE,
            symbol=SYMBOL,
            reference_price=D("1.0008"),
            now=now,
        )

    assert paper.active_buy_reserved == D("0")
    assert paper.window_used == D("0")
    assert paper.exposure_used == D("0")
    assert paper.robot_cost == D("0")

    assert live.active_buy_reserved == D("25")
    assert live.robot_cost == D("10.008")
    assert live.exposure_used == D("35.008")
    assert live.window_used == D("25")
