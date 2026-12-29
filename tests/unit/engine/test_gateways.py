"""Unit tests for gateway reconnect semantics (confirmation, backoff)."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from datetime import UTC, datetime
from decimal import Decimal

from gridbot.domain.types import MarketEvent, PrivateEvent, Ticker
from gridbot.engine.market import MARKET_CHANNELS, MarketDataGateway
from gridbot.engine.private import PrivateGateway
from gridbot.execution.protocol import ExchangeTransportError

SYMBOL = "USDGO/USDT"


def _ticker() -> Ticker:
    return Ticker(
        symbol=SYMBOL,
        last=Decimal("1.0008"),
        bid=Decimal("1.0007"),
        ask=Decimal("1.0009"),
        high_24h=Decimal("0"),
        low_24h=Decimal("0"),
        ts=datetime.now(UTC),
    )


class FailingPrivateAdapter:
    def __init__(self) -> None:
        self.attempts = 0

    async def private_stream(self) -> AsyncIterator[PrivateEvent]:
        self.attempts += 1
        if False:  # pragma: no cover - makes this an async generator
            yield PrivateEvent(kind="balance")
        raise ExchangeTransportError("down")


class OneEventPrivateAdapter:
    def __init__(self) -> None:
        self.attempts = 0

    async def private_stream(self) -> AsyncIterator[PrivateEvent]:
        self.attempts += 1
        if self.attempts == 1:
            raise ExchangeTransportError("first attempt fails")
        yield PrivateEvent(kind="balance", balances=())
        await asyncio.Event().wait()


async def test_private_backoff_grows_and_waits_for_first_event() -> None:
    adapter = FailingPrivateAdapter()
    reconnects: list[int] = []
    states: list[str] = []

    async def on_reconnect() -> None:
        reconnects.append(1)

    async def on_state(state: str) -> None:
        states.append(state)

    gateway = PrivateGateway(
        adapter,
        on_reconnect=on_reconnect,
        on_state=on_state,
        base_backoff_s=0.02,
        max_backoff_s=0.08,
    )
    await gateway.start()
    try:
        await asyncio.sleep(0.26)
        # With growing backoff: attempts at ~0, .02, .06, .14, .22.
        assert 2 <= adapter.attempts <= 7
        assert reconnects == []
        assert gateway.state == "reconnecting"
        assert "connected" not in states
    finally:
        await gateway.stop()


async def test_private_reconnect_notified_after_first_event() -> None:
    adapter = OneEventPrivateAdapter()
    order: list[str] = []
    reconnects: list[int] = []

    async def on_event(event: PrivateEvent) -> None:
        order.append(f"event:{event.kind}")

    async def on_reconnect() -> None:
        reconnects.append(1)
        order.append("reconnect")

    gateway = PrivateGateway(
        adapter,
        on_event=on_event,
        on_reconnect=on_reconnect,
        base_backoff_s=0.01,
        max_backoff_s=0.02,
    )
    await gateway.start()
    try:
        for _ in range(200):
            if reconnects:
                break
            await asyncio.sleep(0.01)
        assert len(reconnects) == 1
        assert order == ["event:balance", "reconnect"]
        assert gateway.state == "connected"
    finally:
        await gateway.stop()


class FailingMarketAdapter:
    def __init__(self) -> None:
        self.attempts = 0

    def market_stream(self, symbol: str, channels: tuple[str, ...]) -> AsyncIterator[MarketEvent]:
        assert channels == MARKET_CHANNELS == ("ticker", "orderbook")
        self.attempts += 1
        raise ExchangeTransportError("down")

    async def ticker(self, symbol: str) -> Ticker:
        raise ExchangeTransportError("rest down")

    async def orderbook(self, symbol: str, limit: int = 5):
        raise ExchangeTransportError("rest down")


class OneEventMarketAdapter:
    def __init__(self) -> None:
        self.attempts = 0

    async def market_stream(
        self, symbol: str, channels: tuple[str, ...]
    ) -> AsyncIterator[MarketEvent]:
        self.attempts += 1
        if self.attempts == 1:
            raise ExchangeTransportError("first attempt fails")
        yield MarketEvent(kind="ticker", symbol=SYMBOL, ticker=_ticker())
        await asyncio.Event().wait()

    async def ticker(self, symbol: str) -> Ticker:
        raise ExchangeTransportError("rest down")

    async def orderbook(self, symbol: str, limit: int = 5):
        raise ExchangeTransportError("rest down")


async def test_market_backoff_grows_and_waits_for_first_event() -> None:
    adapter = FailingMarketAdapter()
    reconnects: list[int] = []
    states: list[str] = []

    async def on_reconnect() -> None:
        reconnects.append(1)

    async def on_state(state: str) -> None:
        states.append(state)

    gateway = MarketDataGateway(
        adapter,
        SYMBOL,
        poll_s=0.01,
        on_reconnect=on_reconnect,
        on_state=on_state,
        base_backoff_s=0.02,
        max_backoff_s=0.08,
    )
    await gateway.start()
    try:
        await asyncio.sleep(0.26)
        assert 2 <= adapter.attempts <= 7
        assert reconnects == []
        assert gateway.state == "reconnecting"
        assert "connected" not in states
    finally:
        await gateway.stop()


async def test_market_reconnect_notified_after_first_tick() -> None:
    adapter = OneEventMarketAdapter()
    order: list[str] = []
    reconnects: list[int] = []

    async def on_tick(ticker: Ticker) -> None:
        order.append("tick")

    async def on_reconnect() -> None:
        reconnects.append(1)
        order.append("reconnect")

    gateway = MarketDataGateway(
        adapter,
        SYMBOL,
        poll_s=0.01,
        on_tick=on_tick,
        on_reconnect=on_reconnect,
        base_backoff_s=0.01,
        max_backoff_s=0.02,
    )
    await gateway.start()
    try:
        for _ in range(200):
            if reconnects:
                break
            await asyncio.sleep(0.01)
        assert len(reconnects) == 1
        assert order == ["tick", "reconnect"]
        assert gateway.state == "connected"
    finally:
        await gateway.stop()
