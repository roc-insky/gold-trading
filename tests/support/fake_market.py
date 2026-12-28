"""In-memory public market data source for PaperAdapter tests."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Sequence
from datetime import UTC, datetime
from decimal import Decimal

from gridbot.domain.types import (
    BookLevel,
    MarketEvent,
    OrderBook,
    SymbolRules,
    Ticker,
)

DEFAULT_SYMBOL = "USDGO/USDT"


def make_rules(symbol: str = DEFAULT_SYMBOL) -> SymbolRules:
    base, quote = symbol.split("/", 1)
    return SymbolRules(
        symbol=symbol,
        base_asset=base,
        quote_asset=quote,
        price_tick=Decimal("0.0001"),
        price_precision=4,
        quantity_precision=4,
        min_trade_usdt=Decimal("1"),
        min_trade_amount=Decimal("0"),
        max_limit_amount=Decimal("20000000"),
        max_market_amount=Decimal("1000000"),
    )


def make_ticker(
    symbol: str = DEFAULT_SYMBOL,
    *,
    last: str = "1.0008",
    bid: str = "1.0007",
    ask: str = "1.0009",
    ts: datetime | None = None,
) -> Ticker:
    return Ticker(
        symbol=symbol,
        last=Decimal(last),
        bid=Decimal(bid),
        ask=Decimal(ask),
        high_24h=Decimal("0"),
        low_24h=Decimal("0"),
        ts=ts or datetime.now(UTC),
    )


def make_orderbook(
    symbol: str = DEFAULT_SYMBOL,
    *,
    bid: str = "1.0007",
    ask: str = "1.0009",
    ts: datetime | None = None,
) -> OrderBook:
    return OrderBook(
        symbol=symbol,
        bids=(BookLevel(Decimal(bid), Decimal("1000")),),
        asks=(BookLevel(Decimal(ask), Decimal("1000")),),
        ts=ts or datetime.now(UTC),
    )


class FakeMarket:
    """Controllable public market source implementing the ``PublicMarket`` protocol.

    ``push`` updates the latest snapshot and enqueues the event. When a consumer
    is iterating :meth:`market_stream`, ``push`` waits until that event has been
    fully processed by the consumer, which keeps tests deterministic without
    polling.
    """

    def __init__(
        self,
        symbol: str = DEFAULT_SYMBOL,
        *,
        ticker: Ticker | None = None,
        orderbook: OrderBook | None = None,
        rules: SymbolRules | None = None,
    ) -> None:
        self.symbol = symbol
        self._rules = rules or make_rules(symbol)
        self._ticker = ticker or make_ticker(symbol)
        self._orderbook = orderbook or make_orderbook(symbol)
        self._queue: asyncio.Queue[MarketEvent | None] = asyncio.Queue()
        self._processed = asyncio.Event()
        self._consumers = 0

    async def push(self, event: MarketEvent) -> None:
        if event.ticker is not None:
            self._ticker = event.ticker
        if event.orderbook is not None:
            self._orderbook = event.orderbook
        self._processed.clear()
        await self._queue.put(event)
        if self._consumers > 0 and event.symbol == self.symbol:
            await asyncio.wait_for(self._processed.wait(), timeout=5.0)

    async def close(self) -> None:
        await self._queue.put(None)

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
        self._consumers += 1
        try:
            while True:
                event = await self._queue.get()
                if event is None:
                    return
                if event.symbol != symbol:
                    continue
                try:
                    yield event
                finally:
                    self._processed.set()
        finally:
            self._consumers -= 1
