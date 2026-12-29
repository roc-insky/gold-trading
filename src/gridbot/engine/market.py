"""Public market-data websocket gateway with REST polling fallback."""

from __future__ import annotations

import asyncio
import inspect
import logging
from collections.abc import Awaitable, Callable
from contextlib import suppress
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from gridbot.domain.types import MarketEvent, OrderBook, Ticker

logger = logging.getLogger(__name__)

MARKET_CHANNELS = ("ticker", "orderbook")


def _utcnow() -> datetime:
    return datetime.now(UTC)


@dataclass(frozen=True)
class MarketSnapshot:
    """Latest public market data observed by the gateway."""

    ticker: Ticker | None
    orderbook: OrderBook | None
    ws_state: str
    updated_at: datetime | None


class MarketDataGateway:
    """Maintains the public websocket stream and REST fallback while it is down."""

    def __init__(
        self,
        adapter: Any,
        symbol: str,
        *,
        poll_s: float = 2.0,
        clock: Callable[[], datetime] = _utcnow,
        on_tick: Callable[[Ticker], Awaitable[None] | None] | None = None,
        on_reconnect: Callable[[], Awaitable[None] | None] | None = None,
        on_state: Callable[[str], Awaitable[None] | None] | None = None,
        base_backoff_s: float = 1.0,
        max_backoff_s: float = 30.0,
    ) -> None:
        self._adapter = adapter
        self._symbol = symbol
        self._poll_s = poll_s
        self._clock = clock
        self._on_tick = on_tick
        self._on_reconnect = on_reconnect
        self._on_state = on_state
        self._base_backoff_s = base_backoff_s
        self._max_backoff_s = max_backoff_s

        self._ticker: Ticker | None = None
        self._orderbook: OrderBook | None = None
        self._updated_at: datetime | None = None
        self._ws_state = "disconnected"
        self._task: asyncio.Task[None] | None = None
        self._stop = asyncio.Event()
        self._reconnect_pending = False

    @property
    def state(self) -> str:
        return self._ws_state

    def snapshot(self) -> MarketSnapshot:
        return MarketSnapshot(
            ticker=self._ticker,
            orderbook=self._orderbook,
            ws_state=self._ws_state,
            updated_at=self._updated_at,
        )

    async def start(self) -> None:
        if self._task is not None and not self._task.done():
            return
        self._stop.clear()
        self._reconnect_pending = False
        self._task = asyncio.create_task(self._run(), name="market-gateway")

    async def stop(self) -> None:
        self._stop.set()
        task = self._task
        self._task = None
        if task is not None:
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task
        await self._set_state("disconnected")

    async def refresh_once(self) -> None:
        """Fetch ticker and orderbook through REST exactly once."""
        ticker = await self._adapter.ticker(self._symbol)
        self._ticker = ticker
        self._updated_at = self._clock()
        await self._emit_tick(ticker)
        try:
            orderbook = await self._adapter.orderbook(self._symbol, 5)
        except Exception as exc:  # noqa: BLE001 - public snapshot is best effort
            logger.warning("orderbook refresh failed for %s: %s", self._symbol, exc)
        else:
            self._orderbook = orderbook
            self._updated_at = self._clock()

    async def _emit_tick(self, ticker: Ticker) -> None:
        if self._on_tick is None:
            return
        try:
            await _maybe_await(self._on_tick(ticker))
        except Exception:
            logger.exception("market tick handler failed")

    async def _handle_event(self, event: MarketEvent) -> None:
        if event.symbol != self._symbol:
            return
        if event.ticker is not None:
            self._ticker = event.ticker
            self._updated_at = self._clock()
            await self._emit_tick(event.ticker)
        elif event.orderbook is not None:
            self._orderbook = event.orderbook
            self._updated_at = self._clock()

    async def _set_state(self, state: str) -> None:
        if state == self._ws_state:
            return
        self._ws_state = state
        if self._on_state is None:
            return
        try:
            await _maybe_await(self._on_state(state))
        except Exception:
            logger.exception("market state handler failed")

    async def _notify_reconnect(self) -> None:
        if self._on_reconnect is None:
            return
        try:
            await _maybe_await(self._on_reconnect())
        except Exception:
            logger.exception("market reconnect handler failed")

    async def _run(self) -> None:
        backoff = self._base_backoff_s
        while not self._stop.is_set():
            stream = None
            confirmed = False
            try:
                stream = self._adapter.market_stream(self._symbol, MARKET_CHANNELS)
                async for event in stream:
                    if self._stop.is_set():
                        break
                    notify_reconnect = False
                    if not confirmed:
                        # The adapter stream only connects on its first item;
                        # treat that item as the connection confirmation.
                        confirmed = True
                        backoff = self._base_backoff_s
                        await self._set_state("connected")
                        if self._reconnect_pending:
                            self._reconnect_pending = False
                            notify_reconnect = True
                    await self._handle_event(event)
                    if notify_reconnect:
                        await self._notify_reconnect()
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 - reconnect on transport errors
                logger.warning("market websocket error: %s", exc)
            finally:
                if stream is not None:
                    aclose = getattr(stream, "aclose", None)
                    if aclose is not None:
                        with suppress(Exception):
                            await aclose()
            if self._stop.is_set():
                break
            self._reconnect_pending = True
            await self._set_state("reconnecting")
            await self._fallback(backoff)
            backoff = min(backoff * 2, self._max_backoff_s)

    async def _fallback(self, backoff: float) -> None:
        loop = asyncio.get_running_loop()
        deadline = loop.time() + backoff
        while not self._stop.is_set():
            try:
                await self.refresh_once()
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 - REST may also be down
                logger.warning("market REST fallback failed for %s: %s", self._symbol, exc)
            remaining = deadline - loop.time()
            if remaining <= 0:
                break
            with suppress(TimeoutError):
                await asyncio.wait_for(self._stop.wait(), timeout=min(self._poll_s, remaining))


async def _maybe_await(value: Any) -> None:
    if inspect.isawaitable(value):
        await value
