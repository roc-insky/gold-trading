"""ExchangeAdapter protocol, shared error types, and client order id helper.

The unified adapter is the only API that the execution layer (and through it any
strategy) sees; it is implemented by the Bitget classic adapter and by the
in-memory fake adapter used in tests.
"""

from __future__ import annotations

import uuid
from collections.abc import AsyncIterator, Sequence
from datetime import datetime
from typing import Protocol, runtime_checkable

from gridbot.domain.types import (
    AccountSnapshot,
    CancelOrderRequest,
    Candle,
    Capabilities,
    FeeRates,
    FillState,
    MarketEvent,
    ModifyPlanOrderRequest,
    OrderAck,
    OrderBook,
    OrderRef,
    OrderState,
    PlaceOrderRequest,
    PlanOrderRequest,
    PrivateEvent,
    ReplaceOrderRequest,
    SymbolRules,
    Ticker,
)

CLIENT_OID_PREFIX = "gbot"


def make_client_oid() -> str:
    """Unique, exchange-safe client order id (''gbot'' + 32 hex chars)."""
    return f"{CLIENT_OID_PREFIX}{uuid.uuid4().hex}"


class ExchangeError(Exception):
    """Base class for adapter-level failures."""

    def __init__(self, message: str = "") -> None:
        super().__init__(message)
        self.message = message


class ExchangeRejected(ExchangeError):
    """Exchange explicitly refused the request with an error code."""

    def __init__(self, code: str, message: str = "") -> None:
        super().__init__(message)
        self.code = code
        self.message = message


class ExchangeTransportError(ExchangeError):
    """Network/HTTP/WS failure; the outcome of the request is unknown."""


class RateLimitError(ExchangeError):
    """Exchange or local limiter reported a rate limit."""

    def __init__(self, message: str = "", retry_after: float | None = None) -> None:
        super().__init__(message)
        self.retry_after = retry_after


@runtime_checkable
class ExchangeAdapter(Protocol):
    name: str
    capabilities: Capabilities

    async def start(self) -> None: ...

    async def close(self) -> None: ...

    # ---- market data / metadata -------------------------------------------
    async def symbol_rules(self, symbol: str) -> SymbolRules: ...

    async def fee_rates(self, symbol: str) -> FeeRates: ...

    async def account_snapshot(self) -> AccountSnapshot: ...

    async def ticker(self, symbol: str) -> Ticker: ...

    async def orderbook(self, symbol: str, depth: int = 5) -> OrderBook: ...

    async def candles(self, symbol: str, granularity: str, limit: int = 200) -> list[Candle]: ...

    # ---- spot order lifecycle --------------------------------------------
    async def place_order(self, req: PlaceOrderRequest) -> OrderAck: ...

    async def cancel_order(self, req: CancelOrderRequest) -> OrderAck: ...

    async def replace_order(self, req: ReplaceOrderRequest) -> OrderAck: ...

    # ---- plan (conditional) order lifecycle ------------------------------
    async def place_plan_order(self, req: PlanOrderRequest) -> OrderAck: ...

    async def cancel_plan_order(self, req: CancelOrderRequest) -> OrderAck: ...

    async def modify_plan_order(self, req: ModifyPlanOrderRequest) -> OrderAck: ...

    async def order_info(self, ref: OrderRef, *, is_plan: bool = False) -> OrderState: ...

    async def open_orders(self, symbol: str | None = None) -> list[OrderState]: ...

    async def recent_orders(
        self,
        symbol: str,
        *,
        start_time: datetime,
        end_time: datetime | None = None,
        limit: int = 100,
    ) -> list[OrderState]: ...

    async def recent_fills(
        self,
        symbol: str | None = None,
        *,
        start_time: datetime,
        limit: int = 100,
    ) -> list[FillState]: ...

    async def plan_sub_orders(self, ref: OrderRef) -> list[OrderState]: ...

    # ---- private / public event streams ----------------------------------
    def market_stream(self, symbol: str, channels: Sequence[str]) -> AsyncIterator[MarketEvent]: ...

    def private_stream(self) -> AsyncIterator[PrivateEvent]: ...
