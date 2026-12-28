"""Bitget classic spot adapter (market data, rules, account, fees)."""

from __future__ import annotations

from collections.abc import AsyncIterator, Sequence
from datetime import UTC, datetime, timedelta
from decimal import Decimal

from gridbot.domain.types import (
    AccountSnapshot,
    Balance,
    Candle,
    Capabilities,
    FeeRates,
    FillState,
    MarketEvent,
    OrderAck,
    OrderBook,
    OrderRef,
    OrderState,
    PrivateEvent,
    SymbolRules,
    Ticker,
)
from gridbot.execution.bitget.mappings import (
    parse_orderbook,
    parse_symbol_rules,
    parse_ticker,
    register_symbol,
    to_exchange_symbol,
)
from gridbot.execution.bitget.transport import BitgetTransport

_MS = 1000


class ClassicSpotAdapter:
    """Bitget classic (v2) spot adapter; trading methods are added in later tasks."""

    name = "classic"
    capabilities = Capabilities(
        plan_orders=True,
        cancel_replace=True,
        batch_orders=True,
        ws_private=True,
        ws_public=True,
        plan_sub_orders=True,
    )

    def __init__(
        self,
        transport: BitgetTransport,
        *,
        symbols: Sequence[str] = ("USDGO/USDT",),
    ) -> None:
        self.transport = transport
        self.symbols = tuple(symbols)
        for symbol in self.symbols:
            register_symbol(symbol)
        self._rules_cache: dict[str, SymbolRules] = {}

    async def start(self) -> None:
        return None

    async def close(self) -> None:
        await self.transport.close()

    # ---- market data / metadata -----------------------------------------
    async def symbol_rules(self, symbol: str) -> SymbolRules:
        cached = self._rules_cache.get(symbol)
        if cached is not None:
            return cached
        exchange_symbol = to_exchange_symbol(symbol)
        data = await self.transport.request(
            "GET",
            "/api/v2/spot/public/symbols",
            params={"symbol": exchange_symbol},
        )
        rows = data if isinstance(data, list) else [data]
        rules = parse_symbol_rules(rows[0])
        self._rules_cache[symbol] = rules
        return rules

    async def fee_rates(self, symbol: str) -> FeeRates:
        exchange_symbol = to_exchange_symbol(symbol)
        data = await self.transport.request(
            "GET",
            "/api/v2/common/trade-rate",
            params={"symbol": exchange_symbol, "businessType": "spot"},
            auth=True,
        )
        row = data[0] if isinstance(data, list) else data
        return FeeRates(
            symbol=symbol,
            maker=Decimal(str(row["makerFeeRate"])),
            taker=Decimal(str(row["takerFeeRate"])),
            source="account",
            fetched_at=datetime.now(UTC),
        )

    async def account_snapshot(self) -> AccountSnapshot:
        data = await self.transport.request("GET", "/api/v2/spot/account/assets", auth=True)
        rows = data if isinstance(data, list) else []
        balances = tuple(
            Balance(
                asset=str(row["coin"]),
                available=Decimal(str(row["available"])),
                frozen=Decimal(str(row["frozen"])),
            )
            for row in rows
        )
        return AccountSnapshot(balances=balances, fetched_at=datetime.now(UTC))

    async def ticker(self, symbol: str) -> Ticker:
        exchange_symbol = to_exchange_symbol(symbol)
        data = await self.transport.request(
            "GET",
            "/api/v2/spot/market/tickers",
            params={"symbol": exchange_symbol},
        )
        rows = data if isinstance(data, list) else [data]
        return parse_ticker(rows[0])

    async def orderbook(self, symbol: str, depth: int = 5) -> OrderBook:
        exchange_symbol = to_exchange_symbol(symbol)
        data = await self.transport.request(
            "GET",
            "/api/v2/spot/market/orderbook",
            params={"symbol": exchange_symbol, "type": "step0", "limit": depth},
        )
        return parse_orderbook(data, symbol)

    async def candles(self, symbol: str, granularity: str, limit: int = 200) -> list[Candle]:
        exchange_symbol = to_exchange_symbol(symbol)
        data = await self.transport.request(
            "GET",
            "/api/v2/spot/market/candles",
            params={
                "symbol": exchange_symbol,
                "granularity": granularity,
                "limit": limit,
            },
        )
        rows = data if isinstance(data, list) else []
        candles: list[Candle] = []
        for row in rows:
            ts_ms = int(row[0])
            ts = datetime.fromtimestamp(ts_ms // _MS, tz=UTC) + timedelta(milliseconds=ts_ms % _MS)
            candles.append(
                Candle(
                    symbol=symbol,
                    ts=ts,
                    open=Decimal(str(row[1])),
                    high=Decimal(str(row[2])),
                    low=Decimal(str(row[3])),
                    close=Decimal(str(row[4])),
                    volume=Decimal(str(row[5])),
                )
            )
        return candles

    # ---- trading methods (implemented in Task 7) -------------------------
    async def place_order(self, req) -> OrderAck:
        raise NotImplementedError("place_order is implemented in Task 7")

    async def cancel_order(self, req) -> OrderAck:
        raise NotImplementedError("cancel_order is implemented in Task 7")

    async def replace_order(self, req) -> OrderAck:
        raise NotImplementedError("replace_order is implemented in Task 7")

    async def place_plan_order(self, req) -> OrderAck:
        raise NotImplementedError("place_plan_order is implemented in Task 7")

    async def cancel_plan_order(self, req) -> OrderAck:
        raise NotImplementedError("cancel_plan_order is implemented in Task 7")

    async def modify_plan_order(self, req) -> OrderAck:
        raise NotImplementedError("modify_plan_order is implemented in Task 7")

    async def order_info(self, ref: OrderRef, *, is_plan: bool = False) -> OrderState:
        raise NotImplementedError("order_info is implemented in Task 7")

    async def open_orders(self, symbol: str | None = None) -> list[OrderState]:
        raise NotImplementedError("open_orders is implemented in Task 7")

    async def recent_orders(
        self,
        symbol: str,
        *,
        start_time: datetime,
        end_time: datetime | None = None,
        limit: int = 100,
    ) -> list[OrderState]:
        raise NotImplementedError("recent_orders is implemented in Task 7")

    async def recent_fills(
        self,
        symbol: str | None = None,
        *,
        start_time: datetime,
        limit: int = 100,
    ) -> list[FillState]:
        raise NotImplementedError("recent_fills is implemented in Task 7")

    async def plan_sub_orders(self, ref: OrderRef) -> list[OrderState]:
        raise NotImplementedError("plan_sub_orders is implemented in Task 7")

    def market_stream(self, symbol: str, channels: Sequence[str]) -> AsyncIterator[MarketEvent]:
        raise NotImplementedError("market_stream is implemented in Task 8")

    def private_stream(self) -> AsyncIterator[PrivateEvent]:
        raise NotImplementedError("private_stream is implemented in Task 8")
