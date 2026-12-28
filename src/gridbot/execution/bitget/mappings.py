"""Bitget classic symbol mapping and response parsers."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

from gridbot.domain.types import BookLevel, OrderBook, SymbolRules, Ticker

_REGISTRY: dict[str, str] = {"USDGO/USDT": "USDGOUSDT"}


def register_symbol(canonical: str) -> str:
    """Register a canonical pair (``BASE/QUOTE``) and return its exchange symbol."""
    if "/" not in canonical:
        raise ValueError(f"canonical symbol must be BASE/QUOTE: {canonical}")
    exchange = canonical.replace("/", "")
    _REGISTRY[canonical] = exchange
    return exchange


def to_exchange_symbol(canonical: str) -> str:
    try:
        return _REGISTRY[canonical]
    except KeyError:
        raise ValueError(f"unregistered symbol: {canonical}") from None


def from_exchange_symbol(exchange: str) -> str:
    for canonical, ex in _REGISTRY.items():
        if ex == exchange:
            return canonical
    raise ValueError(f"unregistered symbol: {exchange}")


def _ms_to_datetime(value: Any) -> datetime:
    milliseconds = int(value)
    return datetime.fromtimestamp(milliseconds // 1000, tz=UTC) + timedelta(
        milliseconds=milliseconds % 1000
    )


def parse_symbol_rules(data: dict[str, Any]) -> SymbolRules:
    price_precision = int(data["pricePrecision"])
    price_tick = Decimal(1).scaleb(-price_precision)
    max_market_raw = data.get("maxMarketOrderValue") or data.get("maxTradeAmount") or "0"
    return SymbolRules(
        symbol=from_exchange_symbol(data["symbol"]),
        base_asset=str(data["baseCoin"]),
        quote_asset=str(data["quoteCoin"]),
        price_tick=price_tick,
        price_precision=price_precision,
        quantity_precision=int(data["quantityPrecision"]),
        min_trade_usdt=Decimal(str(data["minTradeUSDT"])),
        min_trade_amount=Decimal(str(data.get("minTradeAmount", "0"))),
        max_limit_amount=Decimal(str(data["maxLimitOrderValue"])),
        max_market_amount=Decimal(str(max_market_raw)),
    )


def parse_ticker(data: dict[str, Any]) -> Ticker:
    return Ticker(
        symbol=from_exchange_symbol(data["symbol"]),
        last=Decimal(str(data["lastPr"])),
        bid=Decimal(str(data.get("bidPr", data["lastPr"]))),
        ask=Decimal(str(data.get("askPr", data["lastPr"]))),
        high_24h=Decimal(str(data.get("high24h", "0"))),
        low_24h=Decimal(str(data.get("low24h", "0"))),
        ts=_ms_to_datetime(data["ts"]),
    )


def parse_orderbook(data: dict[str, Any], symbol: str) -> OrderBook:
    bids = tuple(
        BookLevel(Decimal(str(price)), Decimal(str(quantity)))
        for price, quantity in data.get("bids", [])
    )
    asks = tuple(
        BookLevel(Decimal(str(price)), Decimal(str(quantity)))
        for price, quantity in data.get("asks", [])
    )
    ts = _ms_to_datetime(data["ts"]) if data.get("ts") is not None else datetime.now(UTC)
    return OrderBook(symbol=symbol, bids=bids, asks=asks, ts=ts)
