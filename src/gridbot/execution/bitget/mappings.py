"""Bitget classic symbol mapping and response parsers."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

from gridbot.domain.types import (
    BookLevel,
    FillState,
    OrderBook,
    OrderState,
    OrderStatus,
    OrderType,
    Side,
    SymbolRules,
    Ticker,
)
from gridbot.execution.protocol import ExchangeRejected

_REGISTRY: dict[str, str] = {"USDGO/USDT": "USDGOUSDT"}

_STATUS_MAP: dict[str, OrderStatus] = {
    "init": OrderStatus.OPEN,
    "live": OrderStatus.OPEN,
    "partially_filled": OrderStatus.PARTIALLY_FILLED,
    "filled": OrderStatus.FILLED,
    "canceled": OrderStatus.CANCELED,
    "rejected": OrderStatus.REJECTED,
    "expired": OrderStatus.EXPIRED,
    "not_triggered": OrderStatus.OPEN,
    "triggered": OrderStatus.OPEN,
}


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


def _dec(value: Any, default: str = "0") -> Decimal:
    if value is None or value == "":
        return Decimal(default)
    return Decimal(str(value))


def map_order_status(raw: str) -> OrderStatus:
    try:
        return _STATUS_MAP[raw]
    except KeyError:
        raise ExchangeRejected("unknown_status", raw) from None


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


def parse_order_state(data: dict[str, Any], symbol: str, is_plan: bool = False) -> OrderState:
    raw_status = str(data.get("status", ""))
    price_raw = data.get("price")
    price = Decimal(str(price_raw)) if price_raw not in (None, "") else None
    created_raw = data.get("cTime")
    created = _ms_to_datetime(created_raw) if created_raw not in (None, "") else datetime.now(UTC)
    updated_raw = data.get("uTime")
    updated = _ms_to_datetime(updated_raw) if updated_raw not in (None, "") else created
    trigger_raw = data.get("triggerPrice")
    trigger_price = Decimal(str(trigger_raw)) if trigger_raw not in (None, "") else None
    parent = data.get("planOrderId")
    return OrderState(
        exchange_order_id=str(data.get("orderId") or data.get("planOrderId") or ""),
        client_oid=str(data.get("clientOid", "") or ""),
        symbol=symbol,
        side=Side(str(data["side"])),
        order_type=OrderType(str(data["orderType"])),
        price=price,
        quantity=_dec(data.get("size")),
        filled_qty=_dec(data.get("baseVolume")),
        avg_fill_price=_dec(data.get("priceAvg")),
        fee=_dec(data.get("fee")),
        fee_currency=str(data.get("feeCurrency", "") or ""),
        status=map_order_status(raw_status),
        exchange_status=raw_status,
        created_at=created,
        updated_at=updated,
        is_plan=is_plan,
        trigger_type=data.get("triggerType"),
        trigger_price=trigger_price,
        parent_exchange_order_id=str(parent) if parent else None,
    )


def parse_fill(data: dict[str, Any], symbol: str) -> FillState:
    return FillState(
        exchange_trade_id=str(data.get("tradeId", "") or ""),
        exchange_order_id=str(data.get("orderId", "") or ""),
        client_oid=str(data.get("clientOid", "") or ""),
        symbol=symbol,
        side=Side(str(data["side"])),
        price=_dec(data.get("price")),
        quantity=_dec(data.get("size")),
        quote_amount=_dec(data.get("quoteVolume")),
        fee=_dec(data.get("fee")),
        fee_currency=str(data.get("feeCurrency", "") or ""),
        filled_at=_ms_to_datetime(data["cTime"]),
    )
