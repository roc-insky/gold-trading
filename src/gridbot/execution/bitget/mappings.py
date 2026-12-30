"""Bitget classic symbol mapping and response parsers."""

from __future__ import annotations

import json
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
    "new": OrderStatus.OPEN,
    "live": OrderStatus.OPEN,
    "partially_filled": OrderStatus.PARTIALLY_FILLED,
    "filled": OrderStatus.FILLED,
    "canceled": OrderStatus.CANCELED,
    "cancelled": OrderStatus.CANCELED,
    "rejected": OrderStatus.REJECTED,
    "expired": OrderStatus.EXPIRED,
    "not_triggered": OrderStatus.OPEN,
    "not_trigger": OrderStatus.OPEN,
    "triggered": OrderStatus.OPEN,
    "executing": OrderStatus.OPEN,
    "executed": OrderStatus.FILLED,
    "fail_execute": OrderStatus.REJECTED,
}

_PLAN_TRIGGER_STATUS_MAP: dict[str, OrderStatus] = {
    "in_progress": OrderStatus.OPEN,
    "in_progress_tracking": OrderStatus.OPEN,
    "success": OrderStatus.OPEN,
    "fail": OrderStatus.REJECTED,
    "cancelled": OrderStatus.CANCELED,
    "canceled": OrderStatus.CANCELED,
}


def register_symbol(canonical: str) -> str:
    """Register a canonical pair (``BASE/QUOTE``) and return its exchange symbol."""
    if "/" not in canonical:
        raise ValueError(f"canonical symbol must be BASE/QUOTE: {canonical}")
    exchange = canonical.replace("/", "")
    _REGISTRY[canonical] = exchange
    return exchange


def to_exchange_symbol(canonical: str) -> str:
    """Return the exchange symbol for a pair.

    Registered pairs use their mapping; unknown pairs fall back to the
    canonical form with the separator removed so lookups can be validated
    against the exchange before the pair is tracked.
    """
    registered = _REGISTRY.get(canonical)
    if registered is not None:
        return registered
    if "/" not in canonical:
        raise ValueError(f"canonical symbol must be BASE/QUOTE: {canonical}")
    return canonical.replace("/", "")


def from_exchange_symbol(exchange: str) -> str:
    for canonical, ex in _REGISTRY.items():
        if ex == exchange:
            return canonical
    raise ValueError(f"unregistered symbol: {exchange}")


def _same_exchange_symbol(raw: Any, canonical: str) -> bool:
    return str(raw).replace("/", "") == canonical.replace("/", "")


def _ms_to_datetime(value: Any) -> datetime:
    numeric = float(value)
    if numeric < 1e11:
        numeric *= 1000
    milliseconds = int(numeric)
    return datetime.fromtimestamp(milliseconds // 1000, tz=UTC) + timedelta(
        milliseconds=milliseconds % 1000
    )


def _maybe_datetime(value: Any, fallback: datetime) -> datetime:
    if value in (None, ""):
        return fallback
    return _ms_to_datetime(value)


def _dec(value: Any, default: str = "0") -> Decimal:
    if value is None or value == "":
        return Decimal(default)
    return Decimal(str(value))


def map_order_status(raw: str) -> OrderStatus:
    normalized = str(raw).strip().lower()
    try:
        return _STATUS_MAP[normalized]
    except KeyError:
        raise ExchangeRejected("unknown_status", str(raw)) from None


def map_plan_trigger_status(raw: str) -> OrderStatus:
    """Map a plan-sub-order trigger status; ``success`` only means triggered."""
    normalized = str(raw).strip().lower()
    try:
        return _PLAN_TRIGGER_STATUS_MAP[normalized]
    except KeyError:
        raise ExchangeRejected("unknown_status", str(raw)) from None


def extract_order_list(data: Any) -> list[dict[str, Any]]:
    """Unwrap Bitget order list payloads (plain list or paginated envelope)."""
    if isinstance(data, dict):
        rows = data.get("orderList")
        if isinstance(rows, list):
            return [row for row in rows if isinstance(row, dict)]
        return [data] if data.get("orderId") else []
    if isinstance(data, list):
        return [row for row in data if isinstance(row, dict)]
    return []


def _extract_fee(data: dict[str, Any]) -> tuple[Decimal, str]:
    detail = data.get("feeDetail")
    if isinstance(detail, str) and detail.strip():
        try:
            detail = json.loads(detail)
        except ValueError:
            detail = None
    if isinstance(detail, list):
        totals: dict[str, Decimal] = {}
        for entry in detail:
            if not isinstance(entry, dict):
                continue
            raw = entry.get("totalFee")
            if raw in (None, ""):
                raw = entry.get("fee")
            if raw in (None, ""):
                continue
            coin = str(entry.get("feeCoin") or "")
            totals[coin] = totals.get(coin, Decimal("0")) + abs(_dec(raw))
        if totals:
            coin, total = max(totals.items(), key=lambda item: item[1])
            return total, coin
    elif isinstance(detail, dict):
        if "totalFee" in detail or "feeCoin" in detail or "fee" in detail:
            total = detail.get("totalFee")
            if total in (None, ""):
                total = detail.get("fee")
            if total not in (None, ""):
                return abs(_dec(total)), str(detail.get("feeCoin") or "")
        else:
            totals = {}
            for coin, entry in detail.items():
                if not isinstance(entry, dict):
                    continue
                raw = entry.get("totalFee")
                if raw in (None, ""):
                    raw = entry.get("fee")
                if raw in (None, ""):
                    continue
                fee_coin = str(entry.get("feeCoin") or coin)
                totals[fee_coin] = totals.get(fee_coin, Decimal("0")) + abs(_dec(raw))
            if totals:
                coin, total = max(totals.items(), key=lambda item: item[1])
                return total, coin
    fee_raw = data.get("fee")
    if fee_raw in (None, ""):
        fee_raw = data.get("fillFee")
    coin = data.get("feeCurrency") or data.get("fillFeeCoin") or ""
    return abs(_dec(fee_raw)), str(coin)


def parse_symbol_rules(data: dict[str, Any], *, canonical: str | None = None) -> SymbolRules:
    base_asset = str(data["baseCoin"])
    quote_asset = str(data["quoteCoin"])
    derived = f"{base_asset}/{quote_asset}"
    if canonical is not None and derived != canonical:
        raise ExchangeRejected(
            "symbol_mismatch",
            f"交易对不匹配：请求 {canonical}，交易所返回 {derived}",
        )
    symbol = canonical if canonical is not None else from_exchange_symbol(data["symbol"])
    exchange_symbol = data.get("symbol")
    if (
        canonical is not None
        and exchange_symbol
        and not _same_exchange_symbol(exchange_symbol, canonical)
    ):
        raise ExchangeRejected(
            "symbol_mismatch",
            f"交易对不匹配：请求 {canonical}，交易所返回 {exchange_symbol}",
        )
    raw_status = data.get("status", data.get("symbolStatus", "online"))
    status = str(raw_status or "online").strip().lower()
    price_precision = int(data["pricePrecision"])
    price_tick = Decimal(1).scaleb(-price_precision)
    max_market_raw = data.get("maxMarketOrderValue") or data.get("maxTradeAmount") or "0"
    return SymbolRules(
        symbol=symbol,
        base_asset=base_asset,
        quote_asset=quote_asset,
        price_tick=price_tick,
        price_precision=price_precision,
        quantity_precision=int(data["quantityPrecision"]),
        min_trade_usdt=Decimal(str(data["minTradeUSDT"])),
        min_trade_amount=Decimal(str(data.get("minTradeAmount", "0"))),
        max_limit_amount=Decimal(str(data["maxLimitOrderValue"])),
        max_market_amount=Decimal(str(max_market_raw)),
        status=status,
    )


def parse_ticker(data: dict[str, Any], symbol: str | None = None) -> Ticker:
    resolved = symbol if symbol is not None else from_exchange_symbol(data["symbol"])
    exchange_symbol = data.get("symbol")
    if (
        symbol is not None
        and exchange_symbol
        and not _same_exchange_symbol(exchange_symbol, symbol)
    ):
        raise ExchangeRejected(
            "symbol_mismatch",
            f"行情交易对不匹配：请求 {symbol}，交易所返回 {exchange_symbol}",
        )
    return Ticker(
        symbol=resolved,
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
    ts = _maybe_datetime(data.get("ts"), datetime.now(UTC))
    return OrderBook(symbol=symbol, bids=bids, asks=asks, ts=ts)


def parse_order_state(data: dict[str, Any], symbol: str, is_plan: bool = False) -> OrderState:
    raw_status = str(data.get("status", ""))
    order_type = OrderType(str(data["orderType"]))
    price_raw = data.get("price")
    if is_plan and not price_raw:
        price_raw = data.get("executePrice")
    price = Decimal(str(price_raw)) if price_raw not in (None, "") else None
    if order_type is OrderType.MARKET and price == 0:
        price = None
    created = _maybe_datetime(data.get("cTime"), datetime.now(UTC))
    updated = _maybe_datetime(data.get("uTime"), created)
    trigger_raw = data.get("triggerPrice")
    trigger_price = Decimal(str(trigger_raw)) if trigger_raw not in (None, "") else None
    parent = data.get("planOrderId")
    fee, fee_currency = _extract_fee(data)
    quantity_raw = data.get("newSize")
    if quantity_raw in (None, ""):
        quantity_raw = data.get("size")
    filled_raw = data.get("accBaseVolume")
    if filled_raw in (None, ""):
        filled_raw = data.get("baseVolume")
    return OrderState(
        exchange_order_id=str(data.get("orderId") or data.get("planOrderId") or ""),
        client_oid=str(data.get("clientOid", "") or ""),
        symbol=symbol,
        side=Side(str(data["side"])),
        order_type=order_type,
        price=price,
        quantity=_dec(quantity_raw),
        filled_qty=_dec(filled_raw),
        avg_fill_price=_dec(data.get("priceAvg")),
        fee=fee,
        fee_currency=fee_currency,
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
    price_raw = data.get("priceAvg")
    if price_raw in (None, ""):
        price_raw = data.get("price")
    amount_raw = data.get("amount")
    if amount_raw in (None, ""):
        amount_raw = data.get("quoteVolume")
    fee, fee_currency = _extract_fee(data)
    timestamp = data.get("cTime")
    if timestamp in (None, ""):
        timestamp = data.get("uTime")
    filled_at = _maybe_datetime(timestamp, datetime.now(UTC))
    return FillState(
        exchange_trade_id=str(data.get("tradeId", "") or ""),
        exchange_order_id=str(data.get("orderId", "") or ""),
        client_oid=str(data.get("clientOid", "") or ""),
        symbol=symbol,
        side=Side(str(data["side"])),
        price=_dec(price_raw),
        quantity=_dec(data.get("size")),
        quote_amount=_dec(amount_raw),
        fee=fee,
        fee_currency=fee_currency,
        filled_at=filled_at,
    )
