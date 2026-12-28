"""Bitget classic spot adapter (market data, orders, plan orders, history)."""

from __future__ import annotations

from collections.abc import AsyncIterator, Callable, Sequence
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

from gridbot.domain.types import (
    AccountSnapshot,
    Balance,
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
    OrderStatus,
    OrderType,
    PlaceOrderRequest,
    PlanOrderRequest,
    PrivateEvent,
    ReplaceOrderRequest,
    SymbolRules,
    Ticker,
    Trade,
)
from gridbot.execution.bitget.mappings import (
    from_exchange_symbol,
    parse_fill,
    parse_order_state,
    parse_orderbook,
    parse_symbol_rules,
    parse_ticker,
    register_symbol,
    to_exchange_symbol,
)
from gridbot.execution.bitget.transport import BitgetTransport
from gridbot.execution.bitget.ws import stream_private, stream_public
from gridbot.execution.protocol import ExchangeRejected, ExchangeTransportError

_MS = 1000


def _num(value: Decimal | None) -> str:
    if value is None:
        raise ExchangeRejected("invalid_request", "missing numeric value")
    return format(value, "f")


def _to_ms(moment: datetime) -> str:
    return str(int(moment.timestamp() * _MS))


def _from_ms(value: Any) -> datetime:
    milliseconds = int(value)
    return datetime.fromtimestamp(milliseconds // 1000, tz=UTC) + timedelta(
        milliseconds=milliseconds % 1000
    )


def _ws_symbol(raw: Any, default: str) -> str:
    if not raw:
        return default
    text = str(raw)
    if "/" in text:
        return text
    try:
        return from_exchange_symbol(text)
    except ValueError:
        return default


class ClassicSpotAdapter:
    """Bitget classic (v2) spot adapter."""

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
        connect: Callable[[str], Any] | None = None,
    ) -> None:
        self.transport = transport
        self._connect = connect
        self.symbols = tuple(symbols)
        for symbol in self.symbols:
            register_symbol(symbol)
        self._rules_cache: dict[str, SymbolRules] = {}
        self._order_symbols: dict[str, str] = {}

    def _remember_symbol(self, canonical: str, *identifiers: str | None) -> None:
        for identifier in identifiers:
            if identifier:
                self._order_symbols[identifier] = canonical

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

    # ---- orders ----------------------------------------------------------
    async def place_order(self, req: PlaceOrderRequest) -> OrderAck:
        exchange_symbol = to_exchange_symbol(req.symbol)
        body: dict[str, Any] = {
            "symbol": exchange_symbol,
            "side": req.side.value,
            "orderType": req.order_type.value,
        }
        if req.order_type is OrderType.LIMIT:
            if req.price is None:
                raise ExchangeRejected("invalid_request", "limit order requires price")
            body["force"] = req.time_in_force.value
            body["price"] = _num(req.price)
        body["size"] = _num(req.quantity)
        body["clientOid"] = req.client_oid
        data = await self.transport.request(
            "POST",
            "/api/v2/spot/trade/place-order",
            body=body,
            auth=True,
            retry=False,
        )
        exchange_order_id = str(data.get("orderId", "") or "")
        self._remember_symbol(req.symbol, req.client_oid, exchange_order_id or None)
        return OrderAck(
            accepted=True,
            client_oid=req.client_oid,
            exchange_order_id=exchange_order_id or None,
            status=OrderStatus.OPEN,
        )

    async def cancel_order(self, req: CancelOrderRequest) -> OrderAck:
        body: dict[str, Any] = {"symbol": to_exchange_symbol(req.symbol)}
        if req.ref.client_oid:
            body["clientOid"] = req.ref.client_oid
        elif req.ref.exchange_order_id:
            body["orderId"] = req.ref.exchange_order_id
        else:
            raise ExchangeRejected("invalid_request", "cancel requires clientOid or orderId")
        data = await self.transport.request(
            "POST",
            "/api/v2/spot/trade/cancel-order",
            body=body,
            auth=True,
            retry=False,
        )
        if isinstance(data, dict):
            exchange_order_id = data.get("orderId") or req.ref.exchange_order_id
            client_oid = data.get("clientOid") or req.ref.client_oid
        else:
            exchange_order_id = str(data) if data else req.ref.exchange_order_id
            client_oid = req.ref.client_oid
        return OrderAck(
            accepted=True,
            client_oid=str(client_oid or ""),
            exchange_order_id=str(exchange_order_id) if exchange_order_id else None,
            status=OrderStatus.CANCELED,
        )

    async def replace_order(self, req: ReplaceOrderRequest) -> OrderAck:
        if not req.ref.exchange_order_id:
            raise ExchangeRejected("invalid_request", "replace requires exchange order id")
        body = {
            "symbol": to_exchange_symbol(req.symbol),
            "orderId": req.ref.exchange_order_id,
            "newClientOid": req.new_client_oid,
            "newSize": _num(req.new_quantity),
            "newPrice": _num(req.new_price),
        }
        data = await self.transport.request(
            "POST",
            "/api/v2/spot/trade/cancel-replace-order",
            body=body,
            auth=True,
            retry=False,
        )
        exchange_order_id = str(data.get("orderId", "") or "") if isinstance(data, dict) else ""
        self._remember_symbol(req.symbol, req.new_client_oid, exchange_order_id or None)
        return OrderAck(
            accepted=True,
            client_oid=req.new_client_oid,
            exchange_order_id=exchange_order_id or None,
            status=OrderStatus.OPEN,
        )

    # ---- plan orders -----------------------------------------------------
    async def place_plan_order(self, req: PlanOrderRequest) -> OrderAck:
        exchange_symbol = to_exchange_symbol(req.symbol)
        body: dict[str, Any] = {
            "symbol": exchange_symbol,
            "side": req.side.value,
            "orderType": req.order_type.value,
        }
        if req.order_type is OrderType.LIMIT:
            body["force"] = req.time_in_force.value
            body["price"] = _num(req.price)
        body["size"] = _num(req.quantity)
        body["triggerType"] = req.trigger_type
        body["triggerPrice"] = _num(req.trigger_price)
        body["clientOid"] = req.client_oid
        body["planType"] = "normal"
        data = await self.transport.request(
            "POST",
            "/api/v2/spot/trade/place-plan-order",
            body=body,
            auth=True,
            retry=False,
        )
        exchange_order_id = str(data.get("orderId", "") or "")
        self._remember_symbol(req.symbol, req.client_oid, exchange_order_id or None)
        return OrderAck(
            accepted=True,
            client_oid=req.client_oid,
            exchange_order_id=exchange_order_id or None,
            status=OrderStatus.OPEN,
        )

    async def modify_plan_order(self, req: ModifyPlanOrderRequest) -> OrderAck:
        if not req.ref.exchange_order_id:
            raise ExchangeRejected(
                "invalid_request", "modify plan order requires exchange order id"
            )
        body: dict[str, Any] = {"orderId": req.ref.exchange_order_id}
        if req.new_price is not None:
            body["newPrice"] = _num(req.new_price)
        if req.new_quantity is not None:
            body["newSize"] = _num(req.new_quantity)
        if req.new_trigger_price is not None:
            body["newTriggerPrice"] = _num(req.new_trigger_price)
        if len(body) == 1:
            raise ExchangeRejected("invalid_request", "nothing to modify")
        data = await self.transport.request(
            "POST",
            "/api/v2/spot/trade/modify-plan-order",
            body=body,
            auth=True,
            retry=False,
        )
        exchange_order_id = (
            str(data.get("orderId", "") or "") if isinstance(data, dict) else ""
        ) or req.ref.exchange_order_id
        return OrderAck(
            accepted=True,
            client_oid=req.ref.client_oid,
            exchange_order_id=exchange_order_id,
            status=OrderStatus.OPEN,
        )

    async def cancel_plan_order(self, req: CancelOrderRequest) -> OrderAck:
        if not req.ref.exchange_order_id:
            raise ExchangeRejected(
                "invalid_request", "cancel plan order requires exchange order id"
            )
        body = {"orderId": req.ref.exchange_order_id}
        data = await self.transport.request(
            "POST",
            "/api/v2/spot/trade/cancel-plan-order",
            body=body,
            auth=True,
            retry=False,
        )
        exchange_order_id = (
            str(data.get("orderId", "") or "") if isinstance(data, dict) else ""
        ) or req.ref.exchange_order_id
        return OrderAck(
            accepted=True,
            client_oid=req.ref.client_oid,
            exchange_order_id=exchange_order_id,
            status=OrderStatus.CANCELED,
        )

    # ---- queries ---------------------------------------------------------
    async def order_info(self, ref: OrderRef, *, is_plan: bool = False) -> OrderState:
        if is_plan:
            return await self._plan_order_info(ref)
        return await self._regular_order_info(ref)

    async def _regular_order_info(self, ref: OrderRef) -> OrderState:
        mapped = self._order_symbols.get(ref.client_oid) or (
            self._order_symbols.get(ref.exchange_order_id) if ref.exchange_order_id else None
        )
        candidates = [mapped] if mapped else list(self.symbols)
        last_error: Exception | None = None
        for symbol in candidates:
            params: dict[str, Any] = {"symbol": to_exchange_symbol(symbol)}
            if ref.client_oid:
                params["clientOid"] = ref.client_oid
            elif ref.exchange_order_id:
                params["orderId"] = ref.exchange_order_id
            else:
                raise ExchangeRejected(
                    "invalid_request", "order_info requires clientOid or orderId"
                )
            try:
                data = await self.transport.request(
                    "GET",
                    "/api/v2/spot/trade/orderInfo",
                    params=params,
                    auth=True,
                )
            except ExchangeRejected as exc:
                last_error = exc
                continue
            if isinstance(data, dict) and data.get("orderId"):
                canonical = from_exchange_symbol(
                    str(data.get("symbol") or to_exchange_symbol(symbol))
                )
                return parse_order_state(data, canonical)
        if last_error is not None:
            if getattr(last_error, "code", None) in ("43001", "40034"):
                raise ExchangeRejected(
                    "order_not_found",
                    f"order not found: {ref.client_oid or ref.exchange_order_id}",
                ) from last_error
            raise last_error
        raise ExchangeRejected(
            "order_not_found",
            f"order not found: {ref.client_oid or ref.exchange_order_id}",
        )

    async def _plan_order_info(self, ref: OrderRef) -> OrderState:
        params: dict[str, Any] = {}
        if ref.exchange_order_id:
            params["orderId"] = ref.exchange_order_id
        elif ref.client_oid:
            params["clientOid"] = ref.client_oid
        else:
            raise ExchangeRejected("invalid_request", "order_info requires clientOid or orderId")
        data = await self.transport.request(
            "GET",
            "/api/v2/spot/trade/current-plan-order",
            params=params,
            auth=True,
        )
        rows = data if isinstance(data, list) else ([data] if data else [])
        match = None
        for row in rows:
            if not isinstance(row, dict):
                continue
            if ref.client_oid and str(row.get("clientOid", "")) == ref.client_oid:
                match = row
                break
        if match is None and ref.exchange_order_id:
            for row in rows:
                if isinstance(row, dict) and str(row.get("orderId", "")) == (ref.exchange_order_id):
                    match = row
                    break
        if match is None:
            raise ExchangeRejected(
                "order_not_found",
                f"plan order not found: {ref.client_oid or ref.exchange_order_id}",
            )
        canonical = from_exchange_symbol(str(match["symbol"]))
        return parse_order_state(match, canonical, is_plan=True)

    async def open_orders(self, symbol: str | None = None) -> list[OrderState]:
        params = {"symbol": to_exchange_symbol(symbol)} if symbol else None
        plain = await self.transport.request(
            "GET",
            "/api/v2/spot/trade/unfilled-orders",
            params=params,
            auth=True,
        )
        plans = await self.transport.request(
            "GET",
            "/api/v2/spot/trade/current-plan-order",
            params=params,
            auth=True,
        )
        states: list[OrderState] = []
        for row in plain if isinstance(plain, list) else []:
            if isinstance(row, dict) and row.get("orderId"):
                canonical = from_exchange_symbol(str(row["symbol"]))
                states.append(parse_order_state(row, canonical))
        for row in plans if isinstance(plans, list) else []:
            if isinstance(row, dict) and row.get("orderId"):
                canonical = from_exchange_symbol(str(row["symbol"]))
                states.append(parse_order_state(row, canonical, is_plan=True))
        return states

    async def recent_orders(
        self,
        symbol: str,
        *,
        start_time: datetime,
        end_time: datetime | None = None,
        limit: int = 100,
    ) -> list[OrderState]:
        params: dict[str, Any] = {
            "symbol": to_exchange_symbol(symbol),
            "startTime": _to_ms(start_time),
            "limit": str(limit),
        }
        if end_time is not None:
            params["endTime"] = _to_ms(end_time)
        data = await self.transport.request(
            "GET",
            "/api/v2/spot/trade/history-orders",
            params=params,
            auth=True,
        )
        states: list[OrderState] = []
        for row in data if isinstance(data, list) else []:
            if isinstance(row, dict) and row.get("orderId"):
                canonical = from_exchange_symbol(str(row["symbol"]))
                states.append(parse_order_state(row, canonical))
        return states

    async def recent_fills(
        self,
        symbol: str | None = None,
        *,
        start_time: datetime,
        limit: int = 100,
    ) -> list[FillState]:
        params: dict[str, Any] = {
            "startTime": _to_ms(start_time),
            "limit": str(limit),
        }
        if symbol is not None:
            params["symbol"] = to_exchange_symbol(symbol)
        data = await self.transport.request(
            "GET",
            "/api/v2/spot/trade/fills",
            params=params,
            auth=True,
        )
        fills: list[FillState] = []
        for row in data if isinstance(data, list) else []:
            if isinstance(row, dict) and row.get("tradeId"):
                if symbol is not None:
                    canonical = symbol
                else:
                    try:
                        canonical = from_exchange_symbol(str(row["symbol"]))
                    except ValueError:
                        canonical = str(row["symbol"])
                fills.append(parse_fill(row, canonical))
        return fills

    async def plan_sub_orders(self, ref: OrderRef) -> list[OrderState]:
        if not ref.exchange_order_id:
            raise ExchangeRejected("invalid_request", "plan_sub_orders requires plan order id")
        data = await self.transport.request(
            "GET",
            "/api/v2/spot/trade/plan-sub-order",
            params={"planOrderId": ref.exchange_order_id},
            auth=True,
        )
        states: list[OrderState] = []
        for row in data if isinstance(data, list) else []:
            if isinstance(row, dict) and row.get("orderId"):
                canonical = from_exchange_symbol(str(row["symbol"]))
                states.append(parse_order_state(row, canonical))
        return states

    # ---- streams ---------------------------------------------------------
    async def market_stream(
        self, symbol: str, channels: Sequence[str]
    ) -> AsyncIterator[MarketEvent]:
        exchange_symbol = to_exchange_symbol(symbol)
        channel_map = {
            "ticker": "ticker",
            "orderbook": "books",
            "books": "books",
            "trade": "trade",
        }
        args: list[dict[str, str]] = []
        for name in channels:
            channel = channel_map.get(name)
            if channel is None:
                raise ValueError(f"unsupported market stream channel: {name}")
            args.append({"instType": "SPOT", "channel": channel, "instId": exchange_symbol})
        kwargs: dict[str, Any] = {}
        if self._connect is not None:
            kwargs["connect"] = self._connect
        async for message in stream_public(args, **kwargs):
            arg = message.get("arg") or {}
            channel = str(arg.get("channel", ""))
            data = message.get("data")
            rows = data if isinstance(data, list) else [data]
            for row in rows:
                if not isinstance(row, dict):
                    continue
                canonical = _ws_symbol(row.get("instId"), symbol)
                if channel == "ticker":
                    normalized = dict(row)
                    normalized.setdefault("symbol", row.get("instId", exchange_symbol))
                    yield MarketEvent(
                        kind="ticker", symbol=canonical, ticker=parse_ticker(normalized)
                    )
                elif channel in ("books", "books5", "books15", "orderbook"):
                    yield MarketEvent(
                        kind="orderbook",
                        symbol=canonical,
                        orderbook=parse_orderbook(row, canonical),
                    )
                elif channel == "trade":
                    yield MarketEvent(
                        kind="trade",
                        symbol=canonical,
                        trade=Trade(
                            symbol=canonical,
                            price=Decimal(str(row["price"])),
                            quantity=Decimal(str(row["size"])),
                            ts=_from_ms(row["ts"]),
                        ),
                    )

    async def private_stream(self) -> AsyncIterator[PrivateEvent]:
        api_key = self.transport.api_key
        secret = self.transport.secret
        passphrase = self.transport.passphrase
        if not (api_key and secret and passphrase):
            raise ExchangeTransportError("API credentials are required for the private websocket")
        subscriptions = [
            {"instType": "SPOT", "channel": "order", "instId": "default"},
            {"instType": "SPOT", "channel": "fill", "instId": "default"},
            {"instType": "SPOT", "channel": "account", "instId": "default"},
        ]
        kwargs: dict[str, Any] = {}
        if self._connect is not None:
            kwargs["connect"] = self._connect
        default_symbol = self.symbols[0] if self.symbols else ""
        async for message in stream_private(api_key, secret, passphrase, subscriptions, **kwargs):
            arg = message.get("arg") or {}
            channel = arg.get("channel")
            data = message.get("data")
            rows = data if isinstance(data, list) else [data]
            if channel == "order":
                for row in rows:
                    if not isinstance(row, dict):
                        continue
                    canonical = _ws_symbol(row.get("instId") or row.get("symbol"), default_symbol)
                    yield PrivateEvent(kind="order", order=parse_order_state(row, canonical))
            elif channel == "fill":
                for row in rows:
                    if not isinstance(row, dict):
                        continue
                    normalized = dict(row)
                    if "cTime" not in normalized or normalized["cTime"] in (None, ""):
                        fallback = row.get("ts") or int(datetime.now(UTC).timestamp() * _MS)
                        normalized["cTime"] = fallback
                    canonical = _ws_symbol(row.get("instId") or row.get("symbol"), default_symbol)
                    yield PrivateEvent(kind="fill", fill=parse_fill(normalized, canonical))
            elif channel == "account":
                balances: list[Balance] = []
                for row in rows:
                    if not isinstance(row, dict) or "coin" not in row or "available" not in row:
                        continue
                    balances.append(
                        Balance(
                            asset=str(row["coin"]),
                            available=Decimal(str(row["available"])),
                            frozen=Decimal(str(row.get("frozen", "0"))),
                        )
                    )
                if balances:
                    yield PrivateEvent(kind="account", balances=tuple(balances))
