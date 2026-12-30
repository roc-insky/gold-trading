"""Bitget classic spot adapter (market data, orders, plan orders, history)."""

from __future__ import annotations

from collections.abc import AsyncIterator, Callable, Sequence
from dataclasses import replace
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
    extract_order_list,
    from_exchange_symbol,
    map_plan_trigger_status,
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
_ORDER_NOT_FOUND_CODES = frozenset({"43001", "40109"})
_PLAN_NOT_FOUND_CODES = frozenset({"43001", "43025"})
_PLAN_TRIGGER_TYPES = {
    "market_price": "mark_price",
    "mark_price": "mark_price",
    "fill_price": "fill_price",
}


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


def _ws_symbol(raw: Any, default: str | None = None) -> str | None:
    """Resolve a websocket symbol; unknown symbols are ignored, not guessed."""
    if not raw:
        return default
    text = str(raw)
    if "/" in text:
        return text
    try:
        return from_exchange_symbol(text)
    except ValueError:
        return None


def _require_order_id(data: Any, context: str) -> str:
    order_id = str(data.get("orderId", "") or "") if isinstance(data, dict) else ""
    if not order_id:
        raise ExchangeRejected("invalid_response", f"{context}: response has no orderId")
    return order_id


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
    async def add_symbol(self, symbol: str, rules: SymbolRules) -> None:
        """Track a newly added pair without restarting the adapter.

        The public market-data gateway subscribes to the first/configured set
        of pairs; a new pair's rules are cached here so metadata and order
        paths work immediately, and the engine restarts the gateway for the
        pair to receive streaming ticks.
        """
        if symbol not in self.symbols:
            self.symbols = (*self.symbols, symbol)
        register_symbol(symbol)
        self._rules_cache[symbol] = rules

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
        rules = parse_symbol_rules(rows[0], canonical=symbol)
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
        balances = {
            str(row["coin"]): Balance(
                asset=str(row["coin"]),
                available=Decimal(str(row["available"])),
                frozen=Decimal(str(row["frozen"])),
            )
            for row in rows
        }
        # Bitget omits zero-balance coins from this endpoint. Tracked pair
        # assets are authoritative zeros when absent, so the risk layer can
        # compute exposure instead of treating the snapshot as missing.
        for symbol in self.symbols:
            base_asset, quote_asset = symbol.split("/", 1)
            for asset in (base_asset, quote_asset):
                balances.setdefault(
                    asset,
                    Balance(asset=asset, available=Decimal("0"), frozen=Decimal("0")),
                )
        return AccountSnapshot(balances=tuple(balances.values()), fetched_at=datetime.now(UTC))

    async def ticker(self, symbol: str) -> Ticker:
        exchange_symbol = to_exchange_symbol(symbol)
        data = await self.transport.request(
            "GET",
            "/api/v2/spot/market/tickers",
            params={"symbol": exchange_symbol},
        )
        rows = data if isinstance(data, list) else [data]
        return parse_ticker(rows[0], symbol)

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
        exchange_order_id = _require_order_id(data, "place_order")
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
        body: dict[str, Any] = {
            "symbol": to_exchange_symbol(req.symbol),
            "newClientOid": req.new_client_oid,
            "price": _num(req.new_price),
            "size": _num(req.new_quantity),
        }
        if req.ref.exchange_order_id:
            body["orderId"] = req.ref.exchange_order_id
        elif req.ref.client_oid:
            body["clientOid"] = req.ref.client_oid
        else:
            raise ExchangeRejected("invalid_request", "replace requires clientOid or orderId")
        data = await self.transport.request(
            "POST",
            "/api/v2/spot/trade/cancel-replace-order",
            body=body,
            auth=True,
            retry=False,
        )
        if isinstance(data, dict) and str(data.get("success", "")).lower() == "failure":
            raise ExchangeRejected("replace_failed", str(data.get("msg") or "replace failed"))
        exchange_order_id = _require_order_id(data, "replace_order")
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
        trigger_type = _PLAN_TRIGGER_TYPES.get(req.trigger_type)
        if trigger_type is None:
            raise ExchangeRejected(
                "invalid_request", f"unsupported plan trigger type: {req.trigger_type}"
            )
        body: dict[str, Any] = {
            "symbol": exchange_symbol,
            "side": req.side.value,
            "orderType": req.order_type.value,
            "triggerType": trigger_type,
            "triggerPrice": _num(req.trigger_price),
            "planType": "amount",
            "size": _num(req.quantity),
            "clientOid": req.client_oid,
        }
        if req.order_type is OrderType.LIMIT:
            body["executePrice"] = _num(req.price)
        data = await self.transport.request(
            "POST",
            "/api/v2/spot/trade/place-plan-order",
            body=body,
            auth=True,
            retry=False,
        )
        exchange_order_id = _require_order_id(data, "place_plan_order")
        self._remember_symbol(req.symbol, req.client_oid, exchange_order_id or None)
        return OrderAck(
            accepted=True,
            client_oid=req.client_oid,
            exchange_order_id=exchange_order_id or None,
            status=OrderStatus.OPEN,
        )

    async def modify_plan_order(self, req: ModifyPlanOrderRequest) -> OrderAck:
        if req.new_price is None and req.new_quantity is None and req.new_trigger_price is None:
            raise ExchangeRejected("invalid_request", "nothing to modify")
        current = await self._plan_order_info(req.ref)
        trigger_price = (
            req.new_trigger_price if req.new_trigger_price is not None else current.trigger_price
        )
        if trigger_price is None:
            raise ExchangeRejected("invalid_request", "modify plan order requires trigger price")
        body: dict[str, Any] = {
            "orderId": current.exchange_order_id,
            "triggerPrice": _num(trigger_price),
            "orderType": current.order_type.value,
            "size": _num(req.new_quantity if req.new_quantity is not None else current.quantity),
        }
        if current.order_type is OrderType.LIMIT:
            price = req.new_price if req.new_price is not None else current.price
            if price is None:
                raise ExchangeRejected("invalid_request", "modify limit plan requires price")
            body["executePrice"] = _num(price)
        data = await self.transport.request(
            "POST",
            "/api/v2/spot/trade/modify-plan-order",
            body=body,
            auth=True,
            retry=False,
        )
        exchange_order_id = _require_order_id(data, "modify_plan_order")
        return OrderAck(
            accepted=True,
            client_oid=req.ref.client_oid,
            exchange_order_id=exchange_order_id,
            status=OrderStatus.OPEN,
        )

    async def cancel_plan_order(self, req: CancelOrderRequest) -> OrderAck:
        body: dict[str, Any] = {}
        if req.ref.exchange_order_id:
            body["orderId"] = req.ref.exchange_order_id
        elif req.ref.client_oid:
            body["clientOid"] = req.ref.client_oid
        else:
            raise ExchangeRejected(
                "invalid_request", "cancel plan order requires clientOid or orderId"
            )
        data = await self.transport.request(
            "POST",
            "/api/v2/spot/trade/cancel-plan-order",
            body=body,
            auth=True,
            retry=False,
        )
        if isinstance(data, dict):
            result = str(data.get("result", "") or "").lower()
            if result == "failure":
                raise ExchangeRejected(
                    "cancel_failed", str(data.get("msg", "") or "cancel plan order failed")
                )
            exchange_order_id = str(data.get("orderId", "") or "")
        else:
            exchange_order_id = ""
        exchange_order_id = exchange_order_id or (req.ref.exchange_order_id or "")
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
        params: dict[str, Any] = {}
        if ref.exchange_order_id:
            params["orderId"] = ref.exchange_order_id
        elif ref.client_oid:
            params["clientOid"] = ref.client_oid
        else:
            raise ExchangeRejected("invalid_request", "order_info requires clientOid or orderId")
        try:
            data = await self.transport.request(
                "GET",
                "/api/v2/spot/trade/orderInfo",
                params=params,
                auth=True,
            )
        except ExchangeRejected as exc:
            if exc.code in _ORDER_NOT_FOUND_CODES:
                raise ExchangeRejected(
                    "order_not_found",
                    f"order not found: {ref.client_oid or ref.exchange_order_id}",
                ) from exc
            raise
        rows = extract_order_list(data)
        match: dict[str, Any] | None = None
        for row in rows:
            order_id = str(row.get("orderId", "") or "")
            client_oid = str(row.get("clientOid", "") or "")
            if ref.exchange_order_id and order_id == ref.exchange_order_id:
                match = row
                break
            if ref.client_oid and client_oid == ref.client_oid:
                match = row
                break
        if match is None and len(rows) == 1:
            match = rows[0]
        if match is None:
            raise ExchangeRejected(
                "order_not_found",
                f"order not found: {ref.client_oid or ref.exchange_order_id}",
            )
        raw_symbol = str(match.get("symbol", "") or "")
        if raw_symbol:
            canonical = from_exchange_symbol(raw_symbol)
        else:
            canonical = (
                self._order_symbols.get(ref.client_oid)
                or self._order_symbols.get(ref.exchange_order_id or "")
                or (self.symbols[0] if self.symbols else "")
            )
        self._remember_symbol(canonical, ref.client_oid, match.get("orderId"))
        state = parse_order_state(match, canonical)
        return state

    async def _plan_order_info(self, ref: OrderRef) -> OrderState:
        if not ref.exchange_order_id and not ref.client_oid:
            raise ExchangeRejected("invalid_request", "order_info requires clientOid or orderId")
        mapped = self._order_symbols.get(ref.client_oid) or (
            self._order_symbols.get(ref.exchange_order_id) if ref.exchange_order_id else None
        )
        candidates = [mapped] if mapped else list(self.symbols)
        last_error: ExchangeRejected | None = None
        for symbol in candidates:
            for path in (
                "/api/v2/spot/trade/current-plan-order",
                "/api/v2/spot/trade/history-plan-order",
            ):
                try:
                    rows = await self._fetch_plan_rows(path, symbol)
                except ExchangeRejected as exc:
                    last_error = exc
                    continue
                match = self._match_plan(rows, ref)
                if match is not None:
                    canonical = from_exchange_symbol(
                        str(match.get("symbol") or to_exchange_symbol(symbol))
                    )
                    self._remember_symbol(
                        canonical, ref.client_oid, str(match.get("orderId", "") or "")
                    )
                    return parse_order_state(match, canonical, is_plan=True)
        if last_error is not None and last_error.code not in _PLAN_NOT_FOUND_CODES:
            raise last_error
        raise ExchangeRejected(
            "order_not_found",
            f"plan order not found: {ref.client_oid or ref.exchange_order_id}",
        )

    @staticmethod
    def _match_plan(rows: list[dict[str, Any]], ref: OrderRef) -> dict[str, Any] | None:
        for row in rows:
            order_id = str(row.get("orderId", "") or "")
            client_oid = str(row.get("clientOid", "") or "")
            if ref.exchange_order_id and order_id == ref.exchange_order_id:
                return row
            if ref.client_oid and client_oid == ref.client_oid:
                return row
        return None

    async def _fetch_plan_rows(
        self, path: str, symbol: str, *, limit: int = 100
    ) -> list[dict[str, Any]]:
        """Fetch plan orders, following Bitget's ``nextFlag``/``idLessThan`` pagination."""
        rows: list[dict[str, Any]] = []
        params: dict[str, Any] = {
            "symbol": to_exchange_symbol(symbol),
            "limit": str(limit),
        }
        for _ in range(20):
            data = await self.transport.request(
                "GET",
                path,
                params=dict(params),
                auth=True,
            )
            rows.extend(extract_order_list(data))
            if not isinstance(data, dict):
                break
            next_flag = data.get("nextFlag")
            id_less_than = data.get("idLessThan")
            if not next_flag or not id_less_than:
                break
            params["idLessThan"] = str(id_less_than)
        return rows

    async def open_orders(self, symbol: str | None = None) -> list[OrderState]:
        states: list[OrderState] = []
        symbols = [symbol] if symbol else list(self.symbols)
        for item in symbols:
            exchange_symbol = to_exchange_symbol(item)
            plain = await self.transport.request(
                "GET",
                "/api/v2/spot/trade/unfilled-orders",
                params={"symbol": exchange_symbol},
                auth=True,
            )
            for row in extract_order_list(plain):
                if not row.get("orderId"):
                    continue
                canonical = from_exchange_symbol(str(row.get("symbol") or exchange_symbol))
                states.append(parse_order_state(row, canonical))
            for row in await self._fetch_plan_rows("/api/v2/spot/trade/current-plan-order", item):
                if not row.get("orderId"):
                    continue
                canonical = from_exchange_symbol(str(row.get("symbol") or exchange_symbol))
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
        exchange_symbol = to_exchange_symbol(symbol)
        for row in extract_order_list(data):
            if not row.get("orderId"):
                continue
            canonical = from_exchange_symbol(str(row.get("symbol") or exchange_symbol))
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
        for row in extract_order_list(data):
            if not row.get("tradeId"):
                continue
            if symbol is not None:
                canonical = symbol
            else:
                raw_symbol = str(row.get("symbol", "") or "")
                try:
                    canonical = from_exchange_symbol(raw_symbol)
                except ValueError:
                    canonical = raw_symbol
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
        plan_state: OrderState | None = None
        try:
            plan_state = await self._plan_order_info(ref)
        except ExchangeRejected:
            plan_state = None
        states: list[OrderState] = []
        for row in extract_order_list(data):
            if not row:
                continue
            child_id = str(row.get("orderId", "") or "")
            child: OrderState | None = None
            if child_id:
                try:
                    child = await self._regular_order_info(
                        OrderRef(order_id="", client_oid="", exchange_order_id=child_id)
                    )
                except ExchangeRejected as exc:
                    if exc.code != "order_not_found":
                        raise
            if child is None:
                if plan_state is None:
                    continue
                raw_status = str(row.get("status", "") or "")
                status = map_plan_trigger_status(raw_status) if raw_status else OrderStatus.OPEN
                row_price = row.get("price")
                price = Decimal(str(row_price)) if row_price not in (None, "") else plan_state.price
                row_type = str(row.get("type", "") or "")
                order_type = (
                    OrderType(row_type)
                    if row_type in (OrderType.LIMIT.value, OrderType.MARKET.value)
                    else plan_state.order_type
                )
                child = replace(
                    plan_state,
                    exchange_order_id=child_id or plan_state.exchange_order_id,
                    client_oid="",
                    price=price,
                    order_type=order_type,
                    filled_qty=Decimal("0"),
                    avg_fill_price=Decimal("0"),
                    status=status,
                    exchange_status=raw_status,
                    is_plan=False,
                )
            states.append(
                replace(
                    child,
                    parent_exchange_order_id=ref.exchange_order_id,
                    is_plan=False,
                )
            )
        return states

    # ---- streams ---------------------------------------------------------
    async def market_stream(
        self, symbol: str, channels: Sequence[str]
    ) -> AsyncIterator[MarketEvent]:
        exchange_symbol = to_exchange_symbol(symbol)
        channel_map = {
            "ticker": "ticker",
            "orderbook": "books5",
            "books": "books5",
            "books5": "books5",
            "books15": "books15",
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
                if canonical is None:
                    continue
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
            {"instType": "SPOT", "channel": "orders", "instId": "default"},
            {"instType": "SPOT", "channel": "fill", "instId": "default"},
            {"instType": "SPOT", "channel": "account", "coin": "default"},
        ]
        kwargs: dict[str, Any] = {}
        if self._connect is not None:
            kwargs["connect"] = self._connect
        async for message in stream_private(api_key, secret, passphrase, subscriptions, **kwargs):
            arg = message.get("arg") or {}
            channel = arg.get("channel")
            data = message.get("data")
            rows = data if isinstance(data, list) else [data]
            if channel == "orders":
                for row in rows:
                    if not isinstance(row, dict):
                        continue
                    canonical = _ws_symbol(row.get("instId") or row.get("symbol"))
                    if canonical is None:
                        continue
                    yield PrivateEvent(kind="order", order=parse_order_state(row, canonical))
            elif channel == "fill":
                for row in rows:
                    if not isinstance(row, dict):
                        continue
                    normalized = dict(row)
                    if "cTime" not in normalized or normalized["cTime"] in (None, ""):
                        fallback = row.get("ts") or int(datetime.now(UTC).timestamp() * _MS)
                        normalized["cTime"] = fallback
                    canonical = _ws_symbol(row.get("instId") or row.get("symbol"))
                    if canonical is None:
                        continue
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
