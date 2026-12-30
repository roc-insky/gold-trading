"""Deterministic in-memory ExchangeAdapter implementation for tests."""

from __future__ import annotations

import asyncio
import uuid
from collections import deque
from collections.abc import AsyncIterator, Callable, Sequence
from dataclasses import replace
from datetime import UTC, datetime
from decimal import Decimal

from gridbot.domain.types import (
    AccountSnapshot,
    Balance,
    BookLevel,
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
    PlaceOrderRequest,
    PlanOrderRequest,
    PrivateEvent,
    ReplaceOrderRequest,
    Side,
    SymbolRules,
    Ticker,
)
from gridbot.execution.protocol import ExchangeRejected, ExchangeTransportError

_ZERO = Decimal("0")
_TERMINAL = frozenset(
    {
        OrderStatus.FILLED,
        OrderStatus.CANCELED,
        OrderStatus.REJECTED,
        OrderStatus.EXPIRED,
    }
)
DEFAULT_SYMBOL = "USDGO/USDT"


def _utcnow() -> datetime:
    return datetime.now(UTC)


def _dec(value: Decimal | str | int) -> Decimal:
    return value if isinstance(value, Decimal) else Decimal(str(value))


def _level(value: BookLevel | tuple[Decimal, Decimal] | tuple[str, str]) -> BookLevel:
    if isinstance(value, BookLevel):
        return value
    price, quantity = value
    return BookLevel(_dec(price), _dec(quantity))


class FakeAdapter:
    """In-memory adapter with scriptable market data, faults, and fills."""

    def __init__(self, *, clock: Callable[[], datetime] | None = None) -> None:
        self.name = "fake"
        self.capabilities = Capabilities(
            plan_orders=True,
            cancel_replace=True,
            batch_orders=True,
            ws_private=True,
            ws_public=True,
            plan_sub_orders=True,
        )
        self.clock = clock or _utcnow
        self.last_rate_limit: dict[str, str] = {}
        self.balances: dict[str, Balance | Decimal | str] = {
            "USDT": Balance("USDT", Decimal("100"), _ZERO),
            "USDGO": Balance("USDGO", _ZERO, _ZERO),
        }
        self._rules: dict[str, SymbolRules] = {
            DEFAULT_SYMBOL: SymbolRules(
                symbol=DEFAULT_SYMBOL,
                base_asset="USDGO",
                quote_asset="USDT",
                price_tick=Decimal("0.0001"),
                price_precision=4,
                quantity_precision=4,
                min_trade_usdt=Decimal("1"),
                min_trade_amount=_ZERO,
                max_limit_amount=Decimal("20000000"),
                max_market_amount=Decimal("1000000"),
            )
        }
        self._fee_rates: dict[str, FeeRates] = {}
        self._tickers: dict[str, Ticker] = {}
        self._orderbooks: dict[str, OrderBook] = {}
        self._candles: dict[str, list[Candle]] = {}
        self._orders: dict[str, OrderState] = {}
        self._plan_orders: dict[str, OrderState] = {}
        self._fills: list[FillState] = []
        self._reject_queue: deque[tuple[str, str]] = deque()
        self._timeout_remaining = 0
        self._market_backlog: list[tuple[int, MarketEvent]] = []
        self._market_seq = 0
        self._market_queues: dict[str, list[asyncio.Queue[tuple[int, MarketEvent] | None]]] = {}
        self._market_consumed: dict[str, int] = {}
        self._private_queue: asyncio.Queue[PrivateEvent | None] = asyncio.Queue()
        self._closed = False

    # ---- lifecycle -------------------------------------------------------
    async def start(self) -> None:
        self._closed = False

    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        for queues in self._market_queues.values():
            for queue in queues:
                queue.put_nowait(None)
        self._private_queue.put_nowait(None)

    # ---- script helpers --------------------------------------------------
    def set_symbol_rules(self, rules: SymbolRules) -> None:
        self._rules[rules.symbol] = rules

    async def add_symbol(self, symbol: str, rules: SymbolRules) -> None:
        self._rules[symbol] = rules
        for asset in (rules.base_asset, rules.quote_asset):
            self.balances.setdefault(asset, Balance(asset, _ZERO, _ZERO))

    def set_ticker(
        self,
        last: Decimal | str | int,
        bid: Decimal | str | int | None = None,
        ask: Decimal | str | int | None = None,
        *,
        symbol: str = DEFAULT_SYMBOL,
    ) -> Ticker:
        last_d = _dec(last)
        ticker = Ticker(
            symbol=symbol,
            last=last_d,
            bid=last_d if bid is None else _dec(bid),
            ask=last_d if ask is None else _dec(ask),
            high_24h=_ZERO,
            low_24h=_ZERO,
            ts=self.clock(),
        )
        self._tickers[symbol] = ticker
        return ticker

    def set_orderbook(
        self,
        bids: Sequence[BookLevel | tuple],
        asks: Sequence[BookLevel | tuple],
        *,
        symbol: str = DEFAULT_SYMBOL,
    ) -> OrderBook:
        book = OrderBook(
            symbol=symbol,
            bids=tuple(_level(b) for b in bids),
            asks=tuple(_level(a) for a in asks),
            ts=self.clock(),
        )
        self._orderbooks[symbol] = book
        return book

    def set_balance(
        self,
        asset: str,
        available: Decimal | str | int,
        frozen: Decimal | str | int = 0,
    ) -> None:
        self.balances[asset] = Balance(asset, _dec(available), _dec(frozen))

    def set_candles(self, symbol: str, candles: Sequence[Candle]) -> None:
        self._candles[symbol] = list(candles)

    def set_fee_rates(
        self,
        symbol: str,
        maker: Decimal | str | int = 0,
        taker: Decimal | str | int = 0,
    ) -> FeeRates:
        rates = FeeRates(symbol, _dec(maker), _dec(taker), "fake", self.clock())
        self._fee_rates[symbol] = rates
        return rates

    def reject_next_place(self, code: str = "40008", message: str = "insufficient balance") -> None:
        self._reject_queue.append((code, message))

    def timeout_next_place(self, count: int = 1) -> None:
        self._timeout_remaining += count

    def push_market(self, event: MarketEvent) -> None:
        if self._closed:
            return
        self._market_seq += 1
        item = (self._market_seq, event)
        self._market_backlog.append(item)
        for queue in self._market_queues.get(event.symbol, []):
            queue.put_nowait(item)

    def push_private(self, event: PrivateEvent) -> None:
        if not self._closed:
            self._private_queue.put_nowait(event)

    # ---- market data -----------------------------------------------------
    async def symbol_rules(self, symbol: str) -> SymbolRules:
        try:
            return self._rules[symbol]
        except KeyError as exc:
            raise ExchangeRejected("symbol_not_found", f"unknown symbol {symbol}") from exc

    async def fee_rates(self, symbol: str) -> FeeRates:
        return self._fee_rates.get(symbol, FeeRates(symbol, _ZERO, _ZERO, "fake", self.clock()))

    async def account_snapshot(self) -> AccountSnapshot:
        balances = tuple(
            self._normalize_balance(asset, value) for asset, value in self.balances.items()
        )
        return AccountSnapshot(balances=balances, fetched_at=self.clock())

    @staticmethod
    def _normalize_balance(asset: str, value: Balance | Decimal | str) -> Balance:
        if isinstance(value, Balance):
            return value
        return Balance(asset, _dec(value), _ZERO)

    async def ticker(self, symbol: str) -> Ticker:
        known = self._tickers.get(symbol)
        if known is not None:
            return known
        return Ticker(
            symbol=symbol,
            last=Decimal("1.0008"),
            bid=Decimal("1.0007"),
            ask=Decimal("1.0009"),
            high_24h=_ZERO,
            low_24h=_ZERO,
            ts=self.clock(),
        )

    async def orderbook(self, symbol: str, depth: int = 5) -> OrderBook:
        book = self._orderbooks.get(symbol)
        if book is None:
            book = OrderBook(
                symbol=symbol,
                bids=(BookLevel(Decimal("1.0007"), Decimal("1000")),),
                asks=(BookLevel(Decimal("1.0009"), Decimal("1000")),),
                ts=self.clock(),
            )
        return OrderBook(
            symbol=book.symbol,
            bids=book.bids[:depth],
            asks=book.asks[:depth],
            ts=book.ts,
        )

    async def candles(self, symbol: str, granularity: str, limit: int = 200) -> list[Candle]:
        return list(self._candles.get(symbol, []))[:limit]

    # ---- orders ----------------------------------------------------------
    def _consume_fault(self) -> None:
        if self._reject_queue:
            code, message = self._reject_queue.popleft()
            raise ExchangeRejected(code, message)
        if self._timeout_remaining > 0:
            self._timeout_remaining -= 1
            raise ExchangeTransportError("fake timeout")

    @staticmethod
    def _fee_currency(symbol: str, side: Side) -> str:
        base, quote = symbol.split("/", 1)
        return base if side is Side.BUY else quote

    def _new_id(self, prefix: str) -> str:
        return f"{prefix}-{uuid.uuid4().hex[:16]}"

    async def place_order(self, req: PlaceOrderRequest) -> OrderAck:
        await asyncio.sleep(0)
        self._consume_fault()
        if req.client_oid in self._orders or req.client_oid in self._plan_orders:
            raise ExchangeRejected("duplicate_client_oid", f"duplicate client_oid {req.client_oid}")
        now = self.clock()
        state = OrderState(
            exchange_order_id=self._new_id("fake"),
            client_oid=req.client_oid,
            symbol=req.symbol,
            side=req.side,
            order_type=req.order_type,
            price=req.price,
            quantity=req.quantity,
            filled_qty=_ZERO,
            avg_fill_price=_ZERO,
            fee=_ZERO,
            fee_currency=self._fee_currency(req.symbol, req.side),
            status=OrderStatus.OPEN,
            exchange_status="live",
            created_at=now,
            updated_at=now,
        )
        self._orders[req.client_oid] = state
        return OrderAck(
            accepted=True,
            client_oid=req.client_oid,
            exchange_order_id=state.exchange_order_id,
            status=state.status,
        )

    def _lookup(self, ref: OrderRef, *, is_plan: bool) -> OrderState:
        table = self._plan_orders if is_plan else self._orders
        if ref.client_oid in table:
            return table[ref.client_oid]
        if ref.exchange_order_id:
            for state in table.values():
                if state.exchange_order_id == ref.exchange_order_id:
                    return state
        raise ExchangeRejected("order_not_found", f"order not found: {ref.order_id}")

    async def cancel_order(self, req: CancelOrderRequest) -> OrderAck:
        state = self._lookup(req.ref, is_plan=False)
        if state.status in _TERMINAL:
            return OrderAck(
                accepted=True,
                client_oid=state.client_oid,
                exchange_order_id=state.exchange_order_id,
                status=state.status,
            )
        updated = replace(state, status=OrderStatus.CANCELED, updated_at=self.clock())
        self._orders[state.client_oid] = updated
        self.push_private(PrivateEvent(kind="order", order=updated))
        return OrderAck(
            accepted=True,
            client_oid=state.client_oid,
            exchange_order_id=state.exchange_order_id,
            status=updated.status,
        )

    async def replace_order(self, req: ReplaceOrderRequest) -> OrderAck:
        old = self._lookup(req.ref, is_plan=False)
        if old.status in _TERMINAL:
            raise ExchangeRejected("order_not_open", f"order {old.client_oid} is terminal")
        if req.new_client_oid in self._orders or req.new_client_oid in self._plan_orders:
            raise ExchangeRejected(
                "duplicate_client_oid", f"duplicate client_oid {req.new_client_oid}"
            )
        now = self.clock()
        self._orders[old.client_oid] = replace(old, status=OrderStatus.CANCELED, updated_at=now)
        new = OrderState(
            exchange_order_id=self._new_id("fake"),
            client_oid=req.new_client_oid,
            symbol=old.symbol,
            side=old.side,
            order_type=old.order_type,
            price=req.new_price,
            quantity=req.new_quantity,
            filled_qty=_ZERO,
            avg_fill_price=_ZERO,
            fee=_ZERO,
            fee_currency=old.fee_currency,
            status=OrderStatus.OPEN,
            exchange_status="live",
            created_at=now,
            updated_at=now,
        )
        self._orders[req.new_client_oid] = new
        return OrderAck(
            accepted=True,
            client_oid=req.new_client_oid,
            exchange_order_id=new.exchange_order_id,
            status=new.status,
        )

    async def order_info(self, ref: OrderRef, *, is_plan: bool = False) -> OrderState:
        return self._lookup(ref, is_plan=is_plan)

    async def open_orders(self, symbol: str | None = None) -> list[OrderState]:
        states = [*self._orders.values(), *self._plan_orders.values()]
        return [
            state
            for state in states
            if state.status not in _TERMINAL and (symbol is None or state.symbol == symbol)
        ]

    async def recent_orders(
        self,
        symbol: str,
        *,
        start_time: datetime,
        end_time: datetime | None = None,
        limit: int = 100,
    ) -> list[OrderState]:
        states = [
            *self._orders.values(),
            *self._plan_orders.values(),
        ]
        selected = [
            state
            for state in states
            if state.symbol == symbol
            and state.created_at >= start_time
            and (end_time is None or state.created_at <= end_time)
        ]
        return selected[-limit:]

    async def recent_fills(
        self,
        symbol: str | None = None,
        *,
        start_time: datetime,
        limit: int = 100,
    ) -> list[FillState]:
        selected = [
            fill
            for fill in self._fills
            if fill.filled_at >= start_time and (symbol is None or fill.symbol == symbol)
        ]
        return selected[-limit:]

    async def plan_sub_orders(self, ref: OrderRef) -> list[OrderState]:
        plan = self._lookup(ref, is_plan=True)
        return [
            state
            for state in self._orders.values()
            if state.parent_exchange_order_id == plan.exchange_order_id
        ]

    # ---- plan orders -----------------------------------------------------
    async def place_plan_order(self, req: PlanOrderRequest) -> OrderAck:
        await asyncio.sleep(0)
        self._consume_fault()
        if req.client_oid in self._orders or req.client_oid in self._plan_orders:
            raise ExchangeRejected("duplicate_client_oid", f"duplicate client_oid {req.client_oid}")
        now = self.clock()
        state = OrderState(
            exchange_order_id=self._new_id("plan"),
            client_oid=req.client_oid,
            symbol=req.symbol,
            side=req.side,
            order_type=req.order_type,
            price=req.price,
            quantity=req.quantity,
            filled_qty=_ZERO,
            avg_fill_price=_ZERO,
            fee=_ZERO,
            fee_currency=self._fee_currency(req.symbol, req.side),
            status=OrderStatus.OPEN,
            exchange_status="live",
            created_at=now,
            updated_at=now,
            is_plan=True,
            trigger_type=req.trigger_type,
            trigger_price=req.trigger_price,
        )
        self._plan_orders[req.client_oid] = state
        return OrderAck(
            accepted=True,
            client_oid=req.client_oid,
            exchange_order_id=state.exchange_order_id,
            status=state.status,
        )

    async def cancel_plan_order(self, req: CancelOrderRequest) -> OrderAck:
        state = self._lookup(req.ref, is_plan=True)
        if state.status in _TERMINAL:
            return OrderAck(
                accepted=True,
                client_oid=state.client_oid,
                exchange_order_id=state.exchange_order_id,
                status=state.status,
            )
        updated = replace(state, status=OrderStatus.CANCELED, updated_at=self.clock())
        self._plan_orders[state.client_oid] = updated
        self.push_private(PrivateEvent(kind="order", order=updated))
        return OrderAck(
            accepted=True,
            client_oid=state.client_oid,
            exchange_order_id=state.exchange_order_id,
            status=updated.status,
        )

    async def modify_plan_order(self, req: ModifyPlanOrderRequest) -> OrderAck:
        state = self._lookup(req.ref, is_plan=True)
        changes: dict = {}
        if req.new_price is not None:
            changes["price"] = req.new_price
        if req.new_quantity is not None:
            changes["quantity"] = req.new_quantity
        if req.new_trigger_price is not None:
            changes["trigger_price"] = req.new_trigger_price
        if not changes:
            raise ExchangeRejected("invalid_request", "nothing to modify")
        updated = replace(state, updated_at=self.clock(), **changes)
        self._plan_orders[state.client_oid] = updated
        self.push_private(PrivateEvent(kind="order", order=updated))
        return OrderAck(
            accepted=True,
            client_oid=state.client_oid,
            exchange_order_id=state.exchange_order_id,
            status=updated.status,
        )

    # ---- fills / state scripting ----------------------------------------
    async def fill_order(
        self,
        client_oid: str,
        quantity: Decimal | str | int | None = None,
        price: Decimal | str | int | None = None,
        *,
        update_balance: bool = False,
    ) -> FillState:
        state = self._orders.get(client_oid)
        if state is None:
            raise ExchangeRejected("order_not_found", f"order not found: {client_oid}")
        if state.status in _TERMINAL:
            raise ExchangeRejected("order_not_open", f"order {client_oid} is terminal")
        qty = state.quantity - state.filled_qty if quantity is None else _dec(quantity)
        if qty <= 0:
            raise ExchangeRejected("invalid_quantity", "fill quantity must be positive")
        if price is not None:
            fill_price = _dec(price)
        elif state.price is not None:
            fill_price = state.price
        else:
            fill_price = (await self.ticker(state.symbol)).last
        now = self.clock()
        new_filled = state.filled_qty + qty
        avg = (state.avg_fill_price * state.filled_qty + fill_price * qty) / new_filled
        status = (
            OrderStatus.FILLED if new_filled >= state.quantity else OrderStatus.PARTIALLY_FILLED
        )
        updated = replace(
            state,
            filled_qty=new_filled,
            avg_fill_price=avg,
            status=status,
            updated_at=now,
        )
        self._orders[client_oid] = updated
        fill = FillState(
            exchange_trade_id=self._new_id("fill"),
            exchange_order_id=updated.exchange_order_id,
            client_oid=updated.client_oid,
            symbol=updated.symbol,
            side=updated.side,
            price=fill_price,
            quantity=qty,
            quote_amount=fill_price * qty,
            fee=_ZERO,
            fee_currency=updated.fee_currency,
            filled_at=now,
        )
        self._fills.append(fill)
        if update_balance:
            self._apply_fill_balance(fill)
        self.push_private(PrivateEvent(kind="fill", order=updated, fill=fill))
        return fill

    def _apply_fill_balance(self, fill: FillState) -> None:
        base, quote = fill.symbol.split("/", 1)
        balances = {
            asset: self._normalize_balance(asset, value) for asset, value in self.balances.items()
        }
        if fill.side is Side.BUY:
            balances[quote] = replace(
                balances.get(quote, Balance(quote, _ZERO, _ZERO)),
                available=balances.get(quote, Balance(quote, _ZERO, _ZERO)).available
                - fill.quote_amount,
            )
            base_balance = balances.get(base, Balance(base, _ZERO, _ZERO))
            balances[base] = replace(base_balance, available=base_balance.available + fill.quantity)
        else:
            base_balance = balances.get(base, Balance(base, _ZERO, _ZERO))
            balances[base] = replace(base_balance, available=base_balance.available - fill.quantity)
            quote_balance = balances.get(quote, Balance(quote, _ZERO, _ZERO))
            balances[quote] = replace(
                quote_balance, available=quote_balance.available + fill.quote_amount
            )
        self.balances = dict(balances)

    def set_order_state(
        self,
        client_oid: str,
        status: OrderStatus,
        *,
        filled_qty: Decimal | str | int | None = None,
        is_plan: bool = False,
        push_event: bool = True,
    ) -> OrderState:
        table = self._plan_orders if is_plan else self._orders
        state = table[client_oid]
        changes: dict = {"status": status, "updated_at": self.clock()}
        if filled_qty is not None:
            changes["filled_qty"] = _dec(filled_qty)
        updated = replace(state, **changes)
        table[client_oid] = updated
        if push_event:
            self.push_private(PrivateEvent(kind="order", order=updated))
        return updated

    def add_sub_order(
        self,
        parent_client_oid: str,
        *,
        client_oid: str | None = None,
        price: Decimal | str | int | None = None,
        quantity: Decimal | str | int | None = None,
        status: OrderStatus = OrderStatus.FILLED,
    ) -> OrderState:
        """Attach a child (triggered) order to a plan order; useful for plan tests."""
        plan = self._plan_orders.get(parent_client_oid)
        if plan is None:
            raise ExchangeRejected("order_not_found", f"plan order not found: {parent_client_oid}")
        child_oid = client_oid or self._new_id("gbotchild")
        now = self.clock()
        child_price = _dec(price) if price is not None else plan.price
        child_qty = _dec(quantity) if quantity is not None else plan.quantity
        filled = child_qty if status is OrderStatus.FILLED else _ZERO
        state = OrderState(
            exchange_order_id=self._new_id("fake"),
            client_oid=child_oid,
            symbol=plan.symbol,
            side=plan.side,
            order_type=plan.order_type,
            price=child_price,
            quantity=child_qty,
            filled_qty=filled,
            avg_fill_price=child_price if filled else _ZERO,
            fee=_ZERO,
            fee_currency=plan.fee_currency,
            status=status,
            exchange_status="live",
            created_at=now,
            updated_at=now,
            parent_exchange_order_id=plan.exchange_order_id,
        )
        self._orders[child_oid] = state
        if filled:
            fill = FillState(
                exchange_trade_id=self._new_id("fill"),
                exchange_order_id=state.exchange_order_id,
                client_oid=child_oid,
                symbol=state.symbol,
                side=state.side,
                price=child_price,
                quantity=filled,
                quote_amount=child_price * filled,
                fee=_ZERO,
                fee_currency=state.fee_currency,
                filled_at=now,
            )
            self._fills.append(fill)
        return state

    # ---- streams ---------------------------------------------------------
    async def market_stream(
        self, symbol: str, channels: Sequence[str]
    ) -> AsyncIterator[MarketEvent]:
        queue: asyncio.Queue[tuple[int, MarketEvent] | None] = asyncio.Queue()
        self._market_queues.setdefault(symbol, []).append(queue)
        consumed = self._market_consumed.get(symbol, 0)
        for seq, event in self._market_backlog:
            if seq > consumed and event.symbol == symbol:
                queue.put_nowait((seq, event))
        try:
            while True:
                item = await queue.get()
                if item is None:
                    return
                seq, event = item
                self._market_consumed[symbol] = max(self._market_consumed.get(symbol, 0), seq)
                yield event
        finally:
            queues = self._market_queues.get(symbol)
            if queues is not None and queue in queues:
                queues.remove(queue)

    async def private_stream(self) -> AsyncIterator[PrivateEvent]:
        while True:
            event = await self._private_queue.get()
            if event is None:
                self._private_queue.put_nowait(None)
                return
            yield event
