"""Paper trading adapter: persistent simulated ledger with synthetic matching."""

from __future__ import annotations

import asyncio
import logging
from collections import defaultdict
from collections.abc import AsyncIterator, Callable, Sequence
from contextlib import suppress
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import ROUND_DOWN, Decimal
from typing import Protocol
from uuid import uuid4

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from gridbot.db.models import PaperBalance, PaperFill, PaperOrder
from gridbot.db.session import session_scope
from gridbot.domain.types import (
    AccountSnapshot,
    Balance,
    CancelOrderRequest,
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
    Side,
    SymbolRules,
    Ticker,
)
from gridbot.execution.protocol import ExchangeError, ExchangeRejected, make_client_oid

logger = logging.getLogger(__name__)

PAPER_MODE = "paper"
ZERO = Decimal("0")
_FEE_QUANTUM = Decimal("0.0000000001")
_MAX_FEE_RATE = Decimal("0.05")
_TERMINAL_STATUSES = (
    OrderStatus.FILLED,
    OrderStatus.CANCELED,
    OrderStatus.REJECTED,
    OrderStatus.EXPIRED,
)
_TERMINAL_VALUES = tuple(status.value for status in _TERMINAL_STATUSES)
_OPEN_VALUES = (OrderStatus.OPEN.value, OrderStatus.PARTIALLY_FILLED.value)


def utcnow() -> datetime:
    """Default injectable clock for the paper adapter."""
    return datetime.now(UTC)


class PublicMarket(Protocol):
    """Public market-data surface required by :class:`PaperAdapter`."""

    async def symbol_rules(self, symbol: str) -> SymbolRules: ...

    async def ticker(self, symbol: str) -> Ticker: ...

    async def orderbook(self, symbol: str, depth: int = 5) -> OrderBook: ...

    def market_stream(self, symbol: str, channels: Sequence[str]) -> AsyncIterator[MarketEvent]: ...


@dataclass(frozen=True)
class _Quote:
    best_bid: Decimal | None
    best_ask: Decimal | None
    last: Decimal | None


class PaperAdapter:
    """In-memory exchange simulation backed by the ``paper_*`` database tables."""

    name = "paper"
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
        session_factory: async_sessionmaker[AsyncSession],
        market: PublicMarket,
        *,
        symbol: str = "USDGO/USDT",
        symbols: Sequence[str] | None = None,
        initial_usdt: Decimal = Decimal("100"),
        initial_usdgo: Decimal = Decimal("0"),
        fee_rate: Decimal = ZERO,
        clock: Callable[[], datetime] = utcnow,
    ) -> None:
        self._session_factory = session_factory
        self.market = market
        # The test feed pushes market events through ``paper.feed.push``.
        self.feed = market
        self.symbol = symbol
        self._symbols: dict[str, None] = {}
        for item in (symbol, *(symbols or ())):
            self._symbols.setdefault(item, None)
        self._base_asset, self._quote_asset = symbol.split("/", 1)
        self._initial_usdt = initial_usdt
        self._initial_usdgo = initial_usdgo
        fee_rate = Decimal(fee_rate)
        if not fee_rate.is_finite() or fee_rate < ZERO or fee_rate > _MAX_FEE_RATE:
            raise ValueError("fee_rate 必须在 0 到 0.05 之间")
        self._fee_rate = fee_rate
        self._clock = clock
        self._lock = asyncio.Lock()
        self._match_tasks: dict[str, asyncio.Task[None]] = {}
        self._private_queue: asyncio.Queue[PrivateEvent | None] = asyncio.Queue()
        self._closed = False
        self._last_tickers: dict[str, Ticker] = {}
        self._last_orderbooks: dict[str, OrderBook] = {}
        self._quote_sources: dict[str, str] = {}

    # ------------------------------------------------------------------ lifecycle

    async def start(self) -> None:
        await self._ensure_balances()
        if self._closed:
            self._private_queue = asyncio.Queue()
            self._closed = False
        for symbol in self._symbols:
            task = self._match_tasks.get(symbol)
            if task is None or task.done():
                self._match_tasks[symbol] = asyncio.create_task(
                    self._match_loop(symbol), name=f"paper-matching:{symbol}"
                )
        # Let the matching tasks subscribe to the market streams before returning.
        await asyncio.sleep(0)

    async def close(self) -> None:
        self._closed = True
        tasks, self._match_tasks = list(self._match_tasks.values()), {}
        for task in tasks:
            if not task.done():
                task.cancel()
        for task in tasks:
            with suppress(asyncio.CancelledError):
                await task
        self._private_queue.put_nowait(None)

    async def add_symbol(self, symbol: str, rules: SymbolRules) -> None:
        """Track an additional pair; balances are created at zero if absent."""
        if symbol not in self._symbols:
            self._symbols[symbol] = None
        await self._ensure_symbol_balances(symbol)
        if not self._closed and symbol not in self._match_tasks:
            self._match_tasks[symbol] = asyncio.create_task(
                self._match_loop(symbol), name=f"paper-matching:{symbol}"
            )

    async def _ensure_balances(self) -> None:
        for symbol in self._symbols:
            await self._ensure_symbol_balances(symbol)

    async def _ensure_symbol_balances(self, symbol: str) -> None:
        base_asset, quote_asset = symbol.split("/", 1)
        initial = {
            self._quote_asset: self._initial_usdt,
            self._base_asset: self._initial_usdgo,
        }
        now = self._clock()
        async with self._lock, session_scope(self._session_factory) as session:
            for asset in (quote_asset, base_asset):
                amount = initial.get(asset, ZERO)
                stmt = (
                    pg_insert(PaperBalance)
                    .values(
                        mode=PAPER_MODE,
                        asset=asset,
                        available=amount,
                        frozen=ZERO,
                        updated_at=now,
                    )
                    .on_conflict_do_nothing(index_elements=["mode", "asset"])
                )
                await session.execute(stmt)

    # ------------------------------------------------------------------ market data

    async def symbol_rules(self, symbol: str) -> SymbolRules:
        return await self.market.symbol_rules(symbol)

    async def fee_rates(self, symbol: str) -> FeeRates:
        return FeeRates(
            symbol=symbol,
            maker=self._fee_rate,
            taker=self._fee_rate,
            source=PAPER_MODE,
            fetched_at=self._clock(),
        )

    async def account_snapshot(self) -> AccountSnapshot:
        async with self._lock, session_scope(self._session_factory) as session:
            rows = (
                (
                    await session.execute(
                        select(PaperBalance)
                        .where(PaperBalance.mode == PAPER_MODE)
                        .order_by(PaperBalance.asset)
                    )
                )
                .scalars()
                .all()
            )
            balances = tuple(
                Balance(asset=row.asset, available=row.available, frozen=row.frozen) for row in rows
            )
        return AccountSnapshot(balances=balances, fetched_at=self._clock())

    async def ticker(self, symbol: str) -> Ticker:
        return await self.market.ticker(symbol)

    async def orderbook(self, symbol: str, depth: int = 5) -> OrderBook:
        return await self.market.orderbook(symbol, depth)

    async def candles(self, symbol: str, granularity: str, limit: int) -> list[object]:
        candle_fn = getattr(self.market, "candles", None)
        if candle_fn is None:
            return []
        return list(await candle_fn(symbol, granularity, limit))

    def market_stream(self, symbol: str, channels: Sequence[str]) -> AsyncIterator[MarketEvent]:
        return self.market.market_stream(symbol, channels)

    async def private_stream(self) -> AsyncIterator[PrivateEvent]:
        while True:
            event = await self._private_queue.get()
            if event is None:
                return
            yield event

    # ------------------------------------------------------------------ matching loop

    async def _match_loop(self, symbol: str) -> None:
        while not self._closed:
            try:
                async for event in self.market.market_stream(symbol, ["ticker", "orderbook"]):
                    try:
                        await self._on_market(event)
                    except asyncio.CancelledError:
                        raise
                    except Exception:
                        logger.exception("paper matching failed for %s event", event.kind)
            except asyncio.CancelledError:
                raise
            except Exception:
                if not self._closed:
                    logger.exception("paper matching market stream failed")
            if self._closed:
                return
            await asyncio.sleep(0.5)

    async def _on_market(self, event: MarketEvent) -> None:
        if event.symbol not in self._symbols:
            return
        if event.ticker is not None:
            self._last_tickers[event.symbol] = event.ticker
        if event.orderbook is not None:
            self._last_orderbooks[event.symbol] = event.orderbook
        if event.orderbook is not None:
            self._quote_sources[event.symbol] = "orderbook"
        elif event.ticker is not None:
            self._quote_sources[event.symbol] = "ticker"
        quote = self._quote_from_event(event, event.symbol)
        now = self._clock()
        events: list[PrivateEvent] = []
        async with self._lock, session_scope(self._session_factory) as session:
            await self._trigger_plans(session, quote, now, events, event.symbol)
            await self._match_open_orders(session, quote, now, events, event.symbol)
        self._publish(events)

    def _quote_from_event(self, event: MarketEvent, symbol: str) -> _Quote:
        ticker = event.ticker or self._last_tickers.get(symbol)
        if event.orderbook is not None:
            bid = event.orderbook.best_bid
            ask = event.orderbook.best_ask
            if bid is None and ticker is not None:
                bid = ticker.bid
            if ask is None and ticker is not None:
                ask = ticker.ask
        elif ticker is not None:
            bid = ticker.bid
            ask = ticker.ask
        else:
            bid = None
            ask = None
        return _Quote(best_bid=bid, best_ask=ask, last=ticker.last if ticker else None)

    async def _fetch_ticker(self, symbol: str) -> Ticker | None:
        try:
            return await self.market.ticker(symbol)
        except ExchangeError:
            return None

    async def _fetch_orderbook(self, symbol: str) -> OrderBook | None:
        try:
            return await self.market.orderbook(symbol, 5)
        except ExchangeError:
            return None

    async def _snapshot(self, symbol: str | None = None) -> _Quote:
        resolved = symbol or self.symbol
        source = self._quote_sources.get(resolved)
        last_ticker = self._last_tickers.get(resolved)
        last_orderbook = self._last_orderbooks.get(resolved)
        if source == "ticker" and last_ticker is not None:
            ticker = last_ticker
            return _Quote(best_bid=ticker.bid, best_ask=ticker.ask, last=ticker.last)
        if source == "orderbook" and last_orderbook is not None:
            book = last_orderbook
            ticker = last_ticker
            bid = book.best_bid if book.best_bid is not None else (ticker.bid if ticker else None)
            ask = book.best_ask if book.best_ask is not None else (ticker.ask if ticker else None)
            last = ticker.last if ticker is not None else None
            if last is None:
                ticker = await self._fetch_ticker(resolved)
                if ticker is not None:
                    self._last_tickers[resolved] = ticker
                    last = ticker.last
            return _Quote(best_bid=bid, best_ask=ask, last=last)

        ticker = await self._fetch_ticker(resolved)
        book = await self._fetch_orderbook(resolved)
        if ticker is not None:
            self._last_tickers[resolved] = ticker
        if book is not None:
            self._last_orderbooks[resolved] = book
        bid = book.best_bid if book is not None and book.best_bid is not None else None
        ask = book.best_ask if book is not None and book.best_ask is not None else None
        if bid is None and ticker is not None:
            bid = ticker.bid
        if ask is None and ticker is not None:
            ask = ticker.ask
        if ticker is not None or book is not None:
            self._quote_sources[resolved] = "orderbook" if book is not None else "ticker"
        return _Quote(best_bid=bid, best_ask=ask, last=ticker.last if ticker else None)

    async def _trigger_plans(
        self,
        session: AsyncSession,
        quote: _Quote,
        now: datetime,
        events: list[PrivateEvent],
        symbol: str | None = None,
    ) -> None:
        if quote.last is None:
            return
        plans = (
            (
                await session.execute(
                    select(PaperOrder)
                    .where(
                        PaperOrder.symbol == (symbol or self.symbol),
                        PaperOrder.is_plan.is_(True),
                        PaperOrder.status.in_(_OPEN_VALUES),
                    )
                    .order_by(PaperOrder.created_at, PaperOrder.id)
                )
            )
            .scalars()
            .all()
        )
        for plan in plans:
            await self._maybe_trigger_plan(session, plan, quote.last, now, events)

    async def _maybe_trigger_plan(
        self,
        session: AsyncSession,
        plan: PaperOrder,
        last: Decimal,
        now: datetime,
        events: list[PrivateEvent],
    ) -> None:
        trigger = plan.trigger_price
        if trigger is None:
            return
        side = Side(plan.side)
        if side is Side.BUY:
            if last > trigger:
                return
        elif last < trigger:
            return

        existing = (
            await session.execute(
                select(PaperOrder.id)
                .where(PaperOrder.parent_exchange_order_id == plan.exchange_order_id)
                .limit(1)
            )
        ).first()
        if existing is not None:
            return

        child = PaperOrder(
            client_oid=make_client_oid(),
            exchange_order_id=str(uuid4()),
            symbol=plan.symbol,
            side=plan.side,
            order_type=OrderType.LIMIT.value,
            price=plan.price,
            quantity=plan.quantity,
            filled_qty=ZERO,
            status=OrderStatus.OPEN.value,
            is_plan=False,
            trigger_type=None,
            trigger_price=None,
            parent_exchange_order_id=plan.exchange_order_id,
            created_at=now,
            updated_at=now,
        )
        session.add(child)
        await session.flush()
        events.append(PrivateEvent(kind="order", order=self._to_state(child, [])))

    async def _match_open_orders(
        self,
        session: AsyncSession,
        quote: _Quote,
        now: datetime,
        events: list[PrivateEvent],
        symbol: str | None = None,
    ) -> None:
        orders = (
            (
                await session.execute(
                    select(PaperOrder)
                    .where(
                        PaperOrder.symbol == (symbol or self.symbol),
                        PaperOrder.is_plan.is_(False),
                        PaperOrder.status.in_(_OPEN_VALUES),
                    )
                    .order_by(PaperOrder.created_at, PaperOrder.id)
                )
            )
            .scalars()
            .all()
        )
        for order in orders:
            price = self._fill_price(order, quote)
            if price is not None:
                await self._execute_fill(session, order, price, now, events)

    @staticmethod
    def _fill_price(order: PaperOrder, quote: _Quote) -> Decimal | None:
        side = Side(order.side)
        if OrderType(order.order_type) is OrderType.MARKET:
            return quote.best_ask if side is Side.BUY else quote.best_bid
        if order.price is None:
            return None
        if side is Side.BUY:
            if quote.best_ask is not None and quote.best_ask <= order.price:
                return order.price
            return None
        if quote.best_bid is not None and quote.best_bid >= order.price:
            return order.price
        return None

    async def _execute_fill(
        self,
        session: AsyncSession,
        order: PaperOrder,
        fill_price: Decimal,
        now: datetime,
        events: list[PrivateEvent],
    ) -> None:
        remaining = order.quantity - order.filled_qty
        if remaining <= 0:
            return
        side = Side(order.side)
        base, quote_asset = order.symbol.split("/", 1)
        quote_amount = fill_price * remaining
        if side is Side.BUY:
            fee = (remaining * self._fee_rate).quantize(_FEE_QUANTUM, rounding=ROUND_DOWN)
            fee_currency = base
        else:
            fee = (quote_amount * self._fee_rate).quantize(_FEE_QUANTUM, rounding=ROUND_DOWN)
            fee_currency = quote_asset
        if side is Side.BUY:
            frozen_price = order.price if order.price is not None else fill_price
            await self._adjust_balance(
                session,
                quote_asset,
                frozen_delta=-(frozen_price * remaining),
            )
            await self._adjust_balance(session, base, available_delta=remaining - fee)
        else:
            await self._adjust_balance(session, base, frozen_delta=-remaining)
            await self._adjust_balance(
                session,
                quote_asset,
                available_delta=quote_amount - fee,
            )

        order.filled_qty = order.filled_qty + remaining
        order.status = OrderStatus.FILLED.value
        order.updated_at = now
        fill = PaperFill(
            exchange_trade_id=str(uuid4()),
            order_id=order.id,
            price=fill_price,
            quantity=remaining,
            quote_amount=quote_amount,
            fee=fee,
            fee_currency=fee_currency,
            filled_at=now,
        )
        session.add(fill)
        await session.flush()

        state = await self._refreshed_state(session, order)
        events.append(PrivateEvent(kind="order", order=state))
        events.append(PrivateEvent(kind="fill", order=state, fill=self._to_fill(fill, order)))
        await self._sync_parent_plan(session, order, OrderStatus.FILLED, now, events)

    async def _sync_parent_plan(
        self,
        session: AsyncSession,
        child: PaperOrder,
        status: OrderStatus,
        now: datetime,
        events: list[PrivateEvent],
    ) -> None:
        if not child.parent_exchange_order_id:
            return
        parent = (
            await session.execute(
                select(PaperOrder).where(
                    PaperOrder.exchange_order_id == child.parent_exchange_order_id,
                    PaperOrder.is_plan.is_(True),
                )
            )
        ).scalar_one_or_none()
        if parent is None or parent.status in _TERMINAL_VALUES:
            return
        parent.status = status.value
        parent.updated_at = now
        state = await self._refreshed_state(session, parent)
        events.append(PrivateEvent(kind="order", order=state))

    # ------------------------------------------------------------------ order operations

    async def place_order(self, req: PlaceOrderRequest) -> OrderAck:
        self._validate_symbol(req.symbol)
        if req.quantity <= 0:
            raise ExchangeRejected("invalid_request", "quantity must be positive")
        order_type = req.order_type
        if order_type is OrderType.LIMIT and (req.price is None or req.price <= 0):
            raise ExchangeRejected("invalid_request", "limit order requires a positive price")

        now = self._clock()
        events: list[PrivateEvent] = []
        async with self._lock:
            quote = await self._snapshot(req.symbol)
            if order_type is OrderType.MARKET:
                exec_price = quote.best_ask if req.side is Side.BUY else quote.best_bid
                if exec_price is None:
                    raise ExchangeRejected(
                        "no_market_data", "market order requires a counterparty quote"
                    )
                freeze_price = exec_price
            else:
                freeze_price = req.price

            async with session_scope(self._session_factory) as session:
                await self._ensure_unique_client_oid(session, req.client_oid)
                await self._freeze_for(session, req.side, freeze_price, req.quantity, req.symbol)
                order = PaperOrder(
                    client_oid=req.client_oid,
                    exchange_order_id=str(uuid4()),
                    symbol=req.symbol,
                    side=req.side.value,
                    order_type=order_type.value,
                    price=req.price if order_type is OrderType.LIMIT else None,
                    quantity=req.quantity,
                    filled_qty=ZERO,
                    status=OrderStatus.OPEN.value,
                    is_plan=False,
                    created_at=now,
                    updated_at=now,
                )
                session.add(order)
                await session.flush()
                events.append(PrivateEvent(kind="order", order=self._to_state(order, [])))
                await self._match_open_orders(session, quote, now, events, req.symbol)
                client_oid = order.client_oid
                exchange_order_id = order.exchange_order_id
                status = OrderStatus(order.status)
            self._publish(events)
        return OrderAck(
            accepted=True,
            client_oid=client_oid,
            exchange_order_id=exchange_order_id,
            status=status,
        )

    async def cancel_order(self, req: CancelOrderRequest) -> OrderAck:
        now = self._clock()
        events: list[PrivateEvent] = []
        async with self._lock:
            async with session_scope(self._session_factory) as session:
                order = await self._find_order(session, req.ref, is_plan=False)
                await self._cancel(session, order, now, events)
                client_oid = order.client_oid
                exchange_order_id = order.exchange_order_id
                status = OrderStatus(order.status)
            self._publish(events)
        return OrderAck(
            accepted=True,
            client_oid=client_oid,
            exchange_order_id=exchange_order_id,
            status=status,
        )

    async def replace_order(self, req: ReplaceOrderRequest) -> OrderAck:
        if req.new_quantity <= 0 or req.new_price <= 0:
            raise ExchangeRejected("invalid_request", "price and quantity must be positive")
        now = self._clock()
        events: list[PrivateEvent] = []
        async with self._lock:
            async with session_scope(self._session_factory) as session:
                old = await self._find_order(session, req.ref, is_plan=False)
                if old.status not in _OPEN_VALUES:
                    raise ExchangeRejected("order_not_open", f"order is not open: {old.status}")
                symbol = old.symbol
                quote = await self._snapshot(symbol)
                await self._ensure_unique_client_oid(session, req.new_client_oid)
                side = Side(old.side)
                await self._cancel(session, old, now, events)
                await self._freeze_for(session, side, req.new_price, req.new_quantity, symbol)
                new_order = PaperOrder(
                    client_oid=req.new_client_oid,
                    exchange_order_id=str(uuid4()),
                    symbol=symbol,
                    side=side.value,
                    order_type=old.order_type,
                    price=req.new_price,
                    quantity=req.new_quantity,
                    filled_qty=ZERO,
                    status=OrderStatus.OPEN.value,
                    is_plan=False,
                    created_at=now,
                    updated_at=now,
                )
                session.add(new_order)
                await session.flush()
                events.append(PrivateEvent(kind="order", order=self._to_state(new_order, [])))
                await self._match_open_orders(session, quote, now, events, symbol)
                client_oid = new_order.client_oid
                exchange_order_id = new_order.exchange_order_id
                status = OrderStatus(new_order.status)
            self._publish(events)
        return OrderAck(
            accepted=True,
            client_oid=client_oid,
            exchange_order_id=exchange_order_id,
            status=status,
        )

    async def place_plan_order(self, req: PlanOrderRequest) -> OrderAck:
        self._validate_symbol(req.symbol)
        if req.quantity <= 0:
            raise ExchangeRejected("invalid_request", "quantity must be positive")
        if req.price is None or req.price <= 0:
            raise ExchangeRejected("invalid_request", "plan order requires a positive price")
        if req.trigger_price is None or req.trigger_price <= 0:
            raise ExchangeRejected(
                "invalid_request", "plan order requires a positive trigger price"
            )
        now = self._clock()
        events: list[PrivateEvent] = []
        async with self._lock:
            quote = await self._snapshot(req.symbol)
            async with session_scope(self._session_factory) as session:
                await self._ensure_unique_client_oid(session, req.client_oid)
                await self._freeze_for(session, req.side, req.price, req.quantity, req.symbol)
                plan = PaperOrder(
                    client_oid=req.client_oid,
                    exchange_order_id=str(uuid4()),
                    symbol=req.symbol,
                    side=req.side.value,
                    order_type=req.order_type.value,
                    price=req.price,
                    quantity=req.quantity,
                    filled_qty=ZERO,
                    status=OrderStatus.OPEN.value,
                    is_plan=True,
                    trigger_type=req.trigger_type,
                    trigger_price=req.trigger_price,
                    parent_exchange_order_id=None,
                    created_at=now,
                    updated_at=now,
                )
                session.add(plan)
                await session.flush()
                events.append(PrivateEvent(kind="order", order=self._to_state(plan, [])))
                if quote.last is not None:
                    await self._maybe_trigger_plan(session, plan, quote.last, now, events)
                    await self._match_open_orders(session, quote, now, events, req.symbol)
                client_oid = plan.client_oid
                exchange_order_id = plan.exchange_order_id
                status = OrderStatus(plan.status)
            self._publish(events)
        return OrderAck(
            accepted=True,
            client_oid=client_oid,
            exchange_order_id=exchange_order_id,
            status=status,
        )

    async def cancel_plan_order(self, req: CancelOrderRequest) -> OrderAck:
        now = self._clock()
        events: list[PrivateEvent] = []
        async with self._lock:
            async with session_scope(self._session_factory) as session:
                plan = await self._find_order(session, req.ref, is_plan=True)
                if plan.status not in _TERMINAL_VALUES:
                    children = (
                        (
                            await session.execute(
                                select(PaperOrder)
                                .where(
                                    PaperOrder.parent_exchange_order_id == plan.exchange_order_id
                                )
                                .order_by(PaperOrder.created_at, PaperOrder.id)
                            )
                        )
                        .scalars()
                        .all()
                    )
                    for child in children:
                        await self._cancel(session, child, now, events)
                    if plan.status not in _TERMINAL_VALUES:
                        if not children:
                            await self._release_freeze(
                                session, plan, plan.quantity - plan.filled_qty
                            )
                        plan.status = OrderStatus.CANCELED.value
                        plan.updated_at = now
                        state = await self._refreshed_state(session, plan)
                        events.append(PrivateEvent(kind="order", order=state))
                client_oid = plan.client_oid
                exchange_order_id = plan.exchange_order_id
                status = OrderStatus(plan.status)
            self._publish(events)
        return OrderAck(
            accepted=True,
            client_oid=client_oid,
            exchange_order_id=exchange_order_id,
            status=status,
        )

    async def modify_plan_order(self, req: ModifyPlanOrderRequest) -> OrderAck:
        if req.new_price is None and req.new_quantity is None and req.new_trigger_price is None:
            raise ExchangeRejected("invalid_request", "no plan fields to modify")
        if req.new_price is not None and req.new_price <= 0:
            raise ExchangeRejected("invalid_request", "price must be positive")
        if req.new_quantity is not None and req.new_quantity <= 0:
            raise ExchangeRejected("invalid_request", "quantity must be positive")
        if req.new_trigger_price is not None and req.new_trigger_price <= 0:
            raise ExchangeRejected("invalid_request", "trigger_price must be positive")

        now = self._clock()
        events: list[PrivateEvent] = []
        async with self._lock:
            async with session_scope(self._session_factory) as session:
                plan = await self._find_order(session, req.ref, is_plan=True)
                if plan.status not in _OPEN_VALUES:
                    raise ExchangeRejected(
                        "order_not_open", f"plan order is not open: {plan.status}"
                    )
                has_child = (
                    await session.execute(
                        select(PaperOrder.id)
                        .where(PaperOrder.parent_exchange_order_id == plan.exchange_order_id)
                        .limit(1)
                    )
                ).first()
                if has_child is not None:
                    raise ExchangeRejected("order_not_open", "plan order has already triggered")
                new_price = req.new_price if req.new_price is not None else plan.price
                new_quantity = req.new_quantity if req.new_quantity is not None else plan.quantity
                new_trigger = (
                    req.new_trigger_price
                    if req.new_trigger_price is not None
                    else plan.trigger_price
                )
                old_freeze = self._freeze_amount(plan.side, plan.price, plan.quantity)
                new_freeze = self._freeze_amount(plan.side, new_price, new_quantity)
                await self._adjust_freeze_delta(
                    session, plan.side, plan.symbol, new_freeze - old_freeze
                )
                plan.price = new_price
                plan.quantity = new_quantity
                plan.trigger_price = new_trigger
                plan.updated_at = now
                state = await self._refreshed_state(session, plan)
                events.append(PrivateEvent(kind="order", order=state))
                client_oid = plan.client_oid
                exchange_order_id = plan.exchange_order_id
                status = OrderStatus(plan.status)
            self._publish(events)
        return OrderAck(
            accepted=True,
            client_oid=client_oid,
            exchange_order_id=exchange_order_id,
            status=status,
        )

    async def _cancel(
        self,
        session: AsyncSession,
        order: PaperOrder,
        now: datetime,
        events: list[PrivateEvent],
    ) -> None:
        if order.status in _TERMINAL_VALUES:
            return
        await self._release_freeze(session, order, order.quantity - order.filled_qty)
        order.status = OrderStatus.CANCELED.value
        order.updated_at = now
        state = await self._refreshed_state(session, order)
        events.append(PrivateEvent(kind="order", order=state))
        await self._sync_parent_plan(session, order, OrderStatus.CANCELED, now, events)

    # ------------------------------------------------------------------ queries

    async def order_info(self, ref: OrderRef, *, is_plan: bool = False) -> OrderState:
        async with self._lock, session_scope(self._session_factory) as session:
            order = await self._find_order(session, ref, is_plan=is_plan)
            return self._to_state(order, await self._fills_for(session, order))

    async def open_orders(self, symbol: str | None = None) -> list[OrderState]:
        async with self._lock, session_scope(self._session_factory) as session:
            stmt = select(PaperOrder).where(PaperOrder.status.not_in(_TERMINAL_VALUES))
            if symbol is not None:
                stmt = stmt.where(PaperOrder.symbol == symbol)
            rows = (
                (await session.execute(stmt.order_by(PaperOrder.created_at, PaperOrder.id)))
                .scalars()
                .all()
            )
            return await self._states(session, list(rows))

    async def recent_orders(
        self,
        symbol: str,
        *,
        start_time: datetime,
        end_time: datetime | None = None,
        limit: int = 100,
    ) -> list[OrderState]:
        async with self._lock, session_scope(self._session_factory) as session:
            stmt = select(PaperOrder).where(
                PaperOrder.symbol == symbol,
                PaperOrder.created_at >= start_time,
            )
            if end_time is not None:
                stmt = stmt.where(PaperOrder.created_at <= end_time)
            rows = (
                (await session.execute(stmt.order_by(PaperOrder.created_at, PaperOrder.id)))
                .scalars()
                .all()
            )
            selected = list(rows[-limit:]) if limit > 0 else []
            return await self._states(session, selected)

    async def recent_fills(
        self,
        symbol: str | None,
        *,
        start_time: datetime,
        limit: int = 100,
    ) -> list[FillState]:
        async with self._lock, session_scope(self._session_factory) as session:
            stmt = (
                select(PaperFill, PaperOrder)
                .join(PaperOrder, PaperFill.order_id == PaperOrder.id)
                .where(PaperFill.filled_at >= start_time)
            )
            if symbol is not None:
                stmt = stmt.where(PaperOrder.symbol == symbol)
            rows = (await session.execute(stmt.order_by(PaperFill.filled_at, PaperFill.id))).all()
            selected = rows[-limit:] if limit > 0 else []
            return [self._to_fill(fill, order) for fill, order in selected]

    async def plan_sub_orders(self, ref: OrderRef) -> list[OrderState]:
        async with self._lock, session_scope(self._session_factory) as session:
            plan = await self._find_order(session, ref, is_plan=True)
            rows = (
                (
                    await session.execute(
                        select(PaperOrder)
                        .where(PaperOrder.parent_exchange_order_id == plan.exchange_order_id)
                        .order_by(PaperOrder.created_at, PaperOrder.id)
                    )
                )
                .scalars()
                .all()
            )
            return await self._states(session, list(rows))

    # ------------------------------------------------------------------ helpers

    def _validate_symbol(self, symbol: str) -> None:
        if symbol not in self._symbols:
            raise ExchangeRejected("symbol_not_found", f"unknown symbol: {symbol}")

    async def _ensure_unique_client_oid(self, session: AsyncSession, client_oid: str) -> None:
        existing = (
            await session.execute(
                select(PaperOrder.id).where(PaperOrder.client_oid == client_oid).limit(1)
            )
        ).first()
        if existing is not None:
            raise ExchangeRejected("duplicate_client_oid", f"duplicate client_oid: {client_oid}")

    async def _find_order(
        self, session: AsyncSession, ref: OrderRef, *, is_plan: bool
    ) -> PaperOrder:
        stmt = select(PaperOrder).where(PaperOrder.is_plan.is_(is_plan))
        order = None
        if ref.client_oid:
            order = (
                await session.execute(stmt.where(PaperOrder.client_oid == ref.client_oid))
            ).scalar_one_or_none()
        if order is None and ref.exchange_order_id:
            order = (
                await session.execute(
                    stmt.where(PaperOrder.exchange_order_id == ref.exchange_order_id)
                )
            ).scalar_one_or_none()
        if order is None:
            raise ExchangeRejected("order_not_found", f"order not found: {ref.order_id}")
        return order

    @staticmethod
    def _freeze_amount(side: str, price: Decimal | None, quantity: Decimal) -> Decimal:
        if Side(side) is Side.BUY:
            return (price if price is not None else ZERO) * quantity
        return quantity

    async def _freeze_for(
        self,
        session: AsyncSession,
        side: Side,
        price: Decimal | None,
        quantity: Decimal,
        symbol: str,
    ) -> None:
        base, quote_asset = symbol.split("/", 1)
        if side is Side.BUY:
            if price is None:
                raise ExchangeRejected("invalid_request", "buy order requires a price")
            await self._freeze(session, quote_asset, price * quantity)
        else:
            await self._freeze(session, base, quantity)

    async def _release_freeze(
        self, session: AsyncSession, order: PaperOrder, remaining: Decimal
    ) -> None:
        if remaining <= 0:
            return
        base, quote_asset = order.symbol.split("/", 1)
        if Side(order.side) is Side.BUY:
            if order.price is not None:
                amount = order.price * remaining
                await self._adjust_balance(
                    session,
                    quote_asset,
                    available_delta=amount,
                    frozen_delta=-amount,
                )
        else:
            await self._adjust_balance(
                session,
                base,
                available_delta=remaining,
                frozen_delta=-remaining,
            )

    async def _adjust_freeze_delta(
        self,
        session: AsyncSession,
        side: str,
        symbol: str,
        delta: Decimal,
    ) -> None:
        if delta == 0:
            return
        base, quote_asset = symbol.split("/", 1)
        asset = quote_asset if Side(side) is Side.BUY else base
        if delta > 0:
            await self._freeze(session, asset, delta)
        else:
            amount = -delta
            row = await self._balance_row(session, asset)
            row.available = row.available + amount
            row.frozen = row.frozen - amount
            row.updated_at = self._clock()
            await session.flush()

    async def _balance_row(self, session: AsyncSession, asset: str) -> PaperBalance:
        row = (
            await session.execute(
                select(PaperBalance)
                .where(PaperBalance.mode == PAPER_MODE, PaperBalance.asset == asset)
                .with_for_update()
            )
        ).scalar_one_or_none()
        if row is None:
            row = PaperBalance(
                mode=PAPER_MODE,
                asset=asset,
                available=ZERO,
                frozen=ZERO,
                updated_at=self._clock(),
            )
            session.add(row)
            await session.flush()
        return row

    async def _freeze(self, session: AsyncSession, asset: str, amount: Decimal) -> None:
        if amount <= 0:
            return
        row = await self._balance_row(session, asset)
        if row.available < amount:
            raise ExchangeRejected("insufficient_balance", f"insufficient {asset} balance")
        row.available = row.available - amount
        row.frozen = row.frozen + amount
        row.updated_at = self._clock()
        await session.flush()

    async def _adjust_balance(
        self,
        session: AsyncSession,
        asset: str,
        *,
        available_delta: Decimal = ZERO,
        frozen_delta: Decimal = ZERO,
    ) -> None:
        row = await self._balance_row(session, asset)
        row.available = row.available + available_delta
        row.frozen = row.frozen + frozen_delta
        row.updated_at = self._clock()
        await session.flush()

    async def _fills_for(self, session: AsyncSession, order: PaperOrder) -> list[PaperFill]:
        return list(
            (
                await session.execute(
                    select(PaperFill).where(PaperFill.order_id == order.id).order_by(PaperFill.id)
                )
            )
            .scalars()
            .all()
        )

    async def _refreshed_state(self, session: AsyncSession, order: PaperOrder) -> OrderState:
        """Refresh server-onupdate columns before serializing an updated order."""
        await session.flush()
        await session.refresh(order)
        return self._to_state(order, await self._fills_for(session, order))

    async def _states(self, session: AsyncSession, orders: list[PaperOrder]) -> list[OrderState]:
        if not orders:
            return []
        ids = [order.id for order in orders]
        fill_rows = (
            (
                await session.execute(
                    select(PaperFill).where(PaperFill.order_id.in_(ids)).order_by(PaperFill.id)
                )
            )
            .scalars()
            .all()
        )
        by_order: dict[str, list[PaperFill]] = defaultdict(list)
        for fill in fill_rows:
            by_order[fill.order_id].append(fill)
        return [self._to_state(order, by_order.get(order.id, [])) for order in orders]

    def _to_state(self, order: PaperOrder, fills: Sequence[PaperFill]) -> OrderState:
        base, quote_asset = order.symbol.split("/", 1)
        side = Side(order.side)
        status = OrderStatus(order.status)
        filled = order.filled_qty
        if filled > 0 and fills:
            total_qty = sum((fill.quantity for fill in fills), ZERO)
            total_quote = sum((fill.price * fill.quantity for fill in fills), ZERO)
            avg_fill_price = total_quote / total_qty if total_qty > 0 else ZERO
        else:
            avg_fill_price = ZERO
        exchange_status = (
            "live" if status in (OrderStatus.OPEN, OrderStatus.PARTIALLY_FILLED) else status.value
        )
        fee = sum((fill.fee for fill in fills), ZERO)
        fee_currency = (
            fills[0].fee_currency
            if fills and fills[0].fee_currency
            else (base if side is Side.BUY else quote_asset)
        )
        return OrderState(
            exchange_order_id=order.exchange_order_id or "",
            client_oid=order.client_oid,
            symbol=order.symbol,
            side=side,
            order_type=OrderType(order.order_type),
            price=order.price,
            quantity=order.quantity,
            filled_qty=filled,
            avg_fill_price=avg_fill_price,
            fee=fee,
            fee_currency=fee_currency,
            status=status,
            exchange_status=exchange_status,
            created_at=order.created_at,
            updated_at=order.updated_at,
            is_plan=bool(order.is_plan),
            trigger_type=order.trigger_type,
            trigger_price=order.trigger_price,
            parent_exchange_order_id=order.parent_exchange_order_id,
        )

    def _to_fill(self, fill: PaperFill, order: PaperOrder) -> FillState:
        base, quote_asset = order.symbol.split("/", 1)
        side = Side(order.side)
        return FillState(
            exchange_trade_id=fill.exchange_trade_id,
            exchange_order_id=order.exchange_order_id or "",
            client_oid=order.client_oid,
            symbol=order.symbol,
            side=side,
            price=fill.price,
            quantity=fill.quantity,
            quote_amount=fill.quote_amount,
            fee=fill.fee,
            fee_currency=fill.fee_currency or (base if side is Side.BUY else quote_asset),
            filled_at=fill.filled_at,
        )

    def _publish(self, events: Sequence[PrivateEvent]) -> None:
        for event in events:
            self._private_queue.put_nowait(event)
