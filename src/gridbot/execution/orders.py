"""OrderManager: order lifecycle, hard-cap reservations, idempotent fills, plan orders and recovery."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from uuid import uuid4

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.orm.attributes import flag_modified

from gridbot.db.logs import log_system
from gridbot.db.models import Fill, IntentRow, Order, StrategyRun
from gridbot.domain.types import (
    CancelAction,
    CancelOrderRequest,
    CancelOrdersAction,
    CancelPlanAction,
    FillState,
    Mode,
    ModifyPlanAction,
    ModifyPlanOrderRequest,
    OrderRef,
    OrderState,
    OrderStatus,
    OrderType,
    PlaceAction,
    PlaceOrderRequest,
    PlacePlanAction,
    PlanOrderRequest,
    ReplaceAction,
    ResolvedOrder,
    RunStatus,
    Side,
    TimeInForce,
)
from gridbot.execution.protocol import (
    ExchangeRejected,
    ExchangeTransportError,
    RateLimitError,
    make_client_oid,
)
from gridbot.risk.manager import RiskManager

_ZERO = Decimal("0")
_TERMINAL_ORDER_STATUSES = frozenset({"filled", "canceled", "rejected", "expired"})
_TERMINAL_INTENT_STATUSES = frozenset({"executed", "canceled", "failed"})
_IN_FLIGHT_ORDER_STATUSES = ("submitting", "unknown", "open")


def _utcnow() -> datetime:
    return datetime.now(UTC)


def _mode_value(mode: Mode | str) -> str:
    return mode.value if isinstance(mode, Mode) else str(mode)


def _touch(row: Order, now: datetime) -> None:
    """Set updated_at even when the new value equals the stored one.

    The injected clock in tests can produce the same timestamp twice; SQLAlchemy
    would treat the attribute as unchanged, omit it from the UPDATE and let the
    column's ``onupdate=func.now()`` write wall-clock time instead.
    """
    row.updated_at = now
    flag_modified(row, "updated_at")


@dataclass(frozen=True)
class OrderOutcome:
    ok: bool
    order_id: str | None = None
    status: OrderStatus | None = None
    error_code: str | None = None
    error_message: str | None = None


class OrderManager:
    """Owns local order rows, exchange submission, fills and reservations."""

    def __init__(
        self,
        adapter,
        risk: RiskManager,
        session_factory: async_sessionmaker[AsyncSession],
        *,
        clock=_utcnow,
        unknown_order_grace_s: int = 60,
    ) -> None:
        self._adapter = adapter
        self._risk = risk
        self._session_factory = session_factory
        self._clock = clock
        self._unknown_order_grace_s = unknown_order_grace_s

    # ------------------------------------------------------------------
    # intent helpers
    # ------------------------------------------------------------------
    async def _update_intent(
        self,
        session: AsyncSession,
        intent_id: str | None,
        status: str,
        *,
        reject_code: str | None = None,
        reject_detail: str | None = None,
    ) -> None:
        if not intent_id:
            return
        intent = await session.get(IntentRow, intent_id)
        if intent is None:
            return
        if intent.status in _TERMINAL_INTENT_STATUSES:
            return
        intent.status = status
        if reject_code is not None:
            intent.reject_code = reject_code
        if reject_detail is not None:
            intent.reject_detail = reject_detail

    async def _update_intent_standalone(
        self,
        intent_id: str | None,
        status: str,
        *,
        reject_code: str | None = None,
        reject_detail: str | None = None,
    ) -> None:
        if not intent_id:
            return
        async with self._session_factory() as session:
            await self._update_intent(
                session, intent_id, status, reject_code=reject_code, reject_detail=reject_detail
            )
            await session.commit()

    @staticmethod
    def _terminal_intent_status(status: OrderStatus, filled_qty: Decimal) -> str:
        if status is OrderStatus.FILLED:
            return "executed"
        if filled_qty > _ZERO:
            return "partially_filled"
        if status is OrderStatus.REJECTED:
            return "failed"
        return "canceled"

    @staticmethod
    async def _find_order(session: AsyncSession, ref: OrderRef) -> Order | None:
        row: Order | None = None
        if ref.order_id:
            row = await session.get(Order, ref.order_id)
        if row is None and ref.client_oid:
            row = (
                await session.execute(select(Order).where(Order.client_oid == ref.client_oid))
            ).scalar_one_or_none()
        return row

    # ------------------------------------------------------------------
    # placement
    # ------------------------------------------------------------------
    async def place(
        self,
        action: PlaceAction | PlacePlanAction,
        *,
        run_id: str,
        mode: Mode | str,
        reference_price: Decimal | None,
        require_running_run: bool = False,
    ) -> OrderOutcome:
        resolved = action.order
        is_plan = isinstance(action, PlacePlanAction)
        mode_value = _mode_value(mode)
        now = self._clock()
        order_id = str(uuid4())
        client_oid = make_client_oid()
        side = resolved.side
        price = resolved.price
        quantity = resolved.quantity
        if quantity is None or quantity <= _ZERO:
            return OrderOutcome(
                False,
                error_code="invalid_request",
                error_message="order quantity must be positive",
            )
        if price is not None and price <= _ZERO:
            return OrderOutcome(
                False,
                error_code="invalid_request",
                error_message="order price must be positive",
            )
        if resolved.order_type is OrderType.LIMIT and price is None:
            return OrderOutcome(
                False,
                error_code="invalid_request",
                error_message="limit order requires price",
            )
        if is_plan:
            if resolved.order_type is not OrderType.LIMIT:
                return OrderOutcome(
                    False,
                    error_code="invalid_request",
                    error_message="plan order must be limit",
                )
            if resolved.trigger is None or resolved.trigger.trigger_price <= _ZERO:
                return OrderOutcome(
                    False,
                    error_code="invalid_request",
                    error_message="plan order requires a positive trigger price",
                )
        quote_amount = resolved.quote_amount
        if quote_amount is None and price is not None:
            quote_amount = price * quantity
        if quote_amount is not None and quote_amount <= _ZERO:
            return OrderOutcome(
                False,
                error_code="invalid_request",
                error_message="order notional must be positive",
            )

        trigger_json = None
        if is_plan:
            assert resolved.trigger is not None
            trigger_json = {
                "trigger_type": resolved.trigger.trigger_type,
                "trigger_price": str(resolved.trigger.trigger_price),
            }

        order = Order(
            id=order_id,
            intent_id=action.intent_id,
            run_id=run_id,
            mode=mode_value,
            client_oid=client_oid,
            exchange_order_id=None,
            symbol=resolved.symbol,
            side=side.value,
            order_type=resolved.order_type.value,
            price=price,
            quantity=quantity,
            quote_amount=quote_amount,
            filled_qty=_ZERO,
            avg_fill_price=None,
            fee=_ZERO,
            fee_currency=None,
            status=OrderStatus.SUBMITTING.value,
            exchange_status=None,
            purpose=resolved.purpose,
            grid_level_price=resolved.grid_level_price,
            parent_order_id=None,
            is_plan=is_plan,
            trigger_json=trigger_json,
            created_at=now,
            updated_at=now,
            submitted_at=None,
            terminal_at=None,
        )

        async with self._session_factory() as session:
            # The stop command can mark the run stopped while an evaluation is
            # already past its own in-memory status check. Re-read the run in
            # the same transaction that creates the order so a stopped run can
            # never commit a fresh order after the stop completed.
            if require_running_run:
                run = await session.get(StrategyRun, run_id)
                if run is None or run.status != RunStatus.RUNNING.value:
                    return OrderOutcome(
                        False,
                        error_code="strategy_stopped",
                        error_message=f"策略运行 {run_id} 不在运行中，拒绝下单",
                    )
            session.add(order)
            await session.flush()
            if side is Side.BUY:
                rejection = await self._risk.check_and_reserve(
                    session,
                    order_id=order_id,
                    mode=mode,
                    symbol=resolved.symbol,
                    notional=quote_amount if quote_amount is not None else _ZERO,
                    reference_price=reference_price,
                    now=now,
                )
                if rejection is not None:
                    await session.rollback()
                    return OrderOutcome(
                        False,
                        error_code=rejection.code,
                        error_message=rejection.detail,
                    )
            await session.commit()

        try:
            if is_plan:
                assert resolved.trigger is not None
                assert price is not None
                plan_req = PlanOrderRequest(
                    order_id=order_id,
                    client_oid=client_oid,
                    symbol=resolved.symbol,
                    side=side,
                    order_type=resolved.order_type,
                    price=price,
                    quantity=quantity,
                    trigger_type=resolved.trigger.trigger_type,
                    trigger_price=resolved.trigger.trigger_price,
                    time_in_force=resolved.time_in_force,
                    purpose=resolved.purpose,
                )
                ack = await self._adapter.place_plan_order(plan_req)
            else:
                order_req = PlaceOrderRequest(
                    order_id=order_id,
                    client_oid=client_oid,
                    symbol=resolved.symbol,
                    side=side,
                    order_type=resolved.order_type,
                    quantity=quantity,
                    price=price,
                    time_in_force=resolved.time_in_force,
                    purpose=resolved.purpose,
                )
                ack = await self._adapter.place_order(order_req)
        except ExchangeRejected as exc:
            return await self._handle_place_rejected(action.intent_id, order_id, exc)
        except (ExchangeTransportError, RateLimitError) as exc:
            return await self._handle_place_unknown(action.intent_id, order_id, exc)

        async with self._session_factory() as session:
            row = (
                await session.execute(select(Order).where(Order.id == order_id).with_for_update())
            ).scalar_one_or_none()
            result_status = OrderStatus.OPEN
            if row is not None:
                now = self._clock()
                if row.exchange_order_id is None and ack.exchange_order_id:
                    row.exchange_order_id = ack.exchange_order_id
                if row.status in _IN_FLIGHT_ORDER_STATUSES:
                    if ack.status is not None and ack.status.value in _TERMINAL_ORDER_STATUSES:
                        row.status = ack.status.value
                        row.terminal_at = row.terminal_at or now
                        if ack.status is OrderStatus.FILLED:
                            # Leave the reservation to the fill/state flow: fills arrive
                            # after the ack and must consume the reservation themselves.
                            await self._update_intent(session, action.intent_id, "submitted")
                        else:
                            if row.side == Side.BUY.value:
                                await self._risk.release(session, order_id=order_id, now=now)
                            await self._update_intent(
                                session,
                                action.intent_id,
                                self._terminal_intent_status(ack.status, row.filled_qty),
                            )
                    else:
                        row.status = OrderStatus.OPEN.value
                if row.submitted_at is None:
                    row.submitted_at = now
                _touch(row, now)
                result_status = OrderStatus(row.status)
                if row.status not in _TERMINAL_ORDER_STATUSES:
                    await self._update_intent(session, action.intent_id, "submitted")
            await session.commit()
        return OrderOutcome(True, order_id=order_id, status=result_status)

    async def _handle_place_rejected(
        self, intent_id: str, order_id: str, exc: ExchangeRejected
    ) -> OrderOutcome:
        now = self._clock()
        async with self._session_factory() as session:
            row = (
                await session.execute(select(Order).where(Order.id == order_id).with_for_update())
            ).scalar_one_or_none()
            if row is not None and row.status not in _TERMINAL_ORDER_STATUSES:
                row.status = OrderStatus.REJECTED.value
                row.terminal_at = now
                row.exchange_status = exc.code
                _touch(row, now)
                await self._risk.release(session, order_id=order_id, now=now)
                await self._update_intent(
                    session, intent_id, "failed", reject_code=exc.code, reject_detail=str(exc)
                )
            await session.commit()
        return OrderOutcome(
            False,
            order_id=order_id,
            status=OrderStatus.REJECTED,
            error_code=exc.code,
            error_message=str(exc),
        )

    async def _handle_place_unknown(
        self, intent_id: str, order_id: str, exc: Exception
    ) -> OrderOutcome:
        now = self._clock()
        async with self._session_factory() as session:
            row = (
                await session.execute(select(Order).where(Order.id == order_id).with_for_update())
            ).scalar_one_or_none()
            result_status = OrderStatus.UNKNOWN
            if row is not None:
                if row.status == OrderStatus.SUBMITTING.value:
                    row.status = OrderStatus.UNKNOWN.value
                if row.submitted_at is None:
                    row.submitted_at = now
                _touch(row, now)
                result_status = OrderStatus(row.status)
                await self._update_intent(session, intent_id, "submitted")
            await session.commit()
        return OrderOutcome(
            False,
            order_id=order_id,
            status=result_status,
            error_code="transport_unknown",
            error_message=str(exc),
        )

    # ------------------------------------------------------------------
    # state and fill application
    # ------------------------------------------------------------------
    async def apply_order_state(
        self,
        state: OrderState,
        *,
        mode: Mode | str,
        parent_order_id: str | None = None,
    ) -> str | None:
        mode_value = _mode_value(mode)
        now = self._clock()
        status = state.status
        terminal = status.value in _TERMINAL_ORDER_STATUSES
        async with self._session_factory() as session:
            row = (
                await session.execute(
                    select(Order).where(Order.client_oid == state.client_oid).with_for_update()
                )
            ).scalar_one_or_none()
            parent: Order | None = None
            if row is None:
                if parent_order_id is not None:
                    parent = (
                        await session.execute(
                            select(Order).where(Order.id == parent_order_id).with_for_update()
                        )
                    ).scalar_one_or_none()
                elif state.parent_exchange_order_id:
                    parent = (
                        await session.execute(
                            select(Order)
                            .where(Order.exchange_order_id == state.parent_exchange_order_id)
                            .with_for_update()
                        )
                    ).scalar_one_or_none()
                if parent is None:
                    return None
                row = Order(
                    id=str(uuid4()),
                    intent_id=parent.intent_id,
                    run_id=parent.run_id,
                    mode=mode_value,
                    client_oid=state.client_oid,
                    exchange_order_id=state.exchange_order_id,
                    symbol=state.symbol,
                    side=state.side.value,
                    order_type=state.order_type.value,
                    price=state.price,
                    quantity=state.quantity,
                    quote_amount=(
                        state.price * state.quantity if state.price is not None else None
                    ),
                    filled_qty=state.filled_qty,
                    avg_fill_price=state.avg_fill_price,
                    fee=state.fee,
                    fee_currency=state.fee_currency,
                    status=status.value,
                    exchange_status=state.exchange_status,
                    purpose=parent.purpose,
                    grid_level_price=parent.grid_level_price,
                    parent_order_id=parent.id,
                    is_plan=False,
                    trigger_json=None,
                    created_at=state.created_at,
                    updated_at=now,
                    submitted_at=now,
                    terminal_at=now if terminal else None,
                )
                session.add(row)
                await session.flush()
            else:
                if row.status in _TERMINAL_ORDER_STATUSES and status is not OrderStatus.FILLED:
                    # Terminal states are absorbing; ignore stale non-terminal snapshots.
                    return row.id
                if row.exchange_order_id is None and state.exchange_order_id:
                    row.exchange_order_id = state.exchange_order_id
                row.status = status.value
                row.exchange_status = state.exchange_status
                row.filled_qty = state.filled_qty
                row.avg_fill_price = state.avg_fill_price
                row.fee = state.fee
                row.fee_currency = state.fee_currency
                _touch(row, now)
                if row.price is None and state.price is not None:
                    row.price = state.price
                if row.quantity != state.quantity:
                    row.quantity = state.quantity
                if row.is_plan and (state.trigger_type or state.trigger_price is not None):
                    existing = row.trigger_json or {}
                    row.trigger_json = {
                        "trigger_type": state.trigger_type or existing.get("trigger_type"),
                        "trigger_price": (
                            str(state.trigger_price)
                            if state.trigger_price is not None
                            else existing.get("trigger_price")
                        ),
                    }

            if terminal:
                if row.terminal_at is None:
                    row.terminal_at = now
                if row.is_plan:
                    await self._risk.release(session, order_id=row.id, now=now)
                    await self._update_intent(
                        session,
                        row.intent_id,
                        self._terminal_intent_status(status, state.filled_qty),
                    )
                elif row.parent_order_id is not None:
                    if parent is None:
                        parent = await session.get(Order, row.parent_order_id, with_for_update=True)
                    if parent is not None:
                        await self._risk.release(session, order_id=parent.id, now=now)
                        if status is OrderStatus.FILLED:
                            parent.status = OrderStatus.FILLED.value
                            parent.filled_qty = state.filled_qty
                            parent.avg_fill_price = state.avg_fill_price
                            parent.fee = state.fee
                            parent.terminal_at = parent.terminal_at or now
                            _touch(parent, now)
                            await self._update_intent(session, parent.intent_id, "executed")
                        else:
                            if parent.status not in _TERMINAL_ORDER_STATUSES:
                                parent.status = OrderStatus.CANCELED.value
                                parent.terminal_at = parent.terminal_at or now
                                _touch(parent, now)
                            await self._update_intent(
                                session,
                                parent.intent_id,
                                self._terminal_intent_status(status, state.filled_qty),
                            )
                else:
                    await self._risk.release(session, order_id=row.id, now=now)
                    await self._update_intent(
                        session,
                        row.intent_id,
                        self._terminal_intent_status(status, state.filled_qty),
                    )
            elif status is OrderStatus.PARTIALLY_FILLED:
                await self._update_intent(session, row.intent_id, "partially_filled")
            await session.commit()
            return row.id

    async def apply_fill(self, fill: FillState, *, mode: Mode | str) -> str | None:
        mode_value = _mode_value(mode)
        now = self._clock()
        async with self._session_factory() as session:
            row = (
                await session.execute(
                    select(Order).where(Order.client_oid == fill.client_oid).with_for_update()
                )
            ).scalar_one_or_none()
            if row is None and fill.exchange_order_id:
                row = (
                    await session.execute(
                        select(Order)
                        .where(Order.exchange_order_id == fill.exchange_order_id)
                        .with_for_update()
                    )
                ).scalar_one_or_none()
            # Re-check under the order lock so a WS fill event and the
            # reconciler backfill cannot both insert the same exchange trade.
            existing = (
                await session.execute(
                    select(Fill).where(Fill.exchange_trade_id == fill.exchange_trade_id)
                )
            ).scalar_one_or_none()
            if existing is not None:
                return existing.order_id
            if row is None:
                await session.rollback()
                return None
            session.add(
                Fill(
                    order_id=row.id,
                    mode=mode_value,
                    side=fill.side.value,
                    exchange_trade_id=fill.exchange_trade_id,
                    price=fill.price,
                    quantity=fill.quantity,
                    quote_amount=fill.quote_amount,
                    fee=fill.fee,
                    fee_currency=fill.fee_currency,
                    filled_at=fill.filled_at,
                )
            )
            old_filled = row.filled_qty or _ZERO
            new_filled = old_filled + fill.quantity
            old_avg = row.avg_fill_price or _ZERO
            if new_filled > _ZERO:
                row.avg_fill_price = (
                    old_avg * old_filled + fill.price * fill.quantity
                ) / new_filled
            row.filled_qty = new_filled
            row.fee = (row.fee or _ZERO) + fill.fee
            if fill.fee_currency:
                row.fee_currency = fill.fee_currency
            if new_filled >= row.quantity:
                row.status = OrderStatus.FILLED.value
                row.terminal_at = row.terminal_at or now
            elif row.status not in ("canceled", "expired", "rejected"):
                row.status = OrderStatus.PARTIALLY_FILLED.value
            _touch(row, now)
            await session.flush()
            await self._risk.apply_fill(
                session,
                order_id=row.parent_order_id or row.id,
                mode=mode,
                symbol=row.symbol,
                fill=fill,
            )
            if row.parent_order_id is not None:
                await self._update_intent(session, row.intent_id, "partially_filled")
            elif row.status == OrderStatus.FILLED.value:
                await self._update_intent(session, row.intent_id, "executed")
            elif row.status == OrderStatus.PARTIALLY_FILLED.value:
                await self._update_intent(session, row.intent_id, "partially_filled")
            await session.commit()
            return row.id

    async def _apply_synthetic_status(
        self, order_id: str, status: OrderStatus, mode: Mode | str
    ) -> None:
        async with self._session_factory() as session:
            row = await session.get(Order, order_id)
            if row is None:
                return
            trigger = row.trigger_json or {}
            trigger_price = trigger.get("trigger_price")
            state = OrderState(
                exchange_order_id=row.exchange_order_id or "",
                client_oid=row.client_oid,
                symbol=row.symbol,
                side=Side(row.side),
                order_type=OrderType(row.order_type),
                price=row.price,
                quantity=row.quantity,
                filled_qty=row.filled_qty,
                avg_fill_price=row.avg_fill_price or _ZERO,
                fee=row.fee,
                fee_currency=row.fee_currency or "",
                status=status,
                exchange_status=row.exchange_status or "",
                created_at=row.created_at,
                updated_at=self._clock(),
                is_plan=row.is_plan,
                trigger_type=trigger.get("trigger_type"),
                trigger_price=Decimal(trigger_price) if trigger_price is not None else None,
            )
        await self.apply_order_state(state, mode=mode)

    # ------------------------------------------------------------------
    # cancellation, modification, replacement
    # ------------------------------------------------------------------
    async def _cancel_single(
        self,
        order_id: str,
        ref: OrderRef,
        symbol: str,
        is_plan: bool,
        mode: Mode | str,
        *,
        intent_id: str | None,
    ) -> OrderOutcome:
        try:
            if is_plan:
                ack = await self._adapter.cancel_plan_order(
                    CancelOrderRequest(symbol=symbol, ref=ref)
                )
            else:
                ack = await self._adapter.cancel_order(CancelOrderRequest(symbol=symbol, ref=ref))
        except ExchangeRejected as exc:
            if exc.code == "order_not_found":
                await self._apply_synthetic_status(order_id, OrderStatus.CANCELED, mode)
                await self._update_intent_standalone(intent_id, "executed")
                return OrderOutcome(True, order_id=order_id, status=OrderStatus.CANCELED)
            await self._update_intent_standalone(
                intent_id, "failed", reject_code=exc.code, reject_detail=str(exc)
            )
            return OrderOutcome(
                False, order_id=order_id, error_code=exc.code, error_message=str(exc)
            )
        except (ExchangeTransportError, RateLimitError) as exc:
            await self._update_intent_standalone(
                intent_id, "failed", reject_code="transport_unknown", reject_detail=str(exc)
            )
            return OrderOutcome(
                False,
                order_id=order_id,
                error_code="transport_unknown",
                error_message=str(exc),
            )

        state: OrderState | None = None
        try:
            state = await self._adapter.order_info(ref, is_plan=is_plan)
        except ExchangeRejected as exc:
            if exc.code == "order_not_found":
                await self._apply_synthetic_status(order_id, OrderStatus.CANCELED, mode)
                await self._update_intent_standalone(intent_id, "executed")
                return OrderOutcome(True, order_id=order_id, status=OrderStatus.CANCELED)
            state = None
        except (ExchangeTransportError, RateLimitError):
            state = None

        if state is not None:
            await self.apply_order_state(state, mode=mode)
            result_status = state.status
        else:
            result_status = ack.status or OrderStatus.OPEN
            if result_status.value in _TERMINAL_ORDER_STATUSES:
                await self._apply_synthetic_status(order_id, result_status, mode)
        await self._update_intent_standalone(
            intent_id,
            "executed" if result_status.value in _TERMINAL_ORDER_STATUSES else "submitted",
        )
        return OrderOutcome(True, order_id=order_id, status=result_status)

    async def cancel(
        self, action: CancelAction | CancelPlanAction, *, mode: Mode | str
    ) -> OrderOutcome:
        ref = action.ref
        async with self._session_factory() as session:
            row = await self._find_order(session, ref)
            if row is None:
                return OrderOutcome(
                    False,
                    order_id=ref.order_id,
                    error_code="order_not_found",
                    error_message=f"order not found: {ref.order_id}",
                )
            if isinstance(action, CancelPlanAction) != bool(row.is_plan):
                return OrderOutcome(
                    False,
                    order_id=row.id,
                    error_code="invalid_cancel",
                    error_message="cancel action does not match order kind",
                )
            row_ref = OrderRef(row.id, row.client_oid, row.exchange_order_id)
            symbol = action.symbol or row.symbol
            is_plan = bool(row.is_plan)
            order_id = row.id
        return await self._cancel_single(
            order_id, row_ref, symbol, is_plan, mode, intent_id=action.intent_id
        )

    async def modify_plan(
        self,
        action: ModifyPlanAction,
        *,
        mode: Mode | str,
        reference_price: Decimal | None,
    ) -> OrderOutcome:
        now = self._clock()
        ref = action.ref
        async with self._session_factory() as session:
            row = await self._find_order(session, ref)
            if row is None or not row.is_plan:
                return OrderOutcome(
                    False,
                    order_id=ref.order_id,
                    error_code="order_not_found",
                    error_message=f"plan order not found: {ref.order_id}",
                )
            order_id = row.id
            if action.symbol is not None and action.symbol != row.symbol:
                return OrderOutcome(
                    False,
                    order_id=order_id,
                    error_code="invalid_request",
                    error_message="symbol mismatch",
                )
            symbol = row.symbol
            side = Side(row.side)
            row_ref = OrderRef(row.id, row.client_oid, row.exchange_order_id)
            if row.status in _TERMINAL_ORDER_STATUSES:
                return OrderOutcome(
                    False,
                    order_id=order_id,
                    error_code="order_not_open",
                    error_message="plan order is terminal",
                )
            if action.price is None and action.quantity is None and action.trigger is None:
                return OrderOutcome(
                    False,
                    order_id=order_id,
                    error_code="invalid_request",
                    error_message="nothing to modify",
                )
            old_price = row.price
            old_qty = row.quantity
            old_amount = (
                row.quote_amount
                if row.quote_amount is not None
                else ((old_price * old_qty) if old_price is not None else _ZERO)
            )
        new_price = action.price if action.price is not None else old_price
        new_qty = action.quantity if action.quantity is not None else old_qty
        if new_price is None or new_qty is None:
            return OrderOutcome(
                False,
                order_id=order_id,
                error_code="invalid_request",
                error_message="plan order requires price and quantity",
            )
        if new_price <= _ZERO or new_qty <= _ZERO:
            return OrderOutcome(
                False,
                order_id=order_id,
                error_code="invalid_request",
                error_message="plan order price and quantity must be positive",
            )
        if action.trigger is not None and action.trigger.trigger_price <= _ZERO:
            return OrderOutcome(
                False,
                order_id=order_id,
                error_code="invalid_request",
                error_message="trigger price must be positive",
            )
        new_amount = new_price * new_qty

        if side is Side.BUY:
            async with self._session_factory() as session:
                rejection = await self._risk.adjust_reservation(
                    session,
                    order_id=order_id,
                    new_amount=new_amount,
                    mode=mode,
                    symbol=symbol,
                    reference_price=reference_price,
                    now=now,
                )
                if rejection is not None:
                    await session.rollback()
                    return OrderOutcome(
                        False,
                        order_id=order_id,
                        error_code=rejection.code,
                        error_message=rejection.detail,
                    )
                await session.commit()

        try:
            await self._adapter.modify_plan_order(
                ModifyPlanOrderRequest(
                    symbol=symbol,
                    ref=row_ref,
                    new_price=action.price,
                    new_quantity=action.quantity,
                    new_trigger_price=(
                        action.trigger.trigger_price if action.trigger is not None else None
                    ),
                )
            )
        except (ExchangeRejected, ExchangeTransportError, RateLimitError) as exc:
            if side is Side.BUY:
                async with self._session_factory() as session:
                    restore_rejection = await self._risk.adjust_reservation(
                        session,
                        order_id=order_id,
                        new_amount=old_amount,
                        mode=mode,
                        symbol=symbol,
                        reference_price=reference_price,
                        now=now,
                    )
                    if restore_rejection is not None:
                        await log_system(
                            session,
                            level="error",
                            source="execution",
                            message="modify_plan_restore_failed",
                            detail={
                                "order_id": order_id,
                                "old_amount": str(old_amount),
                                "code": restore_rejection.code,
                                "detail": restore_rejection.detail,
                            },
                        )
                    await session.commit()
            code = exc.code if isinstance(exc, ExchangeRejected) else "transport_unknown"
            await self._update_intent_standalone(
                action.intent_id, "failed", reject_code=code, reject_detail=str(exc)
            )
            return OrderOutcome(False, order_id=order_id, error_code=code, error_message=str(exc))

        async with self._session_factory() as session:
            row = (
                await session.execute(select(Order).where(Order.id == order_id).with_for_update())
            ).scalar_one_or_none()
            if row is not None:
                row.price = new_price
                row.quantity = new_qty
                row.quote_amount = new_amount
                if action.trigger is not None:
                    row.trigger_json = {
                        "trigger_type": action.trigger.trigger_type,
                        "trigger_price": str(action.trigger.trigger_price),
                    }
                _touch(row, now)
                await self._update_intent(session, action.intent_id, "executed")
            await session.commit()
        return OrderOutcome(True, order_id=order_id, status=OrderStatus.OPEN)

    async def replace(
        self,
        action: ReplaceAction,
        *,
        run_id: str,
        mode: Mode | str,
        reference_price: Decimal | None,
    ) -> OrderOutcome:
        ref = action.ref
        if action.price is None or action.price <= _ZERO:
            return OrderOutcome(
                False,
                order_id=ref.order_id,
                error_code="invalid_request",
                error_message="replace price must be positive",
            )
        if action.quantity is None or action.quantity <= _ZERO:
            return OrderOutcome(
                False,
                order_id=ref.order_id,
                error_code="invalid_request",
                error_message="replace quantity must be positive",
            )
        async with self._session_factory() as session:
            row = await self._find_order(session, ref)
            if row is None:
                return OrderOutcome(
                    False,
                    order_id=ref.order_id,
                    error_code="order_not_found",
                    error_message=f"order not found: {ref.order_id}",
                )
            if row.is_plan:
                return OrderOutcome(
                    False,
                    order_id=row.id,
                    error_code="invalid_replace",
                    error_message="plan orders must be modified, not replaced",
                )
            if row.status in _TERMINAL_ORDER_STATUSES:
                return OrderOutcome(
                    False,
                    order_id=row.id,
                    error_code="invalid_replace",
                    error_message="cannot replace a terminal order",
                )
            if action.symbol is not None and action.symbol != row.symbol:
                return OrderOutcome(
                    False,
                    order_id=row.id,
                    error_code="invalid_request",
                    error_message="symbol mismatch",
                )
            order_id = row.id
            row_ref = OrderRef(row.id, row.client_oid, row.exchange_order_id)
            symbol = row.symbol
            side = Side(row.side)
            order_type = OrderType(row.order_type)
            purpose = row.purpose
            grid_level_price = row.grid_level_price

        cancelled = await self._cancel_single(
            order_id, row_ref, symbol, False, mode, intent_id=None
        )
        if not cancelled.ok:
            return cancelled
        if cancelled.status is not OrderStatus.CANCELED:
            return OrderOutcome(
                False,
                order_id=order_id,
                status=cancelled.status,
                error_code="invalid_replace",
                error_message="old order was not canceled",
            )

        resolved = ResolvedOrder(
            intent_id=action.intent_id,
            symbol=symbol,
            side=side,
            order_type=order_type,
            price=action.price,
            quantity=action.quantity,
            quote_amount=None,
            time_in_force=TimeInForce.GTC,
            purpose=purpose,
            is_plan=False,
            trigger=None,
            grid_level_price=grid_level_price,
        )
        return await self.place(
            PlaceAction(intent_id=action.intent_id, order=resolved),
            run_id=run_id,
            mode=mode,
            reference_price=reference_price,
        )

    async def _cancel_many(
        self,
        *,
        mode: Mode | str,
        run_id: str | None,
        symbol: str | None,
        intent_id: str | None,
    ) -> list[OrderOutcome]:
        mode_value = _mode_value(mode)
        async with self._session_factory() as session:
            stmt = select(Order).where(
                Order.mode == mode_value,
                Order.status.notin_(list(_TERMINAL_ORDER_STATUSES)),
            )
            if run_id is not None:
                stmt = stmt.where(Order.run_id == run_id)
            if symbol is not None:
                stmt = stmt.where(Order.symbol == symbol)
            stmt = stmt.order_by(Order.is_plan.asc(), Order.created_at.asc(), Order.id.asc())
            rows = list((await session.execute(stmt)).scalars().all())
            targets = [
                (
                    row.id,
                    OrderRef(row.id, row.client_oid, row.exchange_order_id),
                    row.symbol,
                    row.is_plan,
                )
                for row in rows
            ]
        outcomes: list[OrderOutcome] = []
        for order_id, ref, sym, is_plan in targets:
            outcomes.append(
                await self._cancel_single(order_id, ref, sym, is_plan, mode, intent_id=intent_id)
            )
        return outcomes

    async def cancel_run_orders(
        self, action: CancelOrdersAction, *, mode: Mode | str
    ) -> list[OrderOutcome]:
        return await self._cancel_many(
            mode=mode,
            run_id=action.run_id,
            symbol=action.symbol,
            intent_id=action.intent_id,
        )

    async def cancel_all_orders(
        self, *, mode: Mode | str, symbol: str | None = None
    ) -> list[OrderOutcome]:
        return await self._cancel_many(mode=mode, run_id=None, symbol=symbol, intent_id=None)

    # ------------------------------------------------------------------
    # crash recovery
    # ------------------------------------------------------------------
    async def recover_unknown(self, *, mode: Mode | str, now: datetime | None = None) -> int:
        mode_value = _mode_value(mode)
        current = now if now is not None else self._clock()
        cutoff = current - timedelta(seconds=self._unknown_order_grace_s)
        async with self._session_factory() as session:
            rows = list(
                (
                    await session.execute(
                        select(Order).where(
                            Order.mode == mode_value,
                            Order.status.in_(("submitting", "unknown")),
                            Order.updated_at <= cutoff,
                        )
                    )
                )
                .scalars()
                .all()
            )
            targets = [
                (
                    row.id,
                    OrderRef(row.id, row.client_oid, row.exchange_order_id),
                    row.is_plan,
                    row.intent_id,
                )
                for row in rows
            ]
        recovered = 0
        for order_id, ref, is_plan, intent_id in targets:
            try:
                state = await self._adapter.order_info(ref, is_plan=is_plan)
            except ExchangeRejected as exc:
                if exc.code != "order_not_found":
                    continue
                async with self._session_factory() as session:
                    row = (
                        await session.execute(
                            select(Order).where(Order.id == order_id).with_for_update()
                        )
                    ).scalar_one_or_none()
                    if row is None or row.status not in ("submitting", "unknown"):
                        await session.rollback()
                        continue
                    row.status = OrderStatus.REJECTED.value
                    row.terminal_at = row.terminal_at or current
                    row.exchange_status = exc.code
                    row.updated_at = current
                    await self._risk.release(session, order_id=order_id, now=current)
                    await self._update_intent(
                        session,
                        intent_id,
                        "failed",
                        reject_code="order_not_found",
                        reject_detail=str(exc),
                    )
                    await log_system(
                        session,
                        level="warning",
                        source="audit",
                        message="unknown_order_expired",
                        detail={"order_id": order_id, "client_oid": ref.client_oid},
                    )
                    await session.commit()
                recovered += 1
                continue
            except (ExchangeTransportError, RateLimitError):
                continue
            await self.apply_order_state(state, mode=mode)
            recovered += 1
        return recovered
