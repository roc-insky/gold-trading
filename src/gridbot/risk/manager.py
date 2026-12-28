"""Risk manager: hard caps, buy reservations, rolling window and limit updates.

Write paths lock the single ``risk_state`` row with ``SELECT ... FOR UPDATE``.
Every helper that receives a ``session`` reads and writes in that caller-owned
transaction and never opens a new session or commits; only ``update_limits``
opens its own transaction (and audit log).
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from gridbot.db.logs import log_system
from gridbot.db.models import (
    Balance,
    EngineStatus,
    Fill,
    Order,
    Reservation,
    RiskLimitsRow,
    RiskState,
    StrategyConfig,
)
from gridbot.db.models import PositionState as PositionStateRow
from gridbot.db.session import session_scope
from gridbot.domain.money import to_decimal
from gridbot.domain.types import FillState, Mode, Side
from gridbot.risk.position import PositionState, apply_buy, apply_sell

_ZERO = Decimal("0")
_DEFAULT_MODE = "paper"
_DEFAULT_SYMBOL = "USDGO/USDT"


def utcnow() -> datetime:
    """Default clock for the risk manager (timezone-aware UTC)."""
    return datetime.now(UTC)


@dataclass(frozen=True)
class RiskLimits:
    per_order_cap: Decimal = Decimal("30")
    exposure_cap: Decimal = Decimal("100")
    buy_cumulative_cap: Decimal = Decimal("300")
    window_hours: int = 24


@dataclass(frozen=True)
class RiskUsage:
    exposure_used: Decimal
    robot_cost: Decimal
    external_value: Decimal
    active_buy_reserved: Decimal
    window_used: Decimal
    window_filled: Decimal
    window_reserved: Decimal


@dataclass(frozen=True)
class RiskRejection:
    code: str
    limit: str
    current: Decimal
    requested: Decimal
    excess: Decimal
    detail: str


@dataclass(frozen=True)
class RiskUpdateResult:
    ok: bool
    rejection: RiskRejection | None
    limits: RiskLimits


def _mode_value(mode: Mode | str) -> str:
    return mode.value if isinstance(mode, Mode) else str(mode)


def _split_symbol(symbol: str) -> tuple[str, str]:
    if "/" not in symbol:
        raise ValueError(f"invalid symbol: {symbol!r}")
    base, quote = symbol.split("/", 1)
    return base, quote


def _decimal_text(value: Decimal) -> str:
    """Canonical decimal text without exponent or trailing zeros (for audit JSON)."""
    return format(to_decimal(value).normalize(), "f")


def _limits_dict(limits: RiskLimits) -> dict[str, Any]:
    return {
        "per_order_cap": _decimal_text(limits.per_order_cap),
        "exposure_cap": _decimal_text(limits.exposure_cap),
        "buy_cumulative_cap": _decimal_text(limits.buy_cumulative_cap),
        "window_hours": int(limits.window_hours),
    }


def _missing_reference_rejection(amount: Decimal) -> RiskRejection:
    return RiskRejection(
        code="risk_no_reference_price",
        limit="reference_price",
        current=_ZERO,
        requested=amount,
        excess=_ZERO,
        detail=f"缺少参考价，无法估值外部持仓（本次金额 {amount}），拒绝买入",
    )


def _missing_balance_rejection(amount: Decimal) -> RiskRejection:
    return RiskRejection(
        code="risk_no_balance_snapshot",
        limit="exposure_cap",
        current=_ZERO,
        requested=amount,
        excess=_ZERO,
        detail=f"缺少基础币余额快照，无法计算持仓敞口（本次金额 {amount}），拒绝买入",
    )


def _validate_new_limits(old: RiskLimits, new: RiskLimits) -> RiskRejection | None:
    for name in ("per_order_cap", "exposure_cap", "buy_cumulative_cap"):
        candidate = to_decimal(getattr(new, name))
        if candidate <= _ZERO:
            current = to_decimal(getattr(old, name))
            return RiskRejection(
                code="invalid_limits",
                limit=name,
                current=current,
                requested=candidate,
                excess=_ZERO,
                detail=f"上限配置无效：{name} 必须大于 0（当前 {current}，新值 {candidate}）",
            )

    window_hours = new.window_hours
    valid_window = (
        isinstance(window_hours, int)
        and not isinstance(window_hours, bool)
        and 1 <= window_hours <= 168
    )
    if not valid_window:
        requested = (
            Decimal(window_hours)
            if isinstance(window_hours, int) and not isinstance(window_hours, bool)
            else _ZERO
        )
        return RiskRejection(
            code="invalid_limits",
            limit="window_hours",
            current=Decimal(old.window_hours),
            requested=requested,
            excess=_ZERO,
            detail=(
                "上限配置无效：window_hours 必须在 1 到 168 之间"
                f"（当前 {old.window_hours}，新值 {window_hours}）"
            ),
        )
    return None


class RiskManager:
    """Enforces the three hard caps and owns buy reservation accounting."""

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        *,
        clock=utcnow,
    ) -> None:
        self._session_factory = session_factory
        self._clock = clock

    # ------------------------------------------------------------------
    # locks and reads
    # ------------------------------------------------------------------

    async def _lock_risk_state(self, session: AsyncSession) -> None:
        """Create the state row if needed and lock it until transaction end."""
        await session.execute(
            pg_insert(RiskState).values(id=1).on_conflict_do_nothing(index_elements=["id"])
        )
        result = await session.execute(
            select(RiskState.id).where(RiskState.id == 1).with_for_update()
        )
        result.scalar_one()

    async def get_limits(self, session: AsyncSession) -> RiskLimits:
        row = await session.get(RiskLimitsRow, 1)
        if row is None:
            raise RuntimeError("risk_limits row is missing; call ensure_defaults first")
        return RiskLimits(
            per_order_cap=to_decimal(row.per_order_cap),
            exposure_cap=to_decimal(row.exposure_cap),
            buy_cumulative_cap=to_decimal(row.buy_cumulative_cap),
            window_hours=int(row.window_hours),
        )

    async def usage(
        self,
        session: AsyncSession,
        *,
        mode: Mode | str,
        symbol: str,
        reference_price: Decimal | None,
        now: datetime | None = None,
    ) -> RiskUsage:
        mode_value = _mode_value(mode)
        base_asset, _quote_asset = _split_symbol(symbol)
        current_now = now if now is not None else self._clock()

        position = await session.get(PositionStateRow, (mode_value, symbol))
        robot_qty = to_decimal(position.robot_qty) if position is not None else _ZERO
        robot_cost = to_decimal(position.robot_cost) if position is not None else _ZERO

        balance = await session.get(Balance, (mode_value, base_asset))
        balance_total = (
            to_decimal(balance.available) + to_decimal(balance.frozen)
            if balance is not None
            else _ZERO
        )
        external_qty = balance_total - robot_qty
        external_qty = max(external_qty, _ZERO)
        external_value = (
            external_qty * to_decimal(reference_price) if reference_price is not None else _ZERO
        )

        reserved_stmt = (
            select(func.coalesce(func.sum(Reservation.amount - Reservation.consumed_amount), 0))
            .join(Order, Order.id == Reservation.order_id)
            .where(
                Reservation.state == "active",
                Reservation.mode == mode_value,
                Order.side == "buy",
            )
        )
        active_buy_reserved = to_decimal((await session.execute(reserved_stmt)).scalar_one() or 0)

        limits = await self.get_limits(session)
        cutoff = current_now - timedelta(hours=limits.window_hours)
        filled_stmt = select(func.coalesce(func.sum(Fill.quote_amount), 0)).where(
            Fill.mode == mode_value,
            Fill.side == "buy",
            Fill.filled_at > cutoff,
        )
        window_filled = to_decimal((await session.execute(filled_stmt)).scalar_one() or 0)

        window_reserved = active_buy_reserved
        window_used = window_filled + window_reserved
        exposure_used = robot_cost + external_value + active_buy_reserved
        return RiskUsage(
            exposure_used=exposure_used,
            robot_cost=robot_cost,
            external_value=external_value,
            active_buy_reserved=active_buy_reserved,
            window_used=window_used,
            window_filled=window_filled,
            window_reserved=window_reserved,
        )

    # ------------------------------------------------------------------
    # buy reservation lifecycle
    # ------------------------------------------------------------------

    async def check_and_reserve(
        self,
        session: AsyncSession,
        *,
        order_id: str,
        mode: Mode | str,
        symbol: str,
        notional: Decimal,
        reference_price: Decimal | None,
        now: datetime | None = None,
    ) -> RiskRejection | None:
        await self._lock_risk_state(session)
        mode_value = _mode_value(mode)
        amount = to_decimal(notional)

        if reference_price is None:
            return _missing_reference_rejection(amount)
        base_asset, _quote_asset = _split_symbol(symbol)
        if await session.get(Balance, (mode_value, base_asset)) is None:
            return _missing_balance_rejection(amount)

        limits = await self.get_limits(session)
        current_now = now if now is not None else self._clock()
        current = await self.usage(
            session,
            mode=mode,
            symbol=symbol,
            reference_price=reference_price,
            now=current_now,
        )

        if amount > limits.per_order_cap:
            excess = amount - limits.per_order_cap
            return RiskRejection(
                code="risk_per_order_cap",
                limit="per_order_cap",
                current=limits.per_order_cap,
                requested=amount,
                excess=excess,
                detail=(
                    f"超过单笔上限 per_order_cap（上限 {limits.per_order_cap}）："
                    f"当前 {limits.per_order_cap}，本次金额 {amount}，超出 {excess}"
                ),
            )

        exposure_excess = current.exposure_used + amount - limits.exposure_cap
        if exposure_excess > _ZERO:
            return RiskRejection(
                code="risk_exposure_cap",
                limit="exposure_cap",
                current=current.exposure_used,
                requested=amount,
                excess=exposure_excess,
                detail=(
                    f"超过持仓敞口上限 exposure_cap（上限 {limits.exposure_cap}）："
                    f"当前占用 {current.exposure_used}，本次金额 {amount}，超出 {exposure_excess}"
                ),
            )

        cumulative_excess = current.window_used + amount - limits.buy_cumulative_cap
        if cumulative_excess > _ZERO:
            return RiskRejection(
                code="risk_buy_cumulative_cap",
                limit="buy_cumulative_cap",
                current=current.window_used,
                requested=amount,
                excess=cumulative_excess,
                detail=(
                    f"超过买入累计上限 buy_cumulative_cap（上限 {limits.buy_cumulative_cap}）："
                    f"当前已用 {current.window_used}，本次金额 {amount}，超出 {cumulative_excess}"
                ),
            )

        session.add(
            Reservation(
                order_id=order_id,
                mode=mode_value,
                amount=amount,
                consumed_amount=_ZERO,
                state="active",
                created_at=current_now,
            )
        )
        return None

    async def adjust_reservation(
        self,
        session: AsyncSession,
        *,
        order_id: str,
        new_amount: Decimal,
        mode: Mode | str,
        symbol: str,
        reference_price: Decimal | None,
        now: datetime | None = None,
    ) -> RiskRejection | None:
        await self._lock_risk_state(session)
        mode_value = _mode_value(mode)
        amount = to_decimal(new_amount)

        reservation = (
            await session.execute(
                select(Reservation)
                .where(Reservation.order_id == order_id, Reservation.state == "active")
                .with_for_update()
            )
        ).scalar_one_or_none()
        if reservation is None:
            return RiskRejection(
                code="invalid_limits",
                limit="reservation",
                current=_ZERO,
                requested=amount,
                excess=_ZERO,
                detail=f"未找到订单 {order_id} 的活跃预占，无法调整",
            )

        consumed = to_decimal(reservation.consumed_amount)
        current_amount = to_decimal(reservation.amount)
        if amount < consumed:
            return RiskRejection(
                code="invalid_limits",
                limit="reservation",
                current=consumed,
                requested=amount,
                excess=consumed - amount,
                detail=(
                    f"调整金额低于已消耗金额：已消耗 {consumed}，新金额 {amount}，"
                    f"超出 {consumed - amount}"
                ),
            )

        current_now = now if now is not None else self._clock()
        if amount > current_amount:
            delta = amount - current_amount
            base_asset, _quote_asset = _split_symbol(symbol)
            if reference_price is None:
                return _missing_reference_rejection(delta)
            if await session.get(Balance, (mode_value, base_asset)) is None:
                return _missing_balance_rejection(delta)

            limits = await self.get_limits(session)
            current = await self.usage(
                session,
                mode=mode,
                symbol=symbol,
                reference_price=reference_price,
                now=current_now,
            )

            if amount > limits.per_order_cap:
                excess = amount - limits.per_order_cap
                return RiskRejection(
                    code="risk_per_order_cap",
                    limit="per_order_cap",
                    current=limits.per_order_cap,
                    requested=amount,
                    excess=excess,
                    detail=(
                        f"超过单笔上限 per_order_cap（上限 {limits.per_order_cap}）："
                        f"当前 {limits.per_order_cap}，调整后金额 {amount}，超出 {excess}"
                    ),
                )

            exposure_excess = current.exposure_used + delta - limits.exposure_cap
            if exposure_excess > _ZERO:
                return RiskRejection(
                    code="risk_exposure_cap",
                    limit="exposure_cap",
                    current=current.exposure_used,
                    requested=delta,
                    excess=exposure_excess,
                    detail=(
                        f"超过持仓敞口上限 exposure_cap（上限 {limits.exposure_cap}）："
                        f"当前占用 {current.exposure_used}，本次增加金额 {delta}，"
                        f"超出 {exposure_excess}"
                    ),
                )

            cumulative_excess = current.window_used + delta - limits.buy_cumulative_cap
            if cumulative_excess > _ZERO:
                return RiskRejection(
                    code="risk_buy_cumulative_cap",
                    limit="buy_cumulative_cap",
                    current=current.window_used,
                    requested=delta,
                    excess=cumulative_excess,
                    detail=(
                        f"超过买入累计上限 buy_cumulative_cap（上限 {limits.buy_cumulative_cap}）："
                        f"当前已用 {current.window_used}，本次增加金额 {delta}，"
                        f"超出 {cumulative_excess}"
                    ),
                )

        reservation.amount = amount
        if amount == consumed:
            reservation.state = "consumed"
        return None

    async def apply_fill(
        self,
        session: AsyncSession,
        *,
        order_id: str,
        mode: Mode | str,
        symbol: str,
        fill: FillState,
    ) -> None:
        await self._lock_risk_state(session)
        mode_value = _mode_value(mode)
        base_asset, quote_asset = _split_symbol(symbol)
        quantity = to_decimal(fill.quantity)
        quote_amount = to_decimal(fill.quote_amount)
        fee = to_decimal(fill.fee)
        is_buy = fill.side == Side.BUY

        if is_buy:
            reservation = (
                await session.execute(
                    select(Reservation).where(Reservation.order_id == order_id).with_for_update()
                )
            ).scalar_one_or_none()
            if reservation is not None and reservation.state == "active":
                active = to_decimal(reservation.amount) - to_decimal(reservation.consumed_amount)
                active = max(active, _ZERO)
                consumed_inc = min(active, quote_amount)
                new_consumed = to_decimal(reservation.consumed_amount) + consumed_inc
                reservation.consumed_amount = new_consumed
                if new_consumed >= to_decimal(reservation.amount):
                    reservation.state = "consumed"
                else:
                    # A fully filled order settles its tiny rounding remainder so
                    # exposure reflects only actual fills.  Callers update the
                    # order before calling apply_fill (OrderManager does this in
                    # the same transaction).
                    order = await session.get(Order, order_id)
                    if order is not None and (
                        order.status == "filled"
                        or to_decimal(order.filled_qty) >= to_decimal(order.quantity)
                    ):
                        reservation.state = "consumed"

        position = await session.get(PositionStateRow, (mode_value, symbol))
        state = PositionState(
            robot_qty=to_decimal(position.robot_qty) if position is not None else _ZERO,
            robot_cost=to_decimal(position.robot_cost) if position is not None else _ZERO,
        )
        if is_buy:
            qty_net = quantity - (fee if fill.fee_currency == base_asset else _ZERO)
            quote_cost = quote_amount + (fee if fill.fee_currency == quote_asset else _ZERO)
            new_state = apply_buy(state, qty_net=qty_net, quote_cost=quote_cost)
        else:
            new_state = apply_sell(state, qty=quantity)

        if position is None:
            session.add(
                PositionStateRow(
                    mode=mode_value,
                    symbol=symbol,
                    robot_qty=new_state.robot_qty,
                    robot_cost=new_state.robot_cost,
                )
            )
        else:
            position.robot_qty = new_state.robot_qty
            position.robot_cost = new_state.robot_cost

    async def release(
        self,
        session: AsyncSession,
        *,
        order_id: str,
        now: datetime | None = None,
    ) -> Decimal:
        await self._lock_risk_state(session)
        reservation = (
            await session.execute(
                select(Reservation)
                .where(Reservation.order_id == order_id, Reservation.state == "active")
                .with_for_update()
            )
        ).scalar_one_or_none()
        if reservation is None:
            return _ZERO

        current_now = now if now is not None else self._clock()
        remaining = to_decimal(reservation.amount) - to_decimal(reservation.consumed_amount)
        remaining = max(remaining, _ZERO)
        reservation.state = "released"
        reservation.released_at = current_now
        return remaining

    # ------------------------------------------------------------------
    # limit updates with audit
    # ------------------------------------------------------------------

    async def update_limits(
        self,
        new_limits: RiskLimits,
        *,
        reference_price: Decimal | None = None,
        actor: str = "web",
    ) -> RiskUpdateResult:
        async with session_scope(self._session_factory) as session:
            await self._lock_risk_state(session)
            old_limits = await self.get_limits(session)

            rejection = _validate_new_limits(old_limits, new_limits)
            if rejection is not None:
                return RiskUpdateResult(ok=False, rejection=rejection, limits=old_limits)

            mode_value, symbol = await self._active_context(session)
            current = await self.usage(
                session,
                mode=mode_value,
                symbol=symbol,
                reference_price=reference_price,
            )

            if new_limits.exposure_cap < current.exposure_used:
                excess = current.exposure_used - new_limits.exposure_cap
                return RiskUpdateResult(
                    ok=False,
                    rejection=RiskRejection(
                        code="risk_exposure_cap",
                        limit="exposure_cap",
                        current=current.exposure_used,
                        requested=new_limits.exposure_cap,
                        excess=excess,
                        detail=(
                            f"新持仓敞口上限低于当前占用：当前占用 {current.exposure_used}，"
                            f"新上限 {new_limits.exposure_cap}，超出 {excess}"
                        ),
                    ),
                    limits=old_limits,
                )

            if new_limits.buy_cumulative_cap < current.window_used:
                excess = current.window_used - new_limits.buy_cumulative_cap
                return RiskUpdateResult(
                    ok=False,
                    rejection=RiskRejection(
                        code="risk_buy_cumulative_cap",
                        limit="buy_cumulative_cap",
                        current=current.window_used,
                        requested=new_limits.buy_cumulative_cap,
                        excess=excess,
                        detail=(
                            f"新买入累计上限低于当前窗口占用：当前已用 {current.window_used}，"
                            f"新上限 {new_limits.buy_cumulative_cap}，超出 {excess}"
                        ),
                    ),
                    limits=old_limits,
                )

            row = await session.get(RiskLimitsRow, 1)
            assert row is not None
            row.per_order_cap = to_decimal(new_limits.per_order_cap)
            row.exposure_cap = to_decimal(new_limits.exposure_cap)
            row.buy_cumulative_cap = to_decimal(new_limits.buy_cumulative_cap)
            row.window_hours = int(new_limits.window_hours)

            await log_system(
                session,
                level="INFO",
                source="audit",
                message="risk_limits_updated",
                detail={
                    "old": _limits_dict(old_limits),
                    "new": _limits_dict(new_limits),
                    "actor": actor,
                },
            )
            return RiskUpdateResult(ok=True, rejection=None, limits=new_limits)

    async def _active_context(self, session: AsyncSession) -> tuple[str, str]:
        engine = await session.get(EngineStatus, 1)
        mode_value = engine.mode if engine is not None and engine.mode else _DEFAULT_MODE
        config = await session.get(StrategyConfig, 1)
        symbol = config.symbol if config is not None and config.symbol else _DEFAULT_SYMBOL
        return mode_value, symbol
