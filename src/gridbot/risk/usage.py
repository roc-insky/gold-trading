"""Per-symbol risk usage computation shared by the risk manager and web queries.

Keeping this in one place guarantees the numbers shown on the web pages match
the numbers actually enforced when placing an order.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from gridbot.db.models import (
    Balance,
    Fill,
    Order,
    Reservation,
)
from gridbot.db.models import PositionState as PositionStateRow
from gridbot.domain.money import to_decimal
from gridbot.domain.types import Mode

_ZERO = Decimal("0")


@dataclass(frozen=True)
class RiskUsage:
    exposure_used: Decimal
    robot_cost: Decimal
    external_value: Decimal
    active_buy_reserved: Decimal
    window_used: Decimal
    window_filled: Decimal
    window_reserved: Decimal


def split_symbol(symbol: str) -> tuple[str, str]:
    if "/" not in symbol:
        raise ValueError(f"invalid symbol: {symbol!r}")
    base, quote = symbol.split("/", 1)
    return base, quote


def mode_value(mode: Mode | str) -> str:
    return mode.value if isinstance(mode, Mode) else str(mode)


async def compute_usage(
    session: AsyncSession,
    *,
    mode: Mode | str,
    symbol: str,
    reference_price: Decimal | None,
    now: datetime,
    window_hours: int,
) -> RiskUsage:
    """Compute usage for one pair.

    Only reservations and fills of this pair count; external holdings subtract
    every robot position sharing the same base asset so that e.g. ``BTC/USDT``
    and ``BTC/USDC`` never double-count the same BTC.
    """
    mode_str = mode_value(mode)
    base_asset, _quote_asset = split_symbol(symbol)

    position = await session.get(PositionStateRow, (mode_str, symbol))
    robot_cost = to_decimal(position.robot_cost) if position is not None else _ZERO

    balance = await session.get(Balance, (mode_str, base_asset))
    balance_total = (
        to_decimal(balance.available) + to_decimal(balance.frozen) if balance is not None else _ZERO
    )

    robot_total_stmt = select(func.coalesce(func.sum(PositionStateRow.robot_qty), 0)).where(
        PositionStateRow.mode == mode_str,
        func.split_part(PositionStateRow.symbol, "/", 1) == base_asset,
    )
    robot_total = to_decimal((await session.execute(robot_total_stmt)).scalar_one() or 0)

    external_qty = max(balance_total - robot_total, _ZERO)
    external_value = (
        external_qty * to_decimal(reference_price) if reference_price is not None else _ZERO
    )

    reserved_stmt = (
        select(func.coalesce(func.sum(Reservation.amount - Reservation.consumed_amount), 0))
        .join(Order, Order.id == Reservation.order_id)
        .where(
            Reservation.state == "active",
            Reservation.mode == mode_str,
            Order.side == "buy",
            Order.symbol == symbol,
        )
    )
    active_buy_reserved = to_decimal((await session.execute(reserved_stmt)).scalar_one() or 0)

    cutoff = now - timedelta(hours=window_hours)
    filled_stmt = (
        select(func.coalesce(func.sum(Fill.quote_amount), 0))
        .join(Order, Order.id == Fill.order_id)
        .where(
            Fill.mode == mode_str,
            Fill.side == "buy",
            Fill.filled_at > cutoff,
            Order.symbol == symbol,
        )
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
