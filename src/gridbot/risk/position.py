"""Robot position average-cost accounting.

All quantities and costs are ``Decimal``; the average cost is derived from the
robot's own fills, so sells do not create profit/loss, they only release cost
basis at the running average.
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import ROUND_HALF_UP, Decimal

from gridbot.domain.money import to_decimal

_MONEY_QUANTUM = Decimal("0.0000000001")
_ZERO = Decimal("0")


@dataclass(frozen=True)
class PositionState:
    """Robot position snapshot: base quantity held and its total cost basis."""

    robot_qty: Decimal
    robot_cost: Decimal


def apply_buy(state: PositionState, *, qty_net: Decimal, quote_cost: Decimal) -> PositionState:
    """Add a buy fill (net base quantity and total quote cost including fees)."""
    qty_net = to_decimal(qty_net)
    quote_cost = to_decimal(quote_cost)
    return PositionState(
        robot_qty=state.robot_qty + qty_net,
        robot_cost=state.robot_cost + quote_cost,
    )


def apply_sell(state: PositionState, *, qty: Decimal) -> PositionState:
    """Reduce the position by ``qty`` at the running average cost.

    Selling more than the robot holds truncates to zero rather than going
    negative. Cost released is ``(robot_cost / robot_qty) * qty`` rounded to
    the NUMERIC(28,10) scale used by the database.
    """
    qty = to_decimal(qty)
    if state.robot_qty <= _ZERO or qty <= _ZERO:
        return state
    if qty >= state.robot_qty:
        return PositionState(robot_qty=_ZERO, robot_cost=_ZERO)

    average_cost = state.robot_cost / state.robot_qty
    cost_reduction = (average_cost * qty).quantize(_MONEY_QUANTUM, rounding=ROUND_HALF_UP)
    new_cost = state.robot_cost - cost_reduction
    new_cost = max(new_cost, _ZERO)
    return PositionState(
        robot_qty=state.robot_qty - qty,
        robot_cost=new_cost.quantize(_MONEY_QUANTUM, rounding=ROUND_HALF_UP),
    )
