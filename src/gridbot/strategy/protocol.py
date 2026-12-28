"""Immutable views exchanged between the strategy runtime and a strategy.

The strategy layer is free of I/O: the runtime projects database orders/fills
and market state into these views, and the strategy answers with structured
intents in a pure decision.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import TYPE_CHECKING

from gridbot.domain.types import Intent, OrderStatus, RunStatus, Side

if TYPE_CHECKING:
    from gridbot.strategy.grid import GridParams


@dataclass(frozen=True)
class OrderView:
    """One order of the strategy run, active or terminal."""

    id: str
    client_oid: str = ""
    purpose: str = ""
    side: Side = Side.BUY
    price: Decimal | None = None
    quantity: Decimal = Decimal("0")
    filled_qty: Decimal = Decimal("0")
    avg_fill_price: Decimal = Decimal("0")
    status: OrderStatus = OrderStatus.OPEN
    grid_level_price: Decimal | None = None
    is_plan: bool = False
    created_at: datetime | None = None


@dataclass(frozen=True)
class FillView:
    """One fill of the strategy run."""

    order_id: str
    side: Side
    price: Decimal
    quantity: Decimal
    fee: Decimal = Decimal("0")
    fee_currency: str = ""
    grid_level_price: Decimal | None = None
    filled_at: datetime | None = None


@dataclass(frozen=True)
class StrategyView:
    """Complete pure input for one strategy evaluation."""

    run_id: str
    symbol: str
    status: RunStatus
    params: GridParams
    tick_size: Decimal
    quantity_precision: int
    last_price: Decimal | None
    best_bid: Decimal | None
    best_ask: Decimal | None
    orders: tuple[OrderView, ...] = ()
    fills: tuple[FillView, ...] = ()


@dataclass(frozen=True)
class StrategyDecision:
    """Intents the strategy wants executed for this evaluation."""

    intents: tuple[Intent, ...] = ()
    guard_triggered: bool = False
