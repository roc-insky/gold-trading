"""Pure USDGO/USDT static two-sided anchor grid strategy state machine.

``GridStrategy.plan`` derives every action from a single ``StrategyView``; it
keeps no internal state, touches no database or network and uses only the
injected clock for intent timestamps. Each configured level is driven by the
fills recorded at that level:

* flat level (no position, or a completed sell when ``rearm``) -> buy below the
  best ask;
* bought level with net position and no active order -> sell at the level's
  average buy cost plus ``profit_ticks`` ticks;
* active order at the level, or a partially filled buy still working -> wait;
* last price outside the guard band -> request cancelling every run order.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from typing import Any
from uuid import uuid4

from gridbot.domain.money import floor_to_precision, round_price_up, to_decimal
from gridbot.domain.types import (
    Intent,
    IntentKind,
    OrderStatus,
    OrderType,
    RunStatus,
    Side,
    TimeInForce,
)
from gridbot.strategy.protocol import StrategyDecision, StrategyView

_ZERO = Decimal("0")
_ACTIVE_STATUSES = (
    OrderStatus.SUBMITTING,
    OrderStatus.OPEN,
    OrderStatus.PARTIALLY_FILLED,
    OrderStatus.UNKNOWN,
)


def utcnow() -> datetime:
    """Return the current UTC time (injectable for tests)."""
    return datetime.now(UTC)


@dataclass(frozen=True)
class GridLevel:
    """One buy level: limit price and quote amount to spend."""

    price: Decimal
    quote_amount: Decimal


@dataclass(frozen=True)
class GridParams:
    """Validated, JSON-round-trippable grid configuration."""

    buy_levels: tuple[GridLevel, ...]
    profit_ticks: int = 2
    guard_low: Decimal = Decimal("0.9990")
    guard_high: Decimal = Decimal("1.0020")
    rearm: bool = True

    def __post_init__(self) -> None:
        if not self.buy_levels:
            raise ValueError("buy_levels 不能为空")
        seen: set[Decimal] = set()
        for level in self.buy_levels:
            if not level.price.is_finite() or level.price <= _ZERO:
                raise ValueError(f"档位价格必须大于 0：{level.price}")
            if not level.quote_amount.is_finite() or level.quote_amount <= _ZERO:
                raise ValueError(f"档位金额必须大于 0：{level.quote_amount}")
            if level.price in seen:
                raise ValueError(f"档位价格必须互不相同：{level.price}")
            seen.add(level.price)
        if not self.guard_low.is_finite() or not self.guard_high.is_finite():
            raise ValueError("保护边界必须是有限数值")
        if self.guard_low >= self.guard_high:
            raise ValueError("保护下界必须小于保护上界")
        if (
            isinstance(self.profit_ticks, bool)
            or not isinstance(self.profit_ticks, int)
            or self.profit_ticks < 0
        ):
            raise ValueError("profit_ticks 必须大于等于 0 的整数")

    @classmethod
    def default(cls) -> GridParams:
        """Return the default four USDGO/USDT levels."""
        return cls(
            buy_levels=(
                GridLevel(price=Decimal("1.0007"), quote_amount=Decimal("25")),
                GridLevel(price=Decimal("1.0006"), quote_amount=Decimal("25")),
                GridLevel(price=Decimal("1.0005"), quote_amount=Decimal("25")),
                GridLevel(price=Decimal("1.0004"), quote_amount=Decimal("25")),
            ),
        )

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> GridParams:
        """Parse and validate a parameter mapping (strings or Decimals)."""
        if not isinstance(data, Mapping):
            raise ValueError("网格参数必须是映射")  # noqa: TRY004 - API contract is ValueError
        raw_levels = data.get("buy_levels")
        if not isinstance(raw_levels, (list, tuple)) or not raw_levels:
            raise ValueError("buy_levels 必须是非空列表")
        levels: list[GridLevel] = []
        for index, raw in enumerate(raw_levels):
            if not isinstance(raw, Mapping):
                raise ValueError(  # noqa: TRY004 - API contract is ValueError
                    f"buy_levels[{index}] 必须是映射"
                )
            try:
                price = to_decimal(raw["price"])
                quote_amount = to_decimal(raw["quote_amount"])
            except (KeyError, TypeError, InvalidOperation) as exc:
                raise ValueError(f"buy_levels[{index}] 缺少有效的价格或金额") from exc
            levels.append(GridLevel(price=price, quote_amount=quote_amount))
        try:
            profit_ticks = _parse_int(data.get("profit_ticks", 2), "profit_ticks")
            guard_low = to_decimal(data.get("guard_low", "0.9990"))
            guard_high = to_decimal(data.get("guard_high", "1.0020"))
        except (TypeError, InvalidOperation) as exc:
            raise ValueError(f"网格参数无效：{exc}") from exc
        rearm = data.get("rearm", True)
        if not isinstance(rearm, bool):
            raise ValueError("rearm 必须是布尔值")  # noqa: TRY004 - API contract is ValueError
        return cls(
            buy_levels=tuple(levels),
            profit_ticks=profit_ticks,
            guard_low=guard_low,
            guard_high=guard_high,
            rearm=rearm,
        )

    def to_dict(self) -> dict[str, Any]:
        """Serialize to a JSON-safe dict with stringified Decimals."""
        return {
            "buy_levels": [
                {"price": str(level.price), "quote_amount": str(level.quote_amount)}
                for level in self.buy_levels
            ],
            "profit_ticks": self.profit_ticks,
            "guard_low": str(self.guard_low),
            "guard_high": str(self.guard_high),
            "rearm": self.rearm,
        }


def _parse_int(value: Any, name: str) -> int:
    if isinstance(value, (bool, float)):
        raise ValueError(f"{name} 必须是整数")  # noqa: TRY004 - API contract is ValueError
    try:
        number = to_decimal(value)
    except (TypeError, InvalidOperation) as exc:
        raise ValueError(f"{name} 必须是整数") from exc
    if not number.is_finite() or number != number.to_integral_value():
        raise ValueError(f"{name} 必须是整数")
    return int(number)


def _format_price(price: Decimal, tick: Decimal) -> str:
    return format(price.quantize(tick), "f")


def _split_symbol(symbol: str) -> tuple[str, str]:
    parts = symbol.split("/")
    if len(parts) != 2 or not parts[0] or not parts[1]:
        raise ValueError(f"symbol 必须形如 BASE/QUOTE：{symbol}")
    return parts[0], parts[1]


class GridStrategy:
    """Stateless grid planner; all state comes from the passed ``StrategyView``."""

    strategy_type = "usdgo_anchor_grid"

    def __init__(
        self,
        symbol: str,
        tick_size: Decimal,
        quantity_precision: int,
        *,
        clock: Callable[[], datetime] = utcnow,
    ) -> None:
        tick_size = to_decimal(tick_size)
        if not tick_size.is_finite() or tick_size <= _ZERO:
            raise ValueError("tick_size 必须大于 0")
        if quantity_precision < 0:
            raise ValueError("quantity_precision 不能为负")
        self.symbol = symbol
        self.tick_size = tick_size
        self.quantity_precision = quantity_precision
        self._clock = clock

    @classmethod
    def default_params(cls) -> GridParams:
        return GridParams.default()

    def price_key(self, price: Decimal) -> str:
        """Format a price on the configured tick for purpose strings."""
        return _format_price(to_decimal(price), self.tick_size)

    def plan(self, view: StrategyView) -> StrategyDecision:
        """Derive the intents for one pure evaluation of ``view``."""
        if view.status != RunStatus.RUNNING:
            return StrategyDecision()
        params = view.params
        if view.last_price is not None and (
            view.last_price < params.guard_low or view.last_price > params.guard_high
        ):
            now = self._clock()
            return StrategyDecision(
                intents=(
                    Intent(
                        id=str(uuid4()),
                        strategy_run_id=view.run_id,
                        created_at=now,
                        kind=IntentKind.CANCEL_ORDERS,
                        symbol=view.symbol,
                        purpose="guard",
                    ),
                ),
                guard_triggered=True,
            )

        now = self._clock()
        base_asset, quote_asset = _split_symbol(view.symbol)
        active_buys = {
            item.purpose
            for item in view.orders
            if item.side == Side.BUY and item.status in _ACTIVE_STATUSES
        }
        active_sells = {
            item.purpose
            for item in view.orders
            if item.side == Side.SELL and item.status in _ACTIVE_STATUSES
        }
        intents: list[Intent] = []
        for level in params.buy_levels:
            key = _format_price(level.price, view.tick_size)
            buy_purpose = f"grid_buy:{key}"
            sell_purpose = f"grid_sell:{key}"
            if buy_purpose in active_buys or sell_purpose in active_sells:
                # An active order (or a partially filled buy still working) owns
                # this level; wait until it reaches a terminal state.
                continue
            level_fills = [item for item in view.fills if item.grid_level_price == level.price]
            buy_fills = [item for item in level_fills if item.side == Side.BUY]
            sell_fills = [item for item in level_fills if item.side == Side.SELL]
            net_buy_qty = sum(
                (
                    item.quantity - (item.fee if item.fee_currency == base_asset else _ZERO)
                    for item in buy_fills
                ),
                _ZERO,
            )
            buy_cost = sum(
                (
                    item.price * item.quantity
                    + (item.fee if item.fee_currency == quote_asset else _ZERO)
                    for item in buy_fills
                ),
                _ZERO,
            )
            net_qty = net_buy_qty - sum((item.quantity for item in sell_fills), _ZERO)
            sell_qty = floor_to_precision(net_qty, view.quantity_precision)
            if sell_qty > _ZERO:
                avg_cost = buy_cost / net_buy_qty if net_buy_qty > _ZERO else _ZERO
                price = round_price_up(
                    avg_cost + Decimal(params.profit_ticks) * view.tick_size,
                    view.tick_size,
                )
                intents.append(
                    Intent(
                        id=str(uuid4()),
                        strategy_run_id=view.run_id,
                        created_at=now,
                        kind=IntentKind.PLACE_ORDER,
                        symbol=view.symbol,
                        side=Side.SELL,
                        order_type=OrderType.LIMIT,
                        quantity=sell_qty,
                        price=price,
                        time_in_force=TimeInForce.GTC,
                        purpose=sell_purpose,
                    )
                )
                continue
            # Flat, or only dust below the quantity precision remains: the level
            # can buy again unless a completed sell retired it with rearm=False.
            if not params.rearm and sell_fills:
                continue
            if view.best_ask is None or level.price >= view.best_ask:
                continue
            intents.append(
                Intent(
                    id=str(uuid4()),
                    strategy_run_id=view.run_id,
                    created_at=now,
                    kind=IntentKind.PLACE_ORDER,
                    symbol=view.symbol,
                    side=Side.BUY,
                    order_type=OrderType.LIMIT,
                    quote_amount=level.quote_amount,
                    price=level.price,
                    time_in_force=TimeInForce.GTC,
                    purpose=buy_purpose,
                )
            )
        return StrategyDecision(intents=tuple(intents))
