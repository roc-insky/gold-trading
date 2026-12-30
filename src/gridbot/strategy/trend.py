"""Pure moving-average crossover trend strategy.

``TrendFollowingStrategy.plan`` reads closed candles supplied by the runtime in
``StrategyView.candles`` and keeps no internal state: the entry/exit signal is
the crossover of the fast and slow simple moving averages, and the current
position is reconstructed from the run's recorded fills.  A golden cross
(fast crosses above slow) buys ``quote_amount`` of the base asset at the best
ask; a death cross (fast crosses below slow) sells the whole run position at
the best bid.  Only one trend order is worked at a time.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from typing import Any
from uuid import uuid4

from gridbot.domain.candles import BITGET_GRANULARITIES, closed_candles, normalize_granularity
from gridbot.domain.money import floor_to_precision, round_price_down, round_price_up, to_decimal
from gridbot.domain.types import (
    Candle,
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
GRANULARITIES = BITGET_GRANULARITIES
MAX_WINDOW = 500
TREND_BUY_PURPOSE = "trend_buy"
TREND_SELL_PURPOSE = "trend_sell"


def utcnow() -> datetime:
    """Return the current UTC time (injectable for tests)."""
    return datetime.now(UTC)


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


def _split_symbol(symbol: str) -> tuple[str, str]:
    parts = symbol.split("/")
    if len(parts) != 2 or not parts[0] or not parts[1]:
        raise ValueError(f"symbol 必须形如 BASE/QUOTE：{symbol}")
    return parts[0], parts[1]


def _sma(values: list[Decimal]) -> Decimal:
    return sum(values, _ZERO) / Decimal(len(values))


@dataclass(frozen=True)
class TrendParams:
    """Validated, JSON-round-trippable trend-following configuration."""

    fast_window: int = 5
    slow_window: int = 20
    granularity: str = "5min"
    quote_amount: Decimal = Decimal("25")

    def __post_init__(self) -> None:
        if isinstance(self.fast_window, bool) or not isinstance(self.fast_window, int):
            raise TypeError("fast_window 必须是整数")
        if isinstance(self.slow_window, bool) or not isinstance(self.slow_window, int):
            raise TypeError("slow_window 必须是整数")
        if self.fast_window < 1:
            raise ValueError("fast_window 必须大于等于 1")
        if self.slow_window <= self.fast_window:
            raise ValueError("slow_window 必须大于 fast_window")
        if self.slow_window > MAX_WINDOW:
            raise ValueError(f"slow_window 不能超过 {MAX_WINDOW}")
        if not isinstance(self.granularity, str):
            raise ValueError("granularity 必须是字符串")  # noqa: TRY004 - API contract is ValueError
        canonical_granularity = normalize_granularity(self.granularity)
        if canonical_granularity not in GRANULARITIES:
            raise ValueError(f"不支持的 K 线周期：{self.granularity}")
        object.__setattr__(self, "granularity", canonical_granularity)
        if not self.quote_amount.is_finite() or self.quote_amount <= _ZERO:
            raise ValueError("quote_amount 必须大于 0")

    @classmethod
    def default(cls) -> TrendParams:
        return cls()

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> TrendParams:
        if not isinstance(data, Mapping):
            raise ValueError("趋势策略参数必须是映射")  # noqa: TRY004 - API contract is ValueError
        try:
            fast_window = _parse_int(data.get("fast_window", 5), "fast_window")
            slow_window = _parse_int(data.get("slow_window", 20), "slow_window")
            quote_amount = to_decimal(data.get("quote_amount", "25"))
        except (TypeError, InvalidOperation) as exc:
            raise ValueError(f"趋势策略参数无效：{exc}") from exc
        granularity = data.get("granularity", "5min")
        if not isinstance(granularity, str):
            raise ValueError("granularity 必须是字符串")  # noqa: TRY004 - API contract is ValueError
        return cls(
            fast_window=fast_window,
            slow_window=slow_window,
            granularity=granularity.strip(),
            quote_amount=quote_amount,
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "fast_window": self.fast_window,
            "slow_window": self.slow_window,
            "granularity": self.granularity,
            "quote_amount": str(self.quote_amount),
        }

    @property
    def candle_limit(self) -> int:
        """Candles needed to compare the latest and the previous crossover."""
        return self.slow_window + 2


class TrendFollowingStrategy:
    """Stateless moving-average crossover planner over closed candles."""

    strategy_type = "trend_following"
    uses_candles = True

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

    def plan(self, view: StrategyView) -> StrategyDecision:
        """Derive the intents for one pure evaluation of ``view``."""
        if view.status != RunStatus.RUNNING:
            return StrategyDecision()
        params = view.params
        now = self._clock()
        closes = _valid_closes(view.candles, params.granularity, now)
        if len(closes) < params.slow_window + 1:
            return StrategyDecision()
        fast_now = _sma(closes[-params.fast_window :])
        slow_now = _sma(closes[-params.slow_window :])
        fast_prev = _sma(closes[-params.fast_window - 1 : -1])
        slow_prev = _sma(closes[-params.slow_window - 1 : -1])
        golden_cross = fast_prev <= slow_prev and fast_now > slow_now
        death_cross = fast_prev >= slow_prev and fast_now < slow_now
        if not golden_cross and not death_cross:
            return StrategyDecision()
        if any(
            item.status in _ACTIVE_STATUSES
            and item.purpose in (TREND_BUY_PURPOSE, TREND_SELL_PURPOSE)
            for item in view.orders
        ):
            return StrategyDecision()

        base_asset, _quote_asset = _split_symbol(view.symbol)
        net_qty = _net_base_position(view, base_asset)
        sell_qty = (
            floor_to_precision(net_qty, view.quantity_precision) if net_qty > _ZERO else _ZERO
        )
        if death_cross and sell_qty > _ZERO:
            reference = view.best_bid if _positive(view.best_bid) else view.last_price
            if not _positive(reference):
                return StrategyDecision()
            price = round_price_down(reference, view.tick_size)
            if price <= _ZERO:
                return StrategyDecision()
            return StrategyDecision(
                intents=(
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
                        purpose=TREND_SELL_PURPOSE,
                    ),
                )
            )
        if golden_cross and sell_qty <= _ZERO:
            reference = view.best_ask if _positive(view.best_ask) else view.last_price
            if not _positive(reference):
                return StrategyDecision()
            price = round_price_up(reference, view.tick_size)
            if price <= _ZERO:
                return StrategyDecision()
            return StrategyDecision(
                intents=(
                    Intent(
                        id=str(uuid4()),
                        strategy_run_id=view.run_id,
                        created_at=now,
                        kind=IntentKind.PLACE_ORDER,
                        symbol=view.symbol,
                        side=Side.BUY,
                        order_type=OrderType.LIMIT,
                        quote_amount=params.quote_amount,
                        price=price,
                        time_in_force=TimeInForce.GTC,
                        purpose=TREND_BUY_PURPOSE,
                    ),
                )
            )
        return StrategyDecision()


def _positive(value: Decimal | None) -> bool:
    return value is not None and value.is_finite() and value > _ZERO


def _valid_closes(candles: tuple[Candle, ...], granularity: str, now: datetime) -> list[Decimal]:
    ordered = sorted(closed_candles(candles, granularity, now), key=lambda item: item.ts)
    closes: list[Decimal] = []
    for candle in ordered:
        close = to_decimal(candle.close)
        if close.is_finite() and close > _ZERO:
            closes.append(close)
    return closes


def _net_base_position(view: StrategyView, base_asset: str) -> Decimal:
    net_qty = _ZERO
    for fill in view.fills:
        if fill.side == Side.BUY:
            net_qty += fill.quantity
            if fill.fee_currency == base_asset:
                net_qty -= fill.fee
        else:
            net_qty -= fill.quantity
    return net_qty
