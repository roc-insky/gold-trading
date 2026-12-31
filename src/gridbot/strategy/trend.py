"""Pure daily Donchian channel trend strategy.

``TrendFollowingStrategy.plan`` reads closed daily candles supplied by the
runtime in ``StrategyView.candles`` and keeps no internal state: a long entry
is taken when the latest closed candle's close is strictly above the prior
``entry_window``-day high, and the whole run position is exited when the close
is strictly below the prior ``exit_window``-day low.  The current position is
reconstructed from the run's recorded fills.  A trend order left active past
the close of the last closed candle is canceled (``TREND_ROLLOVER_PURPOSE``)
before any new signal is evaluated on the same evaluation.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from typing import Any
from uuid import uuid4

from gridbot.domain.candles import candle_close_time, closed_candles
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
MAX_WINDOW = 500
MIN_WINDOW = 2
TREND_GRANULARITY = "1day"
TREND_BUY_PURPOSE = "trend_buy"
TREND_SELL_PURPOSE = "trend_sell"
TREND_ROLLOVER_PURPOSE = "trend_rollover"
_QUOTE_AMOUNT_DECIMALS = 8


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


@dataclass(frozen=True)
class TrendParams:
    """Validated, JSON-round-trippable trend-following configuration."""

    entry_window: int = 20
    exit_window: int = 10
    granularity: str = TREND_GRANULARITY
    quote_amount: Decimal = Decimal("25")

    def __post_init__(self) -> None:
        for name, value in (
            ("entry_window", self.entry_window),
            ("exit_window", self.exit_window),
        ):
            if isinstance(value, bool) or not isinstance(value, int):
                raise TypeError(f"{name} 必须是整数")
            if value < MIN_WINDOW or value > MAX_WINDOW:
                raise ValueError(f"{name} 必须在 {MIN_WINDOW} 到 {MAX_WINDOW} 之间")
        if not isinstance(self.granularity, str):
            raise ValueError("granularity 必须是字符串")  # noqa: TRY004 - API contract is ValueError
        granularity = self.granularity.strip()
        if granularity != TREND_GRANULARITY:
            raise ValueError(f"趋势策略只支持日线（{TREND_GRANULARITY}），收到：{self.granularity}")
        object.__setattr__(self, "granularity", granularity)
        try:
            quote_amount = to_decimal(self.quote_amount)
        except (TypeError, InvalidOperation) as exc:
            raise ValueError("quote_amount 必须是数字") from exc
        if not quote_amount.is_finite() or quote_amount <= _ZERO:
            raise ValueError("quote_amount 必须大于 0")
        if quote_amount.as_tuple().exponent < -_QUOTE_AMOUNT_DECIMALS:
            raise ValueError(f"quote_amount 最多保留 {_QUOTE_AMOUNT_DECIMALS} 位小数")
        object.__setattr__(self, "quote_amount", quote_amount)

    @classmethod
    def default(cls) -> TrendParams:
        return cls()

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> TrendParams:
        if not isinstance(data, Mapping):
            raise ValueError("趋势策略参数必须是映射")  # noqa: TRY004 - API contract is ValueError
        legacy = [name for name in ("fast_window", "slow_window") if name in data]
        if legacy:
            raise ValueError(
                "fast_window/slow_window 已废弃，请改用 entry_window（入场窗口）"
                "与 exit_window（出场窗口）"
            )
        try:
            entry_window = _parse_int(data.get("entry_window", 20), "entry_window")
            exit_window = _parse_int(data.get("exit_window", 10), "exit_window")
            quote_amount = to_decimal(data.get("quote_amount", "25"))
        except (TypeError, InvalidOperation) as exc:
            raise ValueError(f"趋势策略参数无效：{exc}") from exc
        granularity = data.get("granularity", TREND_GRANULARITY)
        if not isinstance(granularity, str):
            raise ValueError("granularity 必须是字符串")  # noqa: TRY004 - API contract is ValueError
        return cls(
            entry_window=entry_window,
            exit_window=exit_window,
            granularity=granularity.strip(),
            quote_amount=quote_amount,
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "entry_window": self.entry_window,
            "exit_window": self.exit_window,
            "granularity": self.granularity,
            "quote_amount": str(self.quote_amount),
        }

    @property
    def candle_limit(self) -> int:
        """Candles fetched: the longer window plus the latest closed candle."""
        return max(self.entry_window, self.exit_window) + 2


class TrendFollowingStrategy:
    """Stateless daily Donchian breakout/breakdown planner over closed candles."""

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
        ordered = _closed_candles(view.candles, params.granularity, now)
        required = max(params.entry_window, params.exit_window) + 1
        if len(ordered) < required:
            return StrategyDecision()
        latest = ordered[-1]
        last_close_time = candle_close_time(latest.ts, params.granularity)
        if last_close_time is None:
            return StrategyDecision()

        active = [
            item
            for item in view.orders
            if item.purpose in (TREND_BUY_PURPOSE, TREND_SELL_PURPOSE)
            and item.status in _ACTIVE_STATUSES
        ]
        if active:
            if any(item.created_at is None or item.created_at < last_close_time for item in active):
                return StrategyDecision(
                    intents=(
                        Intent(
                            id=str(uuid4()),
                            strategy_run_id=view.run_id,
                            created_at=now,
                            kind=IntentKind.CANCEL_ORDERS,
                            symbol=view.symbol,
                            purpose=TREND_ROLLOVER_PURPOSE,
                        ),
                    )
                )
            return StrategyDecision()

        upper_candles = ordered[-params.entry_window - 1 : -1]
        lower_candles = ordered[-params.exit_window - 1 : -1]
        highs = [to_decimal(candle.high) for candle in upper_candles]
        lows = [to_decimal(candle.low) for candle in lower_candles]
        close = to_decimal(latest.close)
        if not _positive(close) or not all(_positive(value) for value in (*highs, *lows)):
            return StrategyDecision()
        upper_high = max(highs)
        lower_low = min(lows)

        base_asset, _quote_asset = _split_symbol(view.symbol)
        net_qty = _net_base_position(view, base_asset)
        if net_qty <= _ZERO and close > upper_high:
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
        if net_qty > _ZERO and close < lower_low:
            sell_qty = floor_to_precision(net_qty, view.quantity_precision)
            if sell_qty <= _ZERO:
                return StrategyDecision()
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
        return StrategyDecision()


def _positive(value: Decimal | None) -> bool:
    return value is not None and value.is_finite() and value > _ZERO


def _closed_candles(candles: tuple[Candle, ...], granularity: str, now: datetime) -> list[Candle]:
    return sorted(
        closed_candles(candles, granularity, now),
        key=lambda item: item.ts,
    )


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
