"""Strategy type registry.

The registry is the single place that knows which strategy types can be added
and started.  Every available type provides parameter parsing, serialization,
default parameters and a strategy builder; the engine and Web pages stay
strategy-agnostic and read these capabilities from the spec.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from gridbot.domain.types import SymbolRules
from gridbot.strategy.grid import GridParams, GridStrategy
from gridbot.strategy.trend import TrendFollowingStrategy, TrendParams


class StrategyTypeUnavailableError(ValueError):
    """Unknown or not-yet-available strategy type."""


@dataclass(frozen=True)
class StrategyTypeSpec:
    name: str
    display_name: str
    available: bool
    parse_params: Callable[[dict[str, Any]], Any] | None
    params_to_dict: Callable[[Any], dict[str, Any]] | None
    build: Callable[[str, SymbolRules, Callable[[], Any]], Any] | None
    default_params: Callable[[], Any] | None = None


REGISTRY: dict[str, StrategyTypeSpec] = {
    "grid": StrategyTypeSpec(
        name="grid",
        display_name="现货网格",
        available=True,
        parse_params=GridParams.from_dict,
        params_to_dict=lambda params: params.to_dict(),
        build=lambda symbol, rules, clock: GridStrategy(
            symbol, rules.price_tick, rules.quantity_precision, clock=clock
        ),
        default_params=GridParams.default,
    ),
    "trend_following": StrategyTypeSpec(
        name="trend_following",
        display_name="趋势跟踪",
        available=True,
        parse_params=TrendParams.from_dict,
        params_to_dict=lambda params: params.to_dict(),
        build=lambda symbol, rules, clock: TrendFollowingStrategy(
            symbol, rules.price_tick, rules.quantity_precision, clock=clock
        ),
        default_params=TrendParams.default,
    ),
}


def available_strategy_types() -> tuple[StrategyTypeSpec, ...]:
    return tuple(spec for spec in REGISTRY.values() if spec.available)


def get_spec(name: str) -> StrategyTypeSpec:
    spec = REGISTRY.get(name)
    if spec is None or not spec.available or spec.parse_params is None:
        raise StrategyTypeUnavailableError(f"策略类型不可用：{name}")
    return spec
