"""Unit tests for the strategy type registry."""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal

import pytest

from gridbot.db.defaults import DEFAULT_GRID_PARAMS
from gridbot.domain.types import SymbolRules
from gridbot.strategy.grid import GridStrategy
from gridbot.strategy.registry import (
    StrategyTypeUnavailableError,
    available_strategy_types,
    get_spec,
)
from gridbot.strategy.trend import TrendFollowingStrategy, TrendParams

D = Decimal


def _rules(symbol: str = "BTC/USDT", base: str = "BTC") -> SymbolRules:
    return SymbolRules(
        symbol=symbol,
        base_asset=base,
        quote_asset="USDT",
        price_tick=D("0.01"),
        price_precision=2,
        quantity_precision=6,
        min_trade_usdt=D("5"),
        min_trade_amount=D("0"),
        max_limit_amount=D("1000000"),
        max_market_amount=D("100000"),
    )


def test_builtin_strategy_types_are_available() -> None:
    names = [spec.name for spec in available_strategy_types()]
    assert names == ["grid", "trend_following"]


def test_grid_spec_parses_validates_and_builds_for_any_symbol() -> None:
    spec = get_spec("grid")
    assert spec.available is True
    assert spec.parse_params is not None and spec.build is not None
    params = spec.parse_params(DEFAULT_GRID_PARAMS)
    rules = _rules()
    strategy = spec.build("BTC/USDT", rules, lambda: datetime.now(UTC))
    assert isinstance(strategy, GridStrategy)
    assert strategy.symbol == "BTC/USDT"
    assert spec.params_to_dict is not None
    assert spec.params_to_dict(params) == DEFAULT_GRID_PARAMS


def test_trend_spec_parses_validates_and_builds_for_any_symbol() -> None:
    spec = get_spec("trend_following")
    assert spec.available is True
    assert spec.parse_params is not None and spec.build is not None
    assert spec.default_params is not None
    params = spec.parse_params({"entry_window": 3, "exit_window": 10, "quote_amount": "25"})
    rules = _rules()
    strategy = spec.build("BTC/USDT", rules, lambda: datetime.now(UTC))
    assert isinstance(strategy, TrendFollowingStrategy)
    assert strategy.strategy_type == "trend_following"
    assert strategy.uses_candles is True
    assert spec.params_to_dict is not None
    assert spec.params_to_dict(params) == params.to_dict()
    assert spec.default_params() == TrendParams.default()
    assert params.entry_window == 3 and params.exit_window == 10
    assert params.granularity == "1day"
    with pytest.raises(ValueError, match="fast_window"):
        spec.parse_params({"fast_window": 3, "slow_window": 10, "quote_amount": "25"})
    with pytest.raises(ValueError):
        spec.parse_params({"granularity": "5min"})


@pytest.mark.parametrize("name", ["unknown", "", "dca"])
def test_unavailable_or_unknown_strategy_types_are_rejected(name: str) -> None:
    with pytest.raises(StrategyTypeUnavailableError, match="策略类型不可用"):
        get_spec(name)
