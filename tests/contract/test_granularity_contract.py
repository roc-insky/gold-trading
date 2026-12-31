"""Bitget spot granularity contract for the trend strategy configuration.

The trend strategy uses closed daily candles only; the other Bitget
granularities remain supported by the domain helpers for other callers.
"""

from __future__ import annotations

from gridbot.domain.candles import BITGET_GRANULARITIES, normalize_granularity
from gridbot.strategy.trend import TrendParams

# Documented values accepted by GET /api/v2/spot/market/candles. The API
# rejects ``1month`` with code 400171 and expects ``1M`` instead.
BITGET_SUPPORTED_GRANULARITIES = {
    "1min",
    "5min",
    "15min",
    "30min",
    "1h",
    "4h",
    "6h",
    "12h",
    "1day",
    "3day",
    "1week",
    "1M",
}


def test_bitget_granularities_are_supported_by_the_domain_helper() -> None:
    assert set(BITGET_GRANULARITIES) == BITGET_SUPPORTED_GRANULARITIES


def test_trend_strategy_accepts_only_daily_granularity() -> None:
    for value in BITGET_GRANULARITIES:
        if value != "1day":
            try:
                TrendParams.from_dict({"granularity": value})
            except ValueError:
                continue
            raise AssertionError(f"granularity should be rejected for trend: {value!r}")
    params = TrendParams.from_dict({"granularity": "1day"})
    assert params.granularity == "1day"
    assert params.to_dict()["granularity"] == "1day"


def test_legacy_granularity_aliases_are_still_normalized_but_rejected_for_trend() -> None:
    assert normalize_granularity("1month") == "1M"
    for value in ("1month", "1M"):
        try:
            TrendParams.from_dict({"granularity": value})
        except ValueError:
            continue
        raise AssertionError(f"granularity should be rejected for trend: {value!r}")

    for value in ("1day", " 1day "):
        params = TrendParams.from_dict({"granularity": value})
        assert params.granularity == "1day"


def test_invalid_granularity_is_rejected() -> None:
    for value in ("2min", "1m", "monthly", ""):
        try:
            TrendParams.from_dict({"granularity": value})
        except ValueError:
            continue
        raise AssertionError(f"granularity should be rejected: {value!r}")
