"""Bitget spot granularity contract for the trend strategy configuration."""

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


def test_every_offered_granularity_is_bitget_supported_and_round_trips() -> None:
    assert set(BITGET_GRANULARITIES) == BITGET_SUPPORTED_GRANULARITIES
    for value in BITGET_GRANULARITIES:
        params = TrendParams.from_dict({"granularity": value})
        assert params.granularity == value
        assert params.to_dict()["granularity"] == value


def test_legacy_1month_maps_to_bitget_1M() -> None:
    assert normalize_granularity("1month") == "1M"
    params = TrendParams.from_dict({"granularity": "1month"})
    assert params.granularity == "1M"


def test_invalid_granularity_is_rejected() -> None:
    for value in ("2min", "1m", "monthly", ""):
        try:
            TrendParams.from_dict({"granularity": value})
        except ValueError:
            continue
        raise AssertionError(f"granularity should be rejected: {value!r}")
