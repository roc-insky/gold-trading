from datetime import UTC, datetime
from decimal import Decimal

from gridbot.domain.candles import (
    candle_boundary_crossed,
    candle_closed_between,
    closed_candles,
    is_candle_closed,
    latest_candle_close_at_or_before,
    normalize_granularity,
)
from gridbot.domain.types import Candle

D = Decimal


def candle(ts: datetime) -> Candle:
    return Candle(
        symbol="ETH/USDT",
        ts=ts,
        open=D("2000"),
        high=D("2000"),
        low=D("2000"),
        close=D("2000"),
        volume=D("1"),
    )


def test_candle_is_closed_only_at_or_after_interval_end() -> None:
    ts = datetime(2026, 12, 30, 3, 30, tzinfo=UTC)
    assert not is_candle_closed(candle(ts), "5min", datetime(2026, 12, 30, 3, 34, 59, tzinfo=UTC))
    assert is_candle_closed(candle(ts), "5min", datetime(2026, 12, 30, 3, 35, tzinfo=UTC))
    assert not is_candle_closed(candle(ts), "1h", datetime(2026, 12, 30, 3, 35, tzinfo=UTC))
    assert not is_candle_closed(candle(ts), "1h", datetime(2026, 12, 30, 4, 29, 59, tzinfo=UTC))
    assert is_candle_closed(candle(ts), "1h", datetime(2026, 12, 30, 4, 30, tzinfo=UTC))


def test_monthly_candle_closes_at_next_month_start() -> None:
    # Bitget's 1M candle opens at 00:00 UTC+8 = 16:00 UTC on the previous day.
    ts = datetime(2026, 11, 30, 16, 0, tzinfo=UTC)
    assert not is_candle_closed(candle(ts), "1M", datetime(2026, 12, 30, 3, 44, tzinfo=UTC))
    assert not is_candle_closed(candle(ts), "1M", datetime(2026, 12, 31, 15, 59, 59, tzinfo=UTC))
    assert is_candle_closed(candle(ts), "1M", datetime(2026, 12, 31, 16, 0, tzinfo=UTC))
    assert normalize_granularity("1month") == "1M"


def test_closed_candles_drops_only_still_forming_columns() -> None:
    now = datetime(2026, 12, 30, 3, 34, 51, tzinfo=UTC)
    candles = [
        candle(datetime(2026, 12, 30, 3, 20, tzinfo=UTC)),
        candle(datetime(2026, 12, 30, 3, 25, tzinfo=UTC)),
        candle(datetime(2026, 12, 30, 3, 30, tzinfo=UTC)),
    ]
    assert len(closed_candles(candles, "5min", now)) == 2


def test_unknown_granularity_is_not_treated_as_closed() -> None:
    assert not is_candle_closed(
        candle(datetime(2026, 12, 30, 3, 30, tzinfo=UTC)),
        "2min",
        datetime(2026, 12, 30, 4, 0, tzinfo=UTC),
    )


def test_cached_snapshot_requires_refresh_when_a_candle_closes() -> None:
    ts = datetime(2026, 12, 30, 3, 30, tzinfo=UTC)
    candles = [candle(ts)]
    fetched_at = datetime(2026, 12, 30, 3, 34, 59, tzinfo=UTC)
    assert candle_closed_between(
        candles, "5min", fetched_at, datetime(2026, 12, 30, 3, 35, tzinfo=UTC)
    )
    assert not candle_closed_between(
        candles, "5min", fetched_at, datetime(2026, 12, 30, 3, 34, 59, 500000, tzinfo=UTC)
    )


def test_latest_daily_close_is_1600_utc_of_the_local_date() -> None:
    assert latest_candle_close_at_or_before(
        "1day", datetime(2026, 12, 30, 3, 34, 51, tzinfo=UTC)
    ) == datetime(2026, 12, 29, 16, 0, tzinfo=UTC)
    assert latest_candle_close_at_or_before(
        "1day", datetime(2026, 12, 29, 15, 59, 59, tzinfo=UTC)
    ) == datetime(2026, 12, 28, 16, 0, tzinfo=UTC)
    assert latest_candle_close_at_or_before(
        "1day", datetime(2026, 12, 29, 16, 0, tzinfo=UTC)
    ) == datetime(2026, 12, 29, 16, 0, tzinfo=UTC)


def test_boundary_crossing_is_pure_time_and_ignores_snapshot_content() -> None:
    as_of = datetime(2026, 12, 29, 15, 59, 57, tzinfo=UTC)
    # 16:00:02 decision: the 16:00 close lies in (15:59:57, 16:00:02].
    assert candle_boundary_crossed("1day", as_of, datetime(2026, 12, 29, 16, 0, 2, tzinfo=UTC))
    assert not candle_boundary_crossed(
        "1day", as_of, datetime(2026, 12, 29, 15, 59, 59, tzinfo=UTC)
    )
    # Intraday intervals use UTC epoch-aligned closes.
    assert candle_boundary_crossed(
        "5min",
        datetime(2026, 12, 30, 3, 34, 59, tzinfo=UTC),
        datetime(2026, 12, 30, 3, 35, tzinfo=UTC),
    )
    assert not candle_boundary_crossed(
        "5min",
        datetime(2026, 12, 30, 3, 34, 59, tzinfo=UTC),
        datetime(2026, 12, 30, 3, 34, 59, 500000, tzinfo=UTC),
    )
    # Monthly closes sit on local month starts.
    assert latest_candle_close_at_or_before(
        "1M", datetime(2026, 12, 31, 15, 59, 59, tzinfo=UTC)
    ) == datetime(2026, 11, 30, 16, 0, tzinfo=UTC)
    assert candle_boundary_crossed(
        "1M",
        datetime(2026, 12, 31, 15, 59, 57, tzinfo=UTC),
        datetime(2026, 12, 31, 16, 0, 2, tzinfo=UTC),
    )
