"""Bitget spot candle granularity helpers shared by strategies, runtime and web."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta, timezone

from gridbot.domain.types import Candle

BITGET_GRANULARITIES = (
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
)
# Older drafts/configs stored ``1month``; Bitget's public API expects ``1M``.
LEGACY_GRANULARITY_ALIASES = {"1month": "1M"}

_INTERVAL_SECONDS = {
    "1min": 60,
    "5min": 300,
    "15min": 900,
    "30min": 1800,
    "1h": 3600,
    "4h": 14400,
    "6h": 21600,
    "12h": 43200,
    "1day": 86400,
    "3day": 259200,
    "1week": 604800,
}
# Bitget candle open timestamps follow UTC+8 (e.g. the 1M candle opens at
# 16:00 UTC on the previous day), so monthly calendar boundaries must use it.
_BITGET_TZ = timezone(timedelta(hours=8))


def normalize_granularity(value: str) -> str:
    """Strip and map legacy aliases to the canonical Bitget granularity value."""
    text = value.strip()
    return LEGACY_GRANULARITY_ALIASES.get(text, text)


def _as_utc(value: datetime) -> datetime:
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


def candle_close_time(ts: datetime, granularity: str) -> datetime | None:
    """Return when a candle opened at ``ts`` closes, or ``None`` if unknown."""
    canonical = normalize_granularity(granularity)
    opened = _as_utc(ts)
    if canonical == "1M":
        local = opened.astimezone(_BITGET_TZ)
        if local.month == 12:
            year, month = local.year + 1, 1
        else:
            year, month = local.year, local.month + 1
        return datetime(year, month, 1, tzinfo=_BITGET_TZ).astimezone(UTC)
    seconds = _INTERVAL_SECONDS.get(canonical)
    if seconds is None:
        return None
    return opened + timedelta(seconds=seconds)


def is_candle_closed(candle: Candle, granularity: str, now: datetime) -> bool:
    """A candle is usable only once its full interval has elapsed."""
    close_time = candle_close_time(candle.ts, granularity)
    return close_time is not None and close_time <= _as_utc(now)


def closed_candles(
    candles: tuple[Candle, ...] | list[Candle], granularity: str, now: datetime
) -> tuple[Candle, ...]:
    """Drop the still-forming exchange candle(s)."""
    return tuple(candle for candle in candles if is_candle_closed(candle, granularity, now))


def candle_closed_between(
    candles: tuple[Candle, ...] | list[Candle],
    granularity: str,
    fetched_at: datetime,
    now: datetime,
) -> bool:
    """Whether a candle present in a cached snapshot closed after it was fetched.

    Such a snapshot may contain a partial close price, so the caller must
    refetch instead of treating the cached candle as final.
    """
    fetched = _as_utc(fetched_at)
    current = _as_utc(now)
    for candle in candles:
        close_time = candle_close_time(candle.ts, granularity)
        if close_time is not None and fetched < close_time <= current:
            return True
    return False


def _local_midnight_utc(at: datetime) -> datetime:
    local = _as_utc(at).astimezone(_BITGET_TZ)
    return datetime(local.year, local.month, local.day, tzinfo=_BITGET_TZ).astimezone(UTC)


def latest_candle_close_at_or_before(granularity: str, at: datetime) -> datetime | None:
    """Close time of the newest candle that should be complete at ``at``.

    This is a pure calendar calculation and never looks at snapshot contents.
    Bitget opens candles on UTC+8 boundaries (16:00 UTC for 1day), so the
    daily close points are 16:00 UTC every day; monthly candles close at local
    month boundaries.
    """
    canonical = normalize_granularity(granularity)
    moment = _as_utc(at)
    if canonical == "1M":
        local = moment.astimezone(_BITGET_TZ)
        return datetime(local.year, local.month, 1, tzinfo=_BITGET_TZ).astimezone(UTC)
    if canonical == "1day":
        return _local_midnight_utc(moment)
    if canonical == "1week":
        local_midnight = _local_midnight_utc(moment).astimezone(_BITGET_TZ)
        monday = local_midnight - timedelta(days=local_midnight.weekday())
        return monday.astimezone(UTC)
    if canonical == "3day":
        anchor = datetime(1970, 1, 1, tzinfo=_BITGET_TZ)
        days = (_local_midnight_utc(moment).astimezone(_BITGET_TZ) - anchor).days
        return (anchor + timedelta(days=(days // 3) * 3)).astimezone(UTC)
    seconds = _INTERVAL_SECONDS.get(canonical)
    if seconds is None:
        return None
    epoch = int(moment.timestamp())
    return datetime.fromtimestamp((epoch // seconds) * seconds, UTC)


def candle_boundary_crossed(granularity: str, earlier: datetime, later: datetime) -> bool:
    """Whether a candle close point lies in ``(earlier, later]``.

    Pure time criterion: independent of whether a cached snapshot already
    contains the newly closed candle, a crossing forces a refetch.
    """
    start = _as_utc(earlier)
    end = _as_utc(later)
    if end <= start:
        return False
    latest = latest_candle_close_at_or_before(granularity, end)
    return latest is not None and latest > start
