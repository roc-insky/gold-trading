"""Idempotent default rows for the bot's single-instance tables."""

from __future__ import annotations

from decimal import Decimal
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from gridbot.db.models import EngineStatus, PairStatus, RiskLimitsRow, RiskState, StrategyConfig

DEFAULT_SYMBOL = "USDGO/USDT"

# Default limits for a freshly added pair: (per_order_cap, exposure_cap,
# buy_cumulative_cap, window_hours) in the pair's quote currency.
DEFAULT_LIMITS: tuple[Decimal, Decimal, Decimal, int] = (
    Decimal("30"),
    Decimal("100"),
    Decimal("300"),
    24,
)

DEFAULT_GRID_PARAMS: dict[str, Any] = {
    "buy_levels": [
        {"price": "1.0007", "quote_amount": "25"},
        {"price": "1.0006", "quote_amount": "25"},
        {"price": "1.0005", "quote_amount": "25"},
        {"price": "1.0004", "quote_amount": "25"},
    ],
    "profit_ticks": 2,
    "guard_low": "0.9990",
    "guard_high": "1.0020",
    "rearm": True,
}


def default_limit_values() -> dict[str, Any]:
    per_order_cap, exposure_cap, buy_cumulative_cap, window_hours = DEFAULT_LIMITS
    return {
        "per_order_cap": per_order_cap,
        "exposure_cap": exposure_cap,
        "buy_cumulative_cap": buy_cumulative_cap,
        "window_hours": window_hours,
    }


async def ensure_defaults(session: AsyncSession) -> None:
    """Insert default rows if missing; safe to call repeatedly.

    The default ``USDGO/USDT`` strategy configuration and limits are only
    created when no pair is configured yet, so an existing multi-pair setup is
    never extended with a pair the user did not add.  The engine row and the
    global risk lock are always ensured.
    """
    await session.execute(
        insert(RiskState).values(id=1).on_conflict_do_nothing(index_elements=["id"])
    )
    await session.execute(
        insert(EngineStatus)
        .values(
            id=1,
            mode="paper",
            ws_public_state="disconnected",
            ws_private_state="disconnected",
            reconcile_state="unknown",
        )
        .on_conflict_do_nothing(index_elements=["id"])
    )

    has_pair = (
        await session.execute(select(func.count()).select_from(StrategyConfig))
    ).scalar_one()
    if has_pair:
        return

    await session.execute(
        insert(RiskLimitsRow)
        .values(symbol=DEFAULT_SYMBOL, **default_limit_values())
        .on_conflict_do_nothing(index_elements=["symbol"])
    )
    await session.execute(
        insert(StrategyConfig)
        .values(
            symbol=DEFAULT_SYMBOL,
            strategy_type="grid",
            params_json=DEFAULT_GRID_PARAMS,
        )
        .on_conflict_do_nothing(index_elements=["symbol"])
    )
    await session.execute(
        insert(PairStatus)
        .values(symbol=DEFAULT_SYMBOL, mode="paper")
        .on_conflict_do_nothing(index_elements=["symbol"])
    )
