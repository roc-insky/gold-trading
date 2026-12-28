"""Idempotent default rows for the bot's single-instance tables."""

from __future__ import annotations

from decimal import Decimal
from typing import Any

from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from gridbot.db.models import EngineStatus, RiskLimitsRow, RiskState, StrategyConfig

DEFAULT_SYMBOL = "USDGO/USDT"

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


async def ensure_defaults(session: AsyncSession) -> None:
    """Insert default rows if missing; safe to call repeatedly."""
    await session.execute(
        insert(RiskLimitsRow)
        .values(
            id=1,
            per_order_cap=Decimal("30"),
            exposure_cap=Decimal("100"),
            buy_cumulative_cap=Decimal("300"),
            window_hours=24,
        )
        .on_conflict_do_nothing(index_elements=["id"])
    )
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
    await session.execute(
        insert(StrategyConfig)
        .values(
            id=1,
            strategy_type="grid",
            symbol=DEFAULT_SYMBOL,
            params_json=DEFAULT_GRID_PARAMS,
        )
        .on_conflict_do_nothing(index_elements=["id"])
    )
