"""System log helper; the caller owns the transaction."""

from __future__ import annotations

from typing import Any

from sqlalchemy.ext.asyncio import AsyncSession

from gridbot.db.models import SystemLog


async def log_system(
    session: AsyncSession,
    *,
    level: str,
    source: str,
    message: str,
    detail: dict[str, Any] | None = None,
) -> None:
    session.add(
        SystemLog(
            level=level,
            source=source,
            message=message,
            detail_json=detail,
        )
    )
