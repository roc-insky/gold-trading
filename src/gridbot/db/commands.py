"""Command queue helper; the caller owns the transaction."""

from __future__ import annotations

from typing import Any
from uuid import uuid4

from sqlalchemy.ext.asyncio import AsyncSession

from gridbot.db.models import Command


async def enqueue_command(
    session: AsyncSession,
    command_type: str,
    payload: dict[str, Any],
) -> str:
    command_id = str(uuid4())
    session.add(
        Command(
            id=command_id,
            type=command_type,
            payload_json=payload,
            status="pending",
        )
    )
    await session.flush()
    return command_id
