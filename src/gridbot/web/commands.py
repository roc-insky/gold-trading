"""Web-side command queue helpers.

Routes only enqueue commands and render their state; the engine process owns
execution and result persistence.
"""

from __future__ import annotations

import json
from typing import Any

from sqlalchemy.ext.asyncio import AsyncSession

from gridbot.db.commands import enqueue_command
from gridbot.db.models import Command
from gridbot.web.queries import status_label

TERMINAL_COMMAND_STATUSES = ("done", "failed")
REDACTED_COMMAND_TYPES = frozenset({"update_credentials"})
REDACTED_PAYLOAD_TEXT = "（敏感参数已隐藏）"


async def enqueue(session: AsyncSession, command_type: str, payload: dict[str, Any]) -> str:
    """Insert a pending command and commit it for the engine to pick up."""
    command_id = await enqueue_command(session, command_type, payload)
    await session.commit()
    return command_id


async def command_status(session: AsyncSession, command_id: str) -> dict[str, Any]:
    """Return a template-friendly snapshot of one command."""
    row = await session.get(Command, command_id)
    if row is None:
        return {
            "id": command_id,
            "found": False,
            "type": "",
            "status": "",
            "status_label": "未找到",
            "terminal": True,
            "payload": {},
            "payload_text": "",
            "result": None,
            "result_text": "",
            "error": "",
            "created_at": None,
            "started_at": None,
            "finished_at": None,
        }
    result_text = (
        json.dumps(row.result_json, ensure_ascii=False, indent=2, default=str)
        if row.result_json
        else ""
    )
    payload = row.payload_json or {}
    if row.type in REDACTED_COMMAND_TYPES:
        payload = {}
        payload_text = REDACTED_PAYLOAD_TEXT
    else:
        payload_text = (
            json.dumps(payload, ensure_ascii=False, indent=2, default=str) if payload else ""
        )
    return {
        "id": row.id,
        "found": True,
        "type": row.type,
        "status": row.status,
        "status_label": status_label(row.status),
        "terminal": row.status in TERMINAL_COMMAND_STATUSES,
        "payload": payload,
        "payload_text": payload_text,
        "result": row.result_json,
        "result_text": result_text,
        "error": row.error or "",
        "created_at": row.created_at,
        "started_at": row.started_at,
        "finished_at": row.finished_at,
    }
