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

ERROR_MESSAGES = {
    "working_state_exists": "当前仍有运行中的策略或未撤销的挂单，请先停止策略并撤销全部挂单后再切换模式",
    "missing_credentials": "尚未配置实盘 API 凭据，请先在设置页保存 API Key、Secret 与 Passphrase",
    "engine_not_started": "引擎尚未启动，请稍后重试",
    "engine_not_ready": "引擎尚未就绪，请稍后重试",
    "invalid_mode": "无效的交易模式",
    "invalid_request": "请求参数无效",
    "invalid_limits": "风控限额参数无效",
    "strategy_running": "策略已在运行，请先停止策略",
    "strategy_not_stopped": "策略尚未停止，请先停止策略",
    "strategy_config_missing": "尚未保存策略配置",
    "invalid_credentials": "实盘 API 凭据无效",
    "fee_refresh_failed": "手续费刷新失败，请稍后重试",
    "unknown_command": "未知命令",
    "order_not_found": "未找到订单",
}


def error_message(error: str | None) -> str:
    """Translate a machine error code into a readable operator message."""
    if not error:
        return ""
    return ERROR_MESSAGES.get(error, error)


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
            "error_text": "",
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
        "error_text": error_message(row.error),
        "created_at": row.created_at,
        "started_at": row.started_at,
        "finished_at": row.finished_at,
    }
