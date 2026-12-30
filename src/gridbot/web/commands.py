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
    "working_state_exists": "当前仍有运行中的策略或未撤销的挂单，请先停止这些交易对并撤销它们的挂单，再切换模式",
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
    "invalid_symbol_format": "交易对格式无效，应为 BASE/QUOTE，例如 BTC/USDT",
    "symbol_exists": "交易对已存在",
    "symbol_not_supported": "交易所不支持该交易对，或交易对当前不在线",
    "symbol_lookup_failed": "查询交易所交易对规则失败，请稍后重试",
    "strategy_type_unavailable": "所选策略类型不可用",
    "invalid_params": "策略参数无效",
    "pair_not_found": "交易对不存在",
    "pair_unavailable": "该交易对当前不可用，请查看系统日志",
    "run_not_found": "未找到对应的策略运行",
    "missing_market_data": "缺少最新行情，无法启动策略",
    "limit_below_usage": "新限额低于当前占用，无法保存",
}


def error_message(error: str | None, detail: str = "") -> str:
    """Translate a machine error code into a readable operator message."""
    if not error:
        return ""
    if detail:
        return detail
    return ERROR_MESSAGES.get(error, error)


def _result_detail(result: Any, error: str | None) -> str:
    if not isinstance(result, dict):
        return ""
    detail = result.get("detail")
    if isinstance(detail, str) and detail.strip():
        return detail.strip()
    if error == "working_state_exists":
        pairs = result.get("pairs") or []
        names = [
            item.get("symbol", "")
            for item in pairs
            if isinstance(item, dict) and item.get("symbol")
        ]
        if names:
            return f"以下交易对仍在运行或有挂单，请先停止并撤销挂单：{'、'.join(names)}"
    return ""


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
        "error_text": error_message(row.error, _result_detail(row.result_json, row.error)),
        "created_at": row.created_at,
        "started_at": row.started_at,
        "finished_at": row.finished_at,
    }
