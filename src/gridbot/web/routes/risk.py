"""Risk page, its polling fragment and limit/mode command forms."""

from __future__ import annotations

from decimal import Decimal, InvalidOperation

from fastapi import APIRouter, Form, Request
from fastapi.responses import HTMLResponse

from gridbot.domain.types import Mode
from gridbot.web.queries import risk_state, working_pairs
from gridbot.web.routes import (
    PairNotFoundError,
    enqueue_and_render,
    error_response,
    form_pair_symbol,
    pair_page,
)

router = APIRouter()


def _positive_decimal(name: str, raw: str) -> str:
    text = raw.strip()
    if not text:
        raise ValueError(f"{name} 不能为空")
    try:
        value = Decimal(text)
    except InvalidOperation as exc:
        raise ValueError(f"{name} 不是有效数字") from exc
    if not value.is_finite() or value <= 0:
        raise ValueError(f"{name} 必须是大于 0 的数字")
    return format(value.normalize(), "f")


def _window_hours(raw: str) -> int:
    text = raw.strip()
    try:
        value = int(text)
    except ValueError as exc:
        raise ValueError("window_hours 必须是整数") from exc
    if not 1 <= value <= 168:
        raise ValueError("window_hours 必须在 1 到 168 之间")
    return value


async def _risk_data(session, symbol):
    return await risk_state(session, symbol=symbol)


@router.get("/risk", response_class=HTMLResponse)
async def risk_page(request: Request, pair: str | None = None):
    return await pair_page(request, pair, _risk_data, "risk.html")


@router.get("/partials/risk", response_class=HTMLResponse)
async def risk_partial(request: Request, pair: str | None = None):
    return await pair_page(request, pair, _risk_data, "partials/risk_body.html")


@router.post("/risk/limits")
async def risk_limits(
    request: Request,
    per_order_cap: str = Form(""),
    exposure_cap: str = Form(""),
    buy_cumulative_cap: str = Form(""),
    window_hours: str = Form(""),
    pair: str = Form(""),
):
    try:
        payload = {
            "per_order_cap": _positive_decimal("per_order_cap", per_order_cap),
            "exposure_cap": _positive_decimal("exposure_cap", exposure_cap),
            "buy_cumulative_cap": _positive_decimal("buy_cumulative_cap", buy_cumulative_cap),
            "window_hours": _window_hours(window_hours),
        }
    except ValueError as exc:
        return error_response(request, str(exc))
    try:
        symbol = await form_pair_symbol(request, pair)
    except PairNotFoundError:
        return error_response(request, "交易对不存在", status_code=404)
    if symbol:
        payload["symbol"] = symbol
    return await enqueue_and_render(request, "update_limits", payload)


@router.post("/risk/emergency-stop")
async def risk_emergency_stop(request: Request):
    return await enqueue_and_render(request, "emergency_stop", {})


@router.post("/risk/mode")
async def risk_mode(request: Request, mode: str = Form("")):
    try:
        target = Mode(mode.strip()).value
    except ValueError:
        return error_response(request, "无效的交易模式")
    async with request.app.state.session_factory() as session:
        blocking = await working_pairs(session)
    if blocking:
        names = "、".join(item["symbol"] for item in blocking)
        return error_response(
            request,
            f"无法切换运行模式：{names} 仍在运行或还有挂单。请先停止这些交易对，"
            "并确认它们的机器人挂单已撤销，然后重试切换模式。",
        )
    return await enqueue_and_render(request, "switch_mode", {"mode": target})
