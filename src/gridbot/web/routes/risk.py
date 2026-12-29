"""Risk page, its polling fragment and limit/mode command forms."""

from decimal import Decimal, InvalidOperation

from fastapi import APIRouter, Form, Request
from fastapi.responses import HTMLResponse

from gridbot.domain.types import Mode
from gridbot.web.queries import risk_state
from gridbot.web.routes import enqueue_and_render, error_response, render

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


async def _risk_data(request: Request):
    async with request.app.state.session_factory() as session:
        return await risk_state(session)


@router.get("/risk", response_class=HTMLResponse)
async def risk_page(request: Request):
    return render(request, "risk.html", {"view": await _risk_data(request)})


@router.get("/partials/risk", response_class=HTMLResponse)
async def risk_partial(request: Request):
    return render(request, "partials/risk_body.html", {"view": await _risk_data(request)})


@router.post("/risk/limits")
async def risk_limits(
    request: Request,
    per_order_cap: str = Form(""),
    exposure_cap: str = Form(""),
    buy_cumulative_cap: str = Form(""),
    window_hours: str = Form(""),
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
    return await enqueue_and_render(request, "switch_mode", {"mode": target})
