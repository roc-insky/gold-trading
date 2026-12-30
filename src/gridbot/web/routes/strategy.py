"""Strategy page, its polling fragment and command forms."""

from __future__ import annotations

import json

from fastapi import APIRouter, Form, Request
from fastapi.responses import HTMLResponse

from gridbot.db.models import StrategyConfig
from gridbot.strategy.registry import get_spec
from gridbot.web.queries import strategy_state
from gridbot.web.routes import (
    PairNotFoundError,
    enqueue_and_render,
    error_response,
    form_pair_symbol,
    pair_page,
    resolve_pair,
)

router = APIRouter()


async def _strategy_data(session, symbol):
    return await strategy_state(session, symbol=symbol)


@router.get("/strategy", response_class=HTMLResponse)
async def strategy_page(request: Request, pair: str | None = None):
    return await pair_page(request, pair, _strategy_data, "strategy.html")


@router.get("/partials/strategy", response_class=HTMLResponse)
async def strategy_partial(request: Request, pair: str | None = None):
    return await pair_page(request, pair, _strategy_data, "partials/strategy_body.html")


async def _lifecycle(request: Request, command_type: str, pair_token: str):
    try:
        symbol = await form_pair_symbol(request, pair_token)
    except PairNotFoundError:
        return error_response(request, "交易对不存在", status_code=404)
    payload = {"symbol": symbol} if symbol else {}
    return await enqueue_and_render(request, command_type, payload)


@router.post("/strategy/start")
async def strategy_start(request: Request, pair: str = Form("")):
    return await _lifecycle(request, "start_strategy", pair)


@router.post("/strategy/pause")
async def strategy_pause(request: Request, pair: str = Form("")):
    return await _lifecycle(request, "pause_strategy", pair)


@router.post("/strategy/resume")
async def strategy_resume(request: Request, pair: str = Form("")):
    return await _lifecycle(request, "resume_strategy", pair)


@router.post("/strategy/stop")
async def strategy_stop(request: Request, pair: str = Form("")):
    return await _lifecycle(request, "stop_strategy", pair)


@router.post("/strategy/ack-guard")
async def strategy_ack_guard(request: Request, pair: str = Form("")):
    return await _lifecycle(request, "ack_guard", pair)


@router.post("/strategy/config")
async def strategy_config(
    request: Request,
    params_json: str = Form(""),
    pair: str = Form(""),
):
    try:
        params = json.loads(params_json)
    except json.JSONDecodeError:
        return error_response(request, "策略参数不是有效的 JSON")
    if not isinstance(params, dict):
        return error_response(request, "策略参数必须是 JSON 对象")
    token = pair.strip()
    try:
        async with request.app.state.session_factory() as session:
            symbol = await resolve_pair(session, token or None)
            if symbol is None:
                return error_response(
                    request, "尚未配置任何交易对，请先添加交易对", status_code=404
                )
            config = await session.get(StrategyConfig, symbol)
    except PairNotFoundError:
        return error_response(request, "交易对不存在", status_code=404)
    strategy_type = config.strategy_type if config is not None else "grid"
    try:
        spec = get_spec(strategy_type)
        spec.parse_params(params)
    except ValueError as exc:
        return error_response(request, str(exc))
    payload: dict = {"params": params}
    if token:
        payload["symbol"] = symbol
    return await enqueue_and_render(request, "update_strategy_config", payload)
