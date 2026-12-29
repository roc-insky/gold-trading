"""Strategy page, its polling fragment and command forms."""

import json

from fastapi import APIRouter, Form, Request
from fastapi.responses import HTMLResponse

from gridbot.web.queries import strategy_state
from gridbot.web.routes import enqueue_and_render, error_response, render

router = APIRouter()


async def _strategy_data(request: Request):
    async with request.app.state.session_factory() as session:
        return await strategy_state(session)


@router.get("/strategy", response_class=HTMLResponse)
async def strategy_page(request: Request):
    return render(request, "strategy.html", {"view": await _strategy_data(request)})


@router.get("/partials/strategy", response_class=HTMLResponse)
async def strategy_partial(request: Request):
    return render(
        request,
        "partials/strategy_body.html",
        {"view": await _strategy_data(request)},
    )


@router.post("/strategy/start")
async def strategy_start(request: Request):
    return await enqueue_and_render(request, "start_strategy", {})


@router.post("/strategy/pause")
async def strategy_pause(request: Request):
    return await enqueue_and_render(request, "pause_strategy", {})


@router.post("/strategy/stop")
async def strategy_stop(request: Request):
    return await enqueue_and_render(request, "stop_strategy", {})


@router.post("/strategy/ack-guard")
async def strategy_ack_guard(request: Request):
    return await enqueue_and_render(request, "ack_guard", {})


@router.post("/strategy/config")
async def strategy_config(request: Request, params_json: str = Form("")):
    try:
        params = json.loads(params_json)
    except json.JSONDecodeError:
        return error_response(request, "策略参数不是有效的 JSON")
    if not isinstance(params, dict):
        return error_response(request, "策略参数必须是 JSON 对象")
    return await enqueue_and_render(request, "update_strategy_config", {"params": params})
