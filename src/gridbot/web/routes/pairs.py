"""Trading-pair list, add form and detail page."""

from __future__ import annotations

from fastapi import APIRouter, Form, Request
from fastapi.responses import HTMLResponse

from gridbot.db.models import StrategyConfig
from gridbot.domain.symbols import normalize_symbol, symbol_to_token
from gridbot.strategy.registry import StrategyTypeUnavailableError, get_spec
from gridbot.web.queries import pair_detail, pairs_state
from gridbot.web.routes import (
    enqueue_and_render,
    error_response,
    pair_page,
    render,
)

router = APIRouter()


async def _pairs_data(request: Request):
    async with request.app.state.session_factory() as session:
        return await pairs_state(session)


@router.get("/pairs", response_class=HTMLResponse)
async def pairs_page(request: Request):
    return render(request, "pairs.html", {"view": await _pairs_data(request)})


@router.get("/partials/pairs", response_class=HTMLResponse)
async def pairs_partial(request: Request):
    return render(request, "partials/pairs_body.html", {"view": await _pairs_data(request)})


async def _detail_data(session, symbol):
    return await pair_detail(session, symbol)


@router.get("/pairs/{pair}", response_class=HTMLResponse)
async def pair_detail_page(request: Request, pair: str):
    return await pair_page(request, pair, _detail_data, "pair_detail.html")


@router.get("/partials/pair-detail", response_class=HTMLResponse)
async def pair_detail_partial(request: Request, pair: str | None = None):
    return await pair_page(request, pair, _detail_data, "partials/pair_detail_body.html")


@router.post("/pairs/add")
async def pair_add(
    request: Request,
    symbol: str = Form(""),
    strategy_type: str = Form(""),
):
    raw = symbol.strip()
    if not raw:
        return error_response(request, "请输入交易对，例如 BTC/USDT")
    try:
        canonical = normalize_symbol(raw)
    except ValueError as exc:
        return error_response(request, str(exc))
    strategy_name = strategy_type.strip()
    try:
        get_spec(strategy_name)
    except StrategyTypeUnavailableError as exc:
        return error_response(request, str(exc))
    async with request.app.state.session_factory() as session:
        existing = await session.get(StrategyConfig, canonical)
        if existing is not None:
            return error_response(
                request,
                f"交易对 {canonical} 已存在，"
                f"可前往 /pairs/{symbol_to_token(canonical)} 查看或直接配置参数",
            )
    return await enqueue_and_render(
        request,
        "add_pair",
        {"symbol": canonical, "strategy_type": strategy_name},
    )
