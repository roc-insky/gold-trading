"""Shared helpers and the command-status endpoint for the web pages."""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Request
from fastapi.responses import RedirectResponse

from gridbot.db.defaults import DEFAULT_SYMBOL
from gridbot.db.models import StrategyConfig
from gridbot.domain.symbols import symbol_to_token, token_to_symbol
from gridbot.web import commands

router = APIRouter()


class PairNotFoundError(LookupError):
    """Raised when an explicit pair token does not match a configured pair."""


def render(
    request: Request,
    name: str,
    context: dict[str, Any] | None = None,
    status_code: int = 200,
):
    return request.app.state.templates.TemplateResponse(
        request,
        name,
        context or {},
        status_code=status_code,
    )


def error_response(request: Request, message: str, status_code: int = 422):
    return render(request, "error.html", {"message": message}, status_code=status_code)


async def enqueue_and_render(request: Request, command_type: str, payload: dict[str, Any]):
    async with request.app.state.session_factory() as session:
        command_id = await commands.enqueue(session, command_type, payload)
        data = await commands.command_status(session, command_id)
    return render(request, "command_status.html", {"command": data})


async def pair_options(session) -> list[dict[str, str]]:
    """Configured pairs as dropdown options, default pair first."""
    rows = (
        (
            await session.execute(
                StrategyConfig.__table__.select()
                .with_only_columns(StrategyConfig.symbol)
                .order_by(StrategyConfig.created_at.asc(), StrategyConfig.symbol.asc())
            )
        )
        .scalars()
        .all()
    )
    symbols = list(rows)
    if DEFAULT_SYMBOL in symbols:
        symbols.remove(DEFAULT_SYMBOL)
        symbols.insert(0, DEFAULT_SYMBOL)
    return [{"symbol": symbol, "token": symbol_to_token(symbol)} for symbol in symbols]


async def resolve_pair(session, token: str | None) -> str | None:
    """Resolve an optional URL pair token.

    ``None``/empty selects the default pair (USDGO/USDT when present, else the
    earliest created pair) or ``None`` when no pair is configured.  An explicit
    token must name a configured pair or ``PairNotFoundError`` is raised.
    """
    options = await pair_options(session)
    symbols = [item["symbol"] for item in options]
    if not token:
        return symbols[0] if symbols else None
    try:
        symbol = token_to_symbol(token.strip())
    except ValueError as exc:
        raise PairNotFoundError(token) from exc
    if symbol not in symbols:
        raise PairNotFoundError(token)
    return symbol


async def form_pair_symbol(request: Request, pair_token: str = "") -> str | None:
    """Resolve the hidden ``pair`` form field for command payloads.

    An empty field keeps the legacy behaviour of letting the engine choose the
    default pair (or every pair for optional-scope commands).  An explicit
    token must resolve to a configured pair.
    """
    text = (pair_token or "").strip()
    if not text:
        return None
    async with request.app.state.session_factory() as session:
        return await resolve_pair(session, text)


async def pair_page(
    request: Request,
    token: str | None,
    fetch,
    template: str,
    *,
    partial: bool = False,
):
    """Render a per-pair page (or partial), translating unknown pairs to 404."""
    try:
        async with request.app.state.session_factory() as session:
            symbol = await resolve_pair(session, token)
            if symbol is None:
                return RedirectResponse("/pairs", status_code=303)
            data = await fetch(session, symbol)
            options = await pair_options(session)
    except PairNotFoundError:
        return render(
            request,
            "pair_error.html",
            {"pair_token": token or "", "pair_options": []},
            status_code=404,
        )
    context = {
        "view": data,
        "pair": symbol,
        "pair_token": symbol_to_token(symbol),
        "pair_options": options,
    }
    if partial:
        return render(request, template, context)
    return render(request, template, context)


@router.get("/commands/{command_id}")
async def command_status(request: Request, command_id: str):
    async with request.app.state.session_factory() as session:
        data = await commands.command_status(session, command_id)
    status_code = 200 if data["found"] else 404
    return render(request, "command_status.html", {"command": data}, status_code=status_code)
