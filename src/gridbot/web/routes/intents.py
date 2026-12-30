"""Intents page and its polling fragment."""

from __future__ import annotations

from fastapi import APIRouter, Request
from fastapi.responses import HTMLResponse

from gridbot.web.queries import intents_view
from gridbot.web.routes import pair_page

router = APIRouter()


async def _intents_data(session, symbol, page: int):
    return await intents_view(session, page=page, symbol=symbol)


@router.get("/intents", response_class=HTMLResponse)
async def intents_page(request: Request, page: int = 1, pair: str | None = None):
    async def fetch(session, symbol):
        return await _intents_data(session, symbol, page)

    return await pair_page(request, pair, fetch, "intents.html")


@router.get("/partials/intents", response_class=HTMLResponse)
async def intents_partial(request: Request, page: int = 1, pair: str | None = None):
    async def fetch(session, symbol):
        return await _intents_data(session, symbol, page)

    return await pair_page(request, pair, fetch, "partials/intents_body.html")
