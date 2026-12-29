"""Intents page and its polling fragment."""

from fastapi import APIRouter, Request
from fastapi.responses import HTMLResponse

from gridbot.web.queries import intents_view
from gridbot.web.routes import render

router = APIRouter()


async def _intents_data(request: Request, page: int):
    async with request.app.state.session_factory() as session:
        return await intents_view(session, page=page)


@router.get("/intents", response_class=HTMLResponse)
async def intents_page(request: Request, page: int = 1):
    return render(request, "intents.html", {"view": await _intents_data(request, page)})


@router.get("/partials/intents", response_class=HTMLResponse)
async def intents_partial(request: Request, page: int = 1):
    return render(
        request,
        "partials/intents_body.html",
        {"view": await _intents_data(request, page)},
    )
