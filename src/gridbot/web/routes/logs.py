"""Logs page, its polling fragment and filter state."""

from fastapi import APIRouter, Request
from fastapi.responses import HTMLResponse

from gridbot.web.queries import logs_view
from gridbot.web.routes import render

router = APIRouter()


async def _logs_data(request: Request, source: str, level: str):
    async with request.app.state.session_factory() as session:
        return await logs_view(session, source=source, level=level)


@router.get("/logs", response_class=HTMLResponse)
async def logs_page(request: Request, source: str = "", level: str = ""):
    return render(
        request,
        "logs.html",
        {"view": await _logs_data(request, source, level)},
    )


@router.get("/partials/logs", response_class=HTMLResponse)
async def logs_partial(request: Request, source: str = "", level: str = ""):
    return render(
        request,
        "partials/logs_body.html",
        {"view": await _logs_data(request, source, level)},
    )
