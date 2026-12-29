"""Overview page and its polling fragment."""

from fastapi import APIRouter, Request
from fastapi.responses import HTMLResponse

from gridbot.web.queries import overview
from gridbot.web.routes import render

router = APIRouter()


async def _overview_data(request: Request):
    async with request.app.state.session_factory() as session:
        return await overview(session)


@router.get("/", response_class=HTMLResponse)
async def overview_page(request: Request):
    return render(request, "overview.html", {"overview": await _overview_data(request)})


@router.get("/partials/overview", response_class=HTMLResponse)
async def overview_partial(request: Request):
    return render(
        request,
        "partials/overview_body.html",
        {"overview": await _overview_data(request)},
    )
