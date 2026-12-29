"""System page and its polling fragment."""

from fastapi import APIRouter, Request
from fastapi.responses import HTMLResponse

from gridbot.web.queries import system_view
from gridbot.web.routes import render

router = APIRouter()


async def _system_data(request: Request):
    async with request.app.state.session_factory() as session:
        return await system_view(session)


@router.get("/system", response_class=HTMLResponse)
async def system_page(request: Request):
    return render(request, "system.html", {"view": await _system_data(request)})


@router.get("/partials/system", response_class=HTMLResponse)
async def system_partial(request: Request):
    return render(request, "partials/system_body.html", {"view": await _system_data(request)})
