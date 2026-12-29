"""Shared helpers and the command-status endpoint for the web pages."""

from typing import Any

from fastapi import APIRouter, Request

from gridbot.web import commands

router = APIRouter()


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


@router.get("/commands/{command_id}")
async def command_status(request: Request, command_id: str):
    async with request.app.state.session_factory() as session:
        data = await commands.command_status(session, command_id)
    status_code = 200 if data["found"] else 404
    return render(request, "command_status.html", {"command": data}, status_code=status_code)
