"""FastAPI application for the GridBot control panel."""

from __future__ import annotations

from datetime import UTC, datetime
from http.cookies import CookieError, SimpleCookie
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from fastapi import FastAPI, Form, Request
from fastapi.responses import HTMLResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from jinja2 import Environment, FileSystemLoader, select_autoescape
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from starlette.datastructures import Headers
from starlette.formparsers import FormParserError, MultiPartException
from starlette.requests import Request as ASGIRequest
from starlette.responses import PlainTextResponse
from starlette.types import ASGIApp, Receive, Scope, Send

from gridbot.config import Settings
from gridbot.db.models import EngineStatus
from gridbot.web import routes
from gridbot.web.auth import (
    SESSION_COOKIE,
    SESSION_MAX_AGE_S,
    LoginRateLimiter,
    SessionManager,
    UserStore,
    csrf_token,
    verify_csrf,
)
from gridbot.web.queries import format_decimal, status_label
from gridbot.web.routes import intents as intents_routes
from gridbot.web.routes import logs as logs_routes
from gridbot.web.routes import orders as orders_routes
from gridbot.web.routes import overview as overview_routes
from gridbot.web.routes import risk as risk_routes
from gridbot.web.routes import settings as settings_routes
from gridbot.web.routes import strategy as strategy_routes
from gridbot.web.routes import system as system_routes

WEB_DIR = Path(__file__).resolve().parent
TEMPLATES_DIR = WEB_DIR / "templates"
STATIC_DIR = WEB_DIR / "static"

PUBLIC_PATHS = frozenset({"/login", "/healthz"})
PUBLIC_PREFIXES = ("/static/",)
CSRF_METHODS = frozenset({"POST", "PUT", "PATCH", "DELETE"})
MAX_BODY_BYTES = 1024 * 1024

_LOGIN_ERRORS = {
    "invalid": "用户名或密码错误",
    "rate_limited": "尝试次数过多，请稍后再试",
}


def _login_error_message(code: str | None) -> str:
    if not code:
        return ""
    return _LOGIN_ERRORS.get(code, "登录失败，请重试")


def _session_cookie(scope: Scope) -> str | None:
    cookie = SimpleCookie()
    for name, value in scope.get("headers", []):
        if name.lower() != b"cookie":
            continue
        try:
            cookie.load(value.decode("latin-1"))
        except CookieError:
            continue
    morsel = cookie.get(SESSION_COOKIE)
    return morsel.value if morsel is not None else None


async def _read_body(receive: Receive) -> bytes:
    chunks: list[bytes] = []
    while True:
        message = await receive()
        if message["type"] != "http.request":
            break
        chunks.append(message.get("body", b""))
        if not message.get("more_body", False):
            break
    return b"".join(chunks)


def _replay_receive(body: bytes) -> Receive:
    sent = False

    async def receive() -> dict[str, Any]:
        nonlocal sent
        if not sent:
            sent = True
            return {"type": "http.request", "body": body, "more_body": False}
        return {"type": "http.disconnect"}

    return receive


async def _csrf_candidate(scope: Scope, body: bytes) -> str | None:
    headers = Headers(scope=scope)
    header_token = headers.get("x-csrf-token")
    if header_token:
        return header_token
    content_type = headers.get("content-type", "")
    if not content_type.startswith(("application/x-www-form-urlencoded", "multipart/form-data")):
        return None
    form_request = ASGIRequest(dict(scope), receive=_replay_receive(body))
    try:
        form = await form_request.form()
    except (FormParserError, MultiPartException):
        return None
    token = form.get("csrf_token")
    return token if isinstance(token, str) else None


class WebSecurityMiddleware:
    """Require a valid session (except public paths) and CSRF on unsafe methods."""

    def __init__(self, app: ASGIApp, *, session_manager: SessionManager) -> None:
        self.app = app
        self.session_manager = session_manager

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        path = scope.get("path", "")
        method = scope.get("method", "GET").upper()
        if path in PUBLIC_PATHS or path.startswith(PUBLIC_PREFIXES):
            await self.app(scope, receive, send)
            return

        session_token = _session_cookie(scope)
        username = self.session_manager.load(session_token)
        if username is None:
            response = RedirectResponse("/login", status_code=303)
            await response(scope, receive, send)
            return

        state = scope.setdefault("state", {})
        state["username"] = username
        state["session_token"] = session_token

        if method in CSRF_METHODS:
            body = await _read_body(receive)
            if len(body) > MAX_BODY_BYTES:
                response = PlainTextResponse("Request body too large", status_code=413)
                await response(scope, receive, send)
                return
            candidate = await _csrf_candidate(scope, body)
            if not verify_csrf(session_token, candidate):
                response = HTMLResponse(
                    '<p class="error" role="alert">CSRF 校验失败</p>',
                    status_code=400,
                    headers={"X-CSRF-Failure": "1"},
                )
                await response(scope, receive, send)
                return
            receive = _replay_receive(body)

        await self.app(scope, receive, send)


class EngineContextMiddleware:
    """Load the engine status badges used by the base template."""

    def __init__(
        self,
        app: ASGIApp,
        *,
        session_factory: async_sessionmaker[AsyncSession],
    ) -> None:
        self.app = app
        self.session_factory = session_factory

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        path = scope.get("path", "")
        if path in PUBLIC_PATHS or path.startswith(PUBLIC_PREFIXES):
            await self.app(scope, receive, send)
            return
        try:
            async with self.session_factory() as session:
                row = await session.get(EngineStatus, 1)
                if row is not None:
                    state = scope.setdefault("state", {})
                    state["engine_context"] = {
                        "mode_badge": row.mode or "paper",
                        "last_price": row.last_price,
                        "active_run_id": row.active_run_id or "",
                        "ws_public_state": row.ws_public_state or "",
                        "ws_private_state": row.ws_private_state or "",
                        "reconcile_state": row.reconcile_state or "",
                    }
        except SQLAlchemyError:
            pass
        await self.app(scope, receive, send)


def _template_context(request: Request) -> dict[str, Any]:
    token = getattr(request.state, "session_token", "") or ""
    engine = getattr(request.state, "engine_context", None) or {}
    return {
        "csrf_token": csrf_token(token) if token else "",
        "username": getattr(request.state, "username", "") or "",
        "mode_badge": engine.get("mode_badge") or "—",
        "last_price": engine.get("last_price"),
        "active_run_id": engine.get("active_run_id") or "",
        "ws_public_state": engine.get("ws_public_state") or "",
        "ws_private_state": engine.get("ws_private_state") or "",
        "reconcile_state": engine.get("reconcile_state") or "",
    }


def create_app(
    settings: Settings,
    session_factory: async_sessionmaker[AsyncSession],
) -> FastAPI:
    """Build the web application and wire its shared state."""
    app = FastAPI(title="GridBot", docs_url=None, redoc_url=None, openapi_url=None)

    environment = Environment(
        loader=FileSystemLoader(str(TEMPLATES_DIR)),
        autoescape=select_autoescape(["html", "xml"]),
    )
    environment.filters["dec"] = format_decimal
    environment.filters["status_label"] = status_label

    try:
        display_tz = ZoneInfo(settings.display_tz)
    except (ZoneInfoNotFoundError, ValueError):
        display_tz = UTC

    def format_dt(value: datetime | None, fmt: str = "%Y-%m-%d %H:%M:%S") -> str:
        if value is None:
            return "—"
        if value.tzinfo is None:
            value = value.replace(tzinfo=UTC)
        return value.astimezone(display_tz).strftime(fmt)

    environment.globals["fmt_dt"] = format_dt
    templates = Jinja2Templates(env=environment, context_processors=[_template_context])

    user_store = UserStore(
        settings.user_file,
        fallback_user=settings.web_user,
        fallback_hash=settings.web_password_hash,
    )
    session_manager = SessionManager(settings.session_secret)
    rate_limiter = LoginRateLimiter()

    app.state.settings = settings
    app.state.session_factory = session_factory
    app.state.user_store = user_store
    app.state.session_manager = session_manager
    app.state.rate_limiter = rate_limiter
    app.state.templates = templates
    app.state.csrf_secret = settings.session_secret

    app.add_middleware(EngineContextMiddleware, session_factory=session_factory)
    app.add_middleware(WebSecurityMiddleware, session_manager=session_manager)
    app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")
    app.include_router(routes.router)
    app.include_router(overview_routes.router)
    app.include_router(strategy_routes.router)
    app.include_router(risk_routes.router)
    app.include_router(orders_routes.router)
    app.include_router(intents_routes.router)
    app.include_router(logs_routes.router)
    app.include_router(system_routes.router)
    app.include_router(settings_routes.router)

    @app.get("/healthz")
    async def healthz() -> dict[str, bool]:
        return {"ok": True}

    @app.get("/login")
    async def login_page(request: Request, error: str | None = None):
        return templates.TemplateResponse(
            request,
            "login.html",
            {"error": _login_error_message(error)},
        )

    @app.post("/login")
    async def login_submit(
        request: Request,
        username: str = Form(""),
        password: str = Form(""),
    ):
        ip = request.client.host if request.client else "unknown"
        if not rate_limiter.allow(ip):
            return templates.TemplateResponse(
                request,
                "login.html",
                {"error": _login_error_message("rate_limited")},
                status_code=429,
            )
        if not user_store.verify(username, password):
            rate_limiter.record_failure(ip)
            return RedirectResponse("/login?error=invalid", status_code=303)
        rate_limiter.record_success(ip)
        token = session_manager.create(username)
        response = RedirectResponse("/", status_code=303)
        response.set_cookie(
            SESSION_COOKIE,
            token,
            max_age=SESSION_MAX_AGE_S,
            path="/",
            httponly=True,
            samesite="lax",
            secure=settings.cookie_secure,
        )
        return response

    @app.post("/logout")
    async def logout():
        response = RedirectResponse("/login", status_code=303)
        response.delete_cookie(
            SESSION_COOKIE,
            path="/",
            httponly=True,
            samesite="lax",
            secure=settings.cookie_secure,
        )
        return response

    return app
