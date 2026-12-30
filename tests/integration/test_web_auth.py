"""Integration tests for the web scaffold: auth, sessions, CSRF and rate limiting."""

from __future__ import annotations

import json
import os
import stat
import subprocess
import sys
from pathlib import Path

import httpx
import pytest
from fastapi import Form

from gridbot.config import Settings
from gridbot.security import hash_password, verify_password
from gridbot.web.app import create_app
from gridbot.web.auth import (
    SESSION_COOKIE,
    LoginRateLimiter,
    SessionManager,
    UserStore,
    csrf_token,
    verify_csrf,
)

PASSWORD = "pw123456"
NEW_PASSWORD = "newpw123456"
SESSION_SECRET = "test-secret"
REPO_ROOT = Path(__file__).resolve().parents[2]


def _make_settings(tmp_path: Path, **overrides: object) -> Settings:
    values: dict[str, object] = {
        "_env_file": None,
        "user_file": tmp_path / "user.json",
        "web_user": "admin",
        "web_password_hash": hash_password(PASSWORD),
        "session_secret": SESSION_SECRET,
        "cookie_secure": False,
    }
    values.update(overrides)
    return Settings(**values)


@pytest.fixture
def settings(tmp_path: Path) -> Settings:
    return _make_settings(tmp_path)


@pytest.fixture
def app(settings: Settings, session_factory):
    return create_app(settings, session_factory)


@pytest.fixture
async def client(app):
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        yield client


@pytest.fixture
async def authed_client(client):
    response = await client.post(
        "/login",
        data={"username": "admin", "password": PASSWORD},
        follow_redirects=False,
    )
    assert response.status_code == 303
    return client


def csrf(client: httpx.AsyncClient) -> str:
    token = client.cookies.get(SESSION_COOKIE)
    assert token
    return csrf_token(token)


def _cookie_attributes(response: httpx.Response) -> list[str]:
    return [part.strip().lower() for part in response.headers["set-cookie"].split(";")]


async def test_login_sets_cookie_and_redirects(client):
    response = await client.post(
        "/login",
        data={"username": "admin", "password": PASSWORD},
        follow_redirects=False,
    )
    assert response.status_code == 303
    assert response.headers["location"] == "/"
    assert SESSION_COOKIE in response.cookies
    attributes = _cookie_attributes(response)
    assert "httponly" in attributes
    assert "samesite=lax" in attributes
    assert "secure" not in attributes
    assert "max-age=43200" in attributes


async def test_login_sets_secure_cookie_when_configured(tmp_path: Path, session_factory):
    settings = _make_settings(tmp_path, cookie_secure=True)
    app = create_app(settings, session_factory)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="https://test") as client:
        response = await client.post(
            "/login",
            data={"username": "admin", "password": PASSWORD},
            follow_redirects=False,
        )
    assert response.status_code == 303
    assert "secure" in _cookie_attributes(response)


async def test_unauthenticated_redirects_to_login(client):
    response = await client.get("/", follow_redirects=False)
    assert response.status_code == 303
    assert response.headers["location"].startswith("/login")


async def test_unauthenticated_post_redirects_before_csrf(client):
    response = await client.post("/logout", data={}, follow_redirects=False)
    assert response.status_code == 303
    assert response.headers["location"].startswith("/login")


async def test_wrong_password_rate_limited(client):
    for _ in range(5):
        response = await client.post(
            "/login",
            data={"username": "admin", "password": "bad"},
            follow_redirects=False,
        )
        assert response.status_code == 303
        assert response.headers["location"] == "/login?error=invalid"
        assert SESSION_COOKIE not in client.cookies
    response = await client.post(
        "/login",
        data={"username": "admin", "password": "bad"},
        follow_redirects=False,
    )
    assert response.status_code == 429


async def test_successful_login_resets_failure_window(client):
    for _ in range(4):
        await client.post(
            "/login",
            data={"username": "admin", "password": "bad"},
            follow_redirects=False,
        )
    ok = await client.post(
        "/login",
        data={"username": "admin", "password": PASSWORD},
        follow_redirects=False,
    )
    assert ok.status_code == 303
    for _ in range(5):
        retry = await client.post(
            "/login",
            data={"username": "admin", "password": "bad"},
            follow_redirects=False,
        )
        assert retry.status_code == 303
    blocked = await client.post(
        "/login",
        data={"username": "admin", "password": "bad"},
        follow_redirects=False,
    )
    assert blocked.status_code == 429


async def test_post_requires_csrf_token(authed_client):
    response = await authed_client.post("/logout", data={})
    assert response.status_code == 400
    response = await authed_client.post("/logout", data={"csrf_token": "bogus"})
    assert response.status_code == 400
    response = await authed_client.post(
        "/logout",
        data={"csrf_token": csrf(authed_client)},
        follow_redirects=False,
    )
    assert response.status_code == 303
    assert response.headers["location"] == "/login"


async def test_csrf_middleware_preserves_form_body(settings, session_factory):
    app = create_app(settings, session_factory)

    @app.post("/echo")
    async def echo(value: str = Form("")):
        return {"value": value}

    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        login = await client.post(
            "/login",
            data={"username": "admin", "password": PASSWORD},
            follow_redirects=False,
        )
        assert login.status_code == 303
        response = await client.post(
            "/echo",
            data={"csrf_token": csrf(client), "value": "kept"},
        )
    assert response.status_code == 200
    assert response.json() == {"value": "kept"}


async def test_post_accepts_csrf_header(authed_client):
    response = await authed_client.post(
        "/logout",
        headers={"X-CSRF-Token": csrf(authed_client)},
        follow_redirects=False,
    )
    assert response.status_code == 303
    assert response.headers["location"] == "/login"


async def test_logout_clears_cookie(authed_client):
    response = await authed_client.post(
        "/logout",
        data={"csrf_token": csrf(authed_client)},
        follow_redirects=False,
    )
    assert response.status_code == 303
    assert not response.cookies.get(SESSION_COOKIE)
    after = await authed_client.get("/", follow_redirects=False)
    assert after.status_code == 303
    assert after.headers["location"].startswith("/login")


async def test_healthz_is_public(client):
    response = await client.get("/healthz")
    assert response.status_code == 200
    assert response.json() == {"ok": True}


async def test_login_page_renders_form(client):
    response = await client.get("/login")
    assert response.status_code == 200
    assert 'action="/login"' in response.text
    assert 'name="password"' in response.text


async def test_login_error_param_shown(client):
    response = await client.get("/login?error=invalid")
    assert response.status_code == 200
    assert "用户名或密码错误" in response.text


async def test_static_files_are_public(client):
    htmx = await client.get("/static/htmx.min.js")
    assert htmx.status_code == 200
    assert len(htmx.content) > 40000
    assert b"2.0.4" in htmx.content
    css = await client.get("/static/style.css")
    assert css.status_code == 200
    assert css.headers["content-type"].startswith("text/css")


async def test_authenticated_home_renders_layout(authed_client):
    response = await authed_client.get("/")
    assert response.status_code == 200
    html = response.text
    for label in ("总览", "策略", "风控", "订单", "意图", "日志", "系统", "设置"):
        assert label in html
    assert "/static/htmx.min.js" in html
    assert "/static/style.css" in html
    assert "模式：—" in html
    assert csrf(authed_client) in html
    assert "http://" not in html
    assert "https://" not in html


def test_app_state_wires_dependencies(app, settings, session_factory):
    assert app.state.settings is settings
    assert app.state.session_factory is session_factory
    assert isinstance(app.state.user_store, UserStore)
    assert isinstance(app.state.session_manager, SessionManager)
    assert isinstance(app.state.rate_limiter, LoginRateLimiter)
    assert app.state.csrf_secret == SESSION_SECRET
    assert app.state.templates is not None


@pytest.mark.parametrize("secret", ["change-me-in-production", "too-short", ""])
def test_app_refuses_weak_session_secret_outside_development(tmp_path: Path, secret: str):
    settings = _make_settings(tmp_path, env="production", session_secret=secret)
    with pytest.raises(RuntimeError, match="session_secret"):
        create_app(settings, session_factory=None)  # type: ignore[arg-type]


def test_app_refuses_default_session_secret_in_paper(tmp_path: Path):
    settings = _make_settings(tmp_path, env="paper")
    with pytest.raises(RuntimeError, match="session_secret"):
        create_app(settings, session_factory=None)  # type: ignore[arg-type]


@pytest.mark.parametrize("env", ["development", "production"])
def test_app_accepts_safe_session_secret(tmp_path: Path, env: str):
    secret = "x" * 32
    settings = _make_settings(tmp_path, env=env, session_secret=secret)
    app = create_app(settings, session_factory=None)  # type: ignore[arg-type]
    assert app.state.csrf_secret == secret


def test_app_allows_default_session_secret_in_development(tmp_path: Path):
    settings = _make_settings(tmp_path, session_secret="change-me-in-production")
    app = create_app(settings, session_factory=None)  # type: ignore[arg-type]
    assert app.state.csrf_secret == "change-me-in-production"


def test_web_does_not_import_exchange_clients():
    env = os.environ.copy()
    env["PYTHONPATH"] = os.pathsep.join(
        filter(None, [str(REPO_ROOT / "src"), env.get("PYTHONPATH")])
    )
    code = (
        "import gridbot.web.app, sys; "
        "print([m for m in sys.modules if m.startswith('gridbot.execution')]); "
        "print([m for m in sys.modules if m.startswith('gridbot.engine')])"
    )
    result = subprocess.run(
        [sys.executable, "-c", code],
        capture_output=True,
        text=True,
        check=True,
        env=env,
    )
    execution, engine = result.stdout.strip().splitlines()
    assert execution == "[]"
    assert engine == "[]"


def test_user_store_falls_back_when_file_missing(tmp_path: Path):
    password_hash = hash_password(PASSWORD)
    store = UserStore(tmp_path / "user.json", fallback_user="admin", fallback_hash=password_hash)
    assert store.load() == ("admin", password_hash)
    assert store.verify("admin", PASSWORD)
    assert not store.verify("admin", "wrong")
    assert not store.verify("other", PASSWORD)
    assert not store.verify("admin", "")


def test_user_store_rejects_empty_hash(tmp_path: Path):
    store = UserStore(tmp_path / "user.json", fallback_user="admin", fallback_hash="")
    assert store.load() == ("admin", "")
    assert not store.verify("admin", PASSWORD)
    assert not store.update_password(PASSWORD, NEW_PASSWORD)


def test_user_store_update_password_writes_private_file(tmp_path: Path):
    user_file = tmp_path / "config" / "user.json"
    store = UserStore(user_file, fallback_user="admin", fallback_hash=hash_password(PASSWORD))
    assert not store.update_password("wrong", NEW_PASSWORD)
    assert not user_file.exists()
    assert store.update_password(PASSWORD, NEW_PASSWORD)
    assert stat.S_IMODE(user_file.stat().st_mode) == 0o600
    assert stat.S_IMODE(user_file.parent.stat().st_mode) == 0o700
    assert list(user_file.parent.iterdir()) == [user_file]
    data = json.loads(user_file.read_text(encoding="utf-8"))
    assert data["username"] == "admin"
    assert NEW_PASSWORD not in data["password_hash"]
    assert verify_password(data["password_hash"], NEW_PASSWORD)
    assert not verify_password(data["password_hash"], PASSWORD)
    reloaded = UserStore(user_file, fallback_user="other", fallback_hash="")
    assert reloaded.verify("admin", NEW_PASSWORD)
    assert not reloaded.verify("admin", PASSWORD)
    assert not reloaded.verify("other", NEW_PASSWORD)


def test_user_store_update_password_preserves_existing_parent_mode(tmp_path: Path):
    parent = tmp_path / "existing"
    parent.mkdir(mode=0o755)
    os.chmod(parent, 0o755)
    user_file = parent / "user.json"
    store = UserStore(user_file, fallback_user="admin", fallback_hash=hash_password(PASSWORD))
    assert store.update_password(PASSWORD, NEW_PASSWORD)
    assert stat.S_IMODE(user_file.stat().st_mode) == 0o600
    assert stat.S_IMODE(parent.stat().st_mode) == 0o755


def test_session_manager_roundtrip_and_rejects_tampering():
    manager = SessionManager(SESSION_SECRET)
    token = manager.create("admin")
    assert manager.load(token) == "admin"
    index = len(token) - 5
    tampered = token[:index] + ("a" if token[index] != "a" else "b") + token[index + 1 :]
    assert tampered != token
    assert manager.load(tampered) is None
    assert SessionManager("other-secret").load(token) is None
    assert manager.load("") is None
    assert manager.load(None) is None
    assert SessionManager(SESSION_SECRET, max_age_s=-1).load(token) is None


def test_rate_limiter_blocks_after_max_attempts():
    limiter = LoginRateLimiter(max_attempts=5, window_s=900)
    assert limiter.allow("1.2.3.4")
    for _ in range(5):
        limiter.record_failure("1.2.3.4")
    assert not limiter.allow("1.2.3.4")
    assert limiter.allow("5.6.7.8")
    limiter.record_success("1.2.3.4")
    assert limiter.allow("1.2.3.4")


def test_csrf_token_derivation():
    manager = SessionManager(SESSION_SECRET)
    token = manager.create("admin")
    token_value = csrf_token(token)
    assert len(token_value) == 64
    assert token_value == csrf_token(token)
    assert verify_csrf(token, token_value)
    assert not verify_csrf(token, "0" * 64)
    assert not verify_csrf(token, "")
    assert not verify_csrf(None, token_value)
    assert not verify_csrf(token, None)
