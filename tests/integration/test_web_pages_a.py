"""Integration tests for the web overview, strategy and risk pages."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import httpx
import pytest
from sqlalchemy import select

from gridbot.config import Settings
from gridbot.db.defaults import DEFAULT_GRID_PARAMS, DEFAULT_SYMBOL
from gridbot.db.models import (
    Balance,
    Command,
    EngineStatus,
    FeeSnapshot,
    Fill,
    IntentRow,
    Order,
    PositionState,
    Reservation,
    RiskLimitsRow,
    StrategyConfig,
    StrategyRun,
    SystemLog,
)
from gridbot.security import hash_password
from gridbot.web.app import create_app
from gridbot.web.auth import SESSION_COOKIE, csrf_token

PASSWORD = "pw123456"
SESSION_SECRET = "test-secret"


def _make_settings(tmp_path: Path) -> Settings:
    return Settings(
        _env_file=None,
        user_file=tmp_path / "user.json",
        web_user="admin",
        web_password_hash=hash_password(PASSWORD),
        session_secret=SESSION_SECRET,
        cookie_secure=False,
    )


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


async def _seed(session_factory, *, run_status: str = "running") -> None:
    now = datetime.now(UTC)
    async with session_factory() as session:
        session.add_all(
            [
                EngineStatus(
                    id=1,
                    heartbeat_at=now,
                    mode="paper",
                    ws_public_state="connected",
                    ws_private_state="connected",
                    reconcile_state="ok",
                    active_run_id="run-1",
                    version="test",
                    last_price=Decimal("1.0008"),
                    last_bid=Decimal("1.0007"),
                    last_ask=Decimal("1.0009"),
                    last_price_at=now,
                ),
                RiskLimitsRow(
                    symbol=DEFAULT_SYMBOL,
                    per_order_cap=Decimal("30"),
                    exposure_cap=Decimal("100"),
                    buy_cumulative_cap=Decimal("300"),
                    window_hours=24,
                ),
                StrategyConfig(
                    strategy_type="grid",
                    symbol=DEFAULT_SYMBOL,
                    params_json=DEFAULT_GRID_PARAMS,
                ),
                StrategyRun(
                    id="run-1",
                    strategy_type="grid",
                    symbol=DEFAULT_SYMBOL,
                    mode="paper",
                    params_json=DEFAULT_GRID_PARAMS,
                    status=run_status,
                    created_at=now,
                    started_at=now,
                ),
                Balance(mode="paper", asset="USDT", available=Decimal("100"), frozen=Decimal("0")),
                Balance(mode="paper", asset="USDGO", available=Decimal("30"), frozen=Decimal("0")),
                PositionState(
                    mode="paper",
                    symbol=DEFAULT_SYMBOL,
                    robot_qty=Decimal("30"),
                    robot_cost=Decimal("30"),
                ),
            ]
        )
        await session.flush()
        session.add_all(
            [
                Order(
                    id="ord-buy-active",
                    run_id="run-1",
                    mode="paper",
                    client_oid="client-active",
                    symbol=DEFAULT_SYMBOL,
                    side="buy",
                    order_type="limit",
                    price=Decimal("1.0007"),
                    quantity=Decimal("24.98"),
                    quote_amount=Decimal("25"),
                    filled_qty=Decimal("0"),
                    fee=Decimal("0"),
                    fee_currency="USDT",
                    status="open",
                    purpose="grid_buy:1.0007",
                    grid_level_price=Decimal("1.0007"),
                    created_at=now,
                ),
                Order(
                    id="ord-buy-filled",
                    run_id="run-1",
                    mode="paper",
                    client_oid="client-filled",
                    symbol=DEFAULT_SYMBOL,
                    side="buy",
                    order_type="limit",
                    price=Decimal("1.0005"),
                    quantity=Decimal("14.99"),
                    quote_amount=Decimal("15"),
                    filled_qty=Decimal("14.99"),
                    avg_fill_price=Decimal("1.0005"),
                    fee=Decimal("0"),
                    fee_currency="USDT",
                    status="filled",
                    purpose="grid_buy:1.0005",
                    grid_level_price=Decimal("1.0005"),
                    created_at=now,
                    terminal_at=now,
                ),
            ]
        )
        await session.flush()
        session.add_all(
            [
                Reservation(
                    id="res-1",
                    order_id="ord-buy-active",
                    mode="paper",
                    amount=Decimal("25"),
                    consumed_amount=Decimal("0"),
                    state="active",
                    created_at=now,
                ),
                Fill(
                    id="fill-1",
                    order_id="ord-buy-filled",
                    mode="paper",
                    side="buy",
                    exchange_trade_id="trade-1",
                    price=Decimal("1.0005"),
                    quantity=Decimal("14.99"),
                    quote_amount=Decimal("15"),
                    fee=Decimal("0"),
                    fee_currency="USDT",
                    filled_at=now,
                ),
                FeeSnapshot(
                    mode="paper",
                    symbol=DEFAULT_SYMBOL,
                    maker=Decimal("0.001"),
                    taker=Decimal("0.001"),
                    source="test",
                    fetched_at=now,
                ),
                IntentRow(
                    id="intent-1",
                    run_id="run-1",
                    kind="entry",
                    symbol=DEFAULT_SYMBOL,
                    side="buy",
                    order_type="limit",
                    quote_amount=Decimal("50"),
                    price=Decimal("1.0007"),
                    status="rejected",
                    reject_code="per_order_cap",
                    reject_detail="超过单笔上限",
                    created_at=now,
                ),
                SystemLog(
                    ts=now,
                    level="INFO",
                    source="audit",
                    message="test_audit_event",
                ),
            ]
        )
        await session.commit()


async def test_htmx_config_swaps_400_and_422_error_fragments(authed_client):
    response = await authed_client.get("/")
    assert response.status_code == 200
    assert 'name="htmx-config"' in response.text
    assert '"code":"400","swap":true' in response.text
    assert '"code":"422","swap":true' in response.text


def test_fmt_dt_converts_utc_to_display_timezone(app):
    fmt_dt = app.state.templates.env.globals["fmt_dt"]
    assert fmt_dt(datetime(2026, 12, 29, 3, 57, 17, tzinfo=UTC)) == "2026-12-29 11:57:17"
    assert fmt_dt(datetime(2026, 12, 29, 3, 57, 17)) == "2026-12-29 11:57:17"
    assert (
        fmt_dt(datetime(2026, 12, 29, 3, 57, 17, tzinfo=UTC), "%m-%d %H:%M:%S") == "12-29 11:57:17"
    )
    assert fmt_dt(None) == "—"


async def test_authenticated_pages_declare_favicon(authed_client):
    response = await authed_client.get("/")
    assert response.status_code == 200
    assert 'rel="icon"' in response.text


async def test_overview_renders_status_balances_risk_market(authed_client, session_factory):
    await _seed(session_factory)
    response = await authed_client.get("/")
    assert response.status_code == 200
    html = response.text
    assert "USDGO/USDT" in html
    assert "100" in html
    assert "运行中" in html
    assert "engine" in html.lower()
    assert "1.0008" in html
    assert "模式：paper" in html
    assert "run-1" in html
    assert "connected" in html
    assert "55" in html


async def test_overview_partial_returns_fragment(authed_client, session_factory):
    await _seed(session_factory)
    response = await authed_client.get("/partials/overview")
    assert response.status_code == 200
    assert "USDGO/USDT" in response.text
    assert "1.0008" in response.text
    assert "<html" not in response.text.lower()


async def test_overview_page_polls_partial(authed_client, session_factory):
    await _seed(session_factory)
    response = await authed_client.get("/")
    assert 'hx-get="/partials/overview"' in response.text
    assert 'hx-trigger="every 2s"' in response.text


async def test_start_button_enqueues_command_and_shows_pending(authed_client, session_factory):
    response = await authed_client.post("/strategy/start", data={"csrf_token": csrf(authed_client)})
    assert response.status_code == 200
    assert "待执行" in response.text
    assert 'hx-get="/commands/' in response.text
    assert 'hx-trigger="every 1s"' in response.text
    async with session_factory() as session:
        rows = (
            (await session.execute(select(Command).where(Command.type == "start_strategy")))
            .scalars()
            .all()
        )
    assert len(rows) == 1
    assert rows[0].status == "pending"
    assert rows[0].payload_json == {}


async def test_strategy_form_only_editable_when_stopped(authed_client, session_factory):
    await _seed(session_factory, run_status="running")
    running = await authed_client.get("/strategy")
    assert running.status_code == 200
    assert "运行中" in running.text
    assert "disabled" in running.text
    assert "1.0007" in running.text

    response = await authed_client.post(
        "/strategy/config",
        data={
            "csrf_token": csrf(authed_client),
            "params_json": json.dumps(DEFAULT_GRID_PARAMS),
        },
    )
    assert response.status_code == 200
    assert "待执行" in response.text

    async with session_factory() as session:
        run = await session.get(StrategyRun, "run-1")
        assert run is not None
        run.status = "stopped"
        await session.commit()

    stopped = await authed_client.get("/strategy")
    assert stopped.status_code == 200
    assert "已停止" in stopped.text
    assert "disabled" not in stopped.text


async def test_invalid_strategy_config_returns_error_fragment(authed_client):
    response = await authed_client.post(
        "/strategy/config",
        data={"csrf_token": csrf(authed_client), "params_json": "not-json"},
    )
    assert response.status_code == 422
    assert "error" in response.text.lower()


async def test_strategy_action_forms_enqueue_commands(authed_client, session_factory):
    await _seed(session_factory)
    token = csrf(authed_client)
    for path, command_type in (
        ("/strategy/pause", "pause_strategy"),
        ("/strategy/stop", "stop_strategy"),
        ("/strategy/ack-guard", "ack_guard"),
    ):
        response = await authed_client.post(path, data={"csrf_token": token})
        assert response.status_code == 200
        assert "待执行" in response.text
    async with session_factory() as session:
        rows = (await session.execute(select(Command))).scalars().all()
    assert {row.type for row in rows} == {"pause_strategy", "stop_strategy", "ack_guard"}


async def test_risk_limits_and_emergency_and_mode_enqueue_commands(authed_client, session_factory):
    await _seed(session_factory)
    token = csrf(authed_client)
    limits = await authed_client.post(
        "/risk/limits",
        data={
            "csrf_token": token,
            "pair": "USDGO-USDT",
            "per_order_cap": "30",
            "exposure_cap": "100",
            "buy_cumulative_cap": "300",
            "window_hours": "24",
        },
    )
    assert limits.status_code == 200
    assert "待执行" in limits.text
    emergency = await authed_client.post("/risk/emergency-stop", data={"csrf_token": token})
    assert emergency.status_code == 200
    assert "待执行" in emergency.text
    mode = await authed_client.post("/risk/mode", data={"csrf_token": token, "mode": "paper"})
    # The seeded pair still has a running run and an open order, so the
    # synchronous pre-check blocks the mode switch and names the pair.
    assert mode.status_code == 422
    assert "USDGO/USDT" in mode.text
    async with session_factory() as session:
        rows = (await session.execute(select(Command))).scalars().all()
    by_type = {row.type: row for row in rows}
    assert set(by_type) == {"update_limits", "emergency_stop"}
    assert by_type["update_limits"].payload_json == {
        "symbol": "USDGO/USDT",
        "per_order_cap": "30",
        "exposure_cap": "100",
        "buy_cumulative_cap": "300",
        "window_hours": 24,
    }
    assert by_type["emergency_stop"].payload_json == {}


async def test_mode_switch_precheck_blocks_working_and_enqueues_when_idle(
    authed_client, session_factory
):
    await _seed(session_factory, run_status="stopped")
    async with session_factory() as session:
        rows = (await session.execute(select(Order))).scalars().all()
        for order in rows:
            if order.status == "open":
                order.status = "canceled"
        await session.commit()
    token = csrf(authed_client)
    ok = await authed_client.post("/risk/mode", data={"csrf_token": token, "mode": "live"})
    assert ok.status_code == 200
    assert "待执行" in ok.text
    async with session_factory() as session:
        rows = (
            (await session.execute(select(Command).where(Command.type == "switch_mode")))
            .scalars()
            .all()
        )
    assert len(rows) == 1
    assert rows[0].payload_json == {"mode": "live"}


@pytest.mark.parametrize(
    ("path", "data"),
    [
        (
            "/risk/limits",
            {
                "per_order_cap": "abc",
                "exposure_cap": "100",
                "buy_cumulative_cap": "300",
                "window_hours": "24",
            },
        ),
        (
            "/risk/limits",
            {
                "per_order_cap": "30",
                "exposure_cap": "100",
                "buy_cumulative_cap": "300",
                "window_hours": "0",
            },
        ),
        ("/risk/mode", {"mode": "bogus"}),
    ],
)
async def test_risk_validation_errors_return_422(authed_client, path, data):
    response = await authed_client.post(path, data={"csrf_token": csrf(authed_client), **data})
    assert response.status_code == 422
    assert "error" in response.text.lower()


async def test_post_without_csrf_returns_error_fragment(authed_client):
    response = await authed_client.post("/strategy/start")
    assert response.status_code == 400
    assert "CSRF" in response.text


async def test_risk_page_shows_usage_rejects_and_audit(authed_client, session_factory):
    await _seed(session_factory)
    response = await authed_client.get("/risk")
    assert response.status_code == 200
    html = response.text
    assert "55" in html
    assert "40" in html
    assert "per_order_cap" in html
    assert "test_audit_event" in html
    assert "emergency-stop" in html
    assert "onclick" in html


async def test_risk_partial_returns_fragment(authed_client, session_factory):
    await _seed(session_factory)
    response = await authed_client.get("/partials/risk")
    assert response.status_code == 200
    assert "55" in response.text
    assert "<html" not in response.text.lower()


async def test_command_status_partial_renders_result(authed_client, session_factory):
    now = datetime.now(UTC)
    async with session_factory() as session:
        session.add_all(
            [
                Command(
                    id="cmd-done",
                    type="start_strategy",
                    status="done",
                    payload_json={},
                    result_json={"run_id": "abc123"},
                    created_at=now,
                    started_at=now,
                    finished_at=now,
                ),
                Command(
                    id="cmd-fail",
                    type="update_limits",
                    status="failed",
                    payload_json={},
                    error="strategy_not_stopped",
                    created_at=now,
                    started_at=now,
                    finished_at=now,
                ),
                Command(
                    id="cmd-pending",
                    type="stop_strategy",
                    status="pending",
                    payload_json={},
                    created_at=now,
                ),
            ]
        )
        await session.commit()

    done = await authed_client.get("/commands/cmd-done")
    assert done.status_code == 200
    assert "已执行" in done.text
    assert "abc123" in done.text
    assert 'hx-get="/commands/cmd-done"' not in done.text

    failed = await authed_client.get("/commands/cmd-fail")
    assert failed.status_code == 200
    assert "失败" in failed.text
    assert "strategy_not_stopped" in failed.text

    pending = await authed_client.get("/commands/cmd-pending")
    assert pending.status_code == 200
    assert "待执行" in pending.text
    assert 'hx-get="/commands/cmd-pending"' in pending.text
    assert 'hx-trigger="every 1s"' in pending.text

    missing = await authed_client.get("/commands/nope")
    assert missing.status_code == 404


async def test_risk_page_explains_mode_switch_preconditions(authed_client, session_factory):
    await _seed(session_factory)
    response = await authed_client.get("/risk")
    assert response.status_code == 200
    assert "切换前请先在策略页停止策略并撤销全部挂单" in response.text
    assert "设置页保存实盘 API 凭据" in response.text


async def test_failed_switch_mode_shows_friendly_error(authed_client, session_factory):
    await _seed(session_factory)
    async with session_factory() as session:
        session.add(
            Command(
                id="cmd-switch-failed",
                type="switch_mode",
                payload_json={"mode": "live"},
                status="failed",
                error="working_state_exists",
            )
        )
        await session.commit()
    response = await authed_client.get("/commands/cmd-switch-failed")
    assert response.status_code == 200
    assert "当前仍有运行中的策略或未撤销的挂单" in response.text
    assert "working_state_exists" in response.text
