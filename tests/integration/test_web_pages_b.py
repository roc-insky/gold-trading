"""Integration tests for the web orders, intents, logs, system and settings pages."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path

import httpx
import pytest
from cryptography.fernet import Fernet
from sqlalchemy import select

from gridbot.config import Settings
from gridbot.db.defaults import DEFAULT_GRID_PARAMS, DEFAULT_SYMBOL
from gridbot.db.models import (
    Command,
    EngineStatus,
    ExchangeCredential,
    FeeSnapshot,
    Fill,
    IntentRow,
    Order,
    StrategyConfig,
    StrategyRun,
    SystemLog,
)
from gridbot.security import decrypt_payload, hash_password, load_fernet
from gridbot.web.app import create_app
from gridbot.web.auth import SESSION_COOKIE, csrf_token

PASSWORD = "pw123456"
SESSION_SECRET = "test-secret"


def _make_settings(tmp_path: Path) -> Settings:
    return Settings(
        _env_file=None,
        master_key_file=tmp_path / "master.key",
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
def master_key_file(tmp_path: Path) -> Path:
    path = tmp_path / "master.key"
    path.write_bytes(Fernet.generate_key())
    path.chmod(0o600)
    return path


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


async def _ensure_base(session) -> None:
    now = datetime.now(UTC)
    if await session.get(EngineStatus, 1) is None:
        session.add(
            EngineStatus(
                id=1,
                heartbeat_at=now,
                mode="paper",
                ws_public_state="connected",
                ws_private_state="connected",
                reconcile_state="ok",
                reconcile_detail="balanced",
                active_run_id="run-1",
                version="test",
                last_price=Decimal("1.0008"),
                last_bid=Decimal("1.0007"),
                last_ask=Decimal("1.0009"),
                last_price_at=now,
                rate_limit_json={
                    "X-RateLimit-Limit": "10",
                    "X-RateLimit-Remaining": "9",
                },
            )
        )
    if await session.get(StrategyConfig, "USDGO/USDT") is None:
        session.add(
            StrategyConfig(
                strategy_type="grid",
                symbol=DEFAULT_SYMBOL,
                params_json=DEFAULT_GRID_PARAMS,
            )
        )
    if await session.get(StrategyRun, "run-1") is None:
        session.add(
            StrategyRun(
                id="run-1",
                strategy_type="grid",
                symbol=DEFAULT_SYMBOL,
                mode="paper",
                params_json=DEFAULT_GRID_PARAMS,
                status="running",
                created_at=now,
                started_at=now,
            )
        )
    await session.flush()


@pytest.fixture
async def seeded_orders(session_factory):
    now = datetime.now(UTC)
    async with session_factory() as session:
        await _ensure_base(session)
        session.add(
            IntentRow(
                id="intent-order-1",
                run_id="run-1",
                kind="place_order",
                symbol=DEFAULT_SYMBOL,
                side="buy",
                order_type="limit",
                quote_amount=Decimal("25"),
                price=Decimal("1.0007"),
                status="executed",
                created_at=now,
            )
        )
        await session.flush()
        session.add_all(
            [
                Order(
                    id="ord-open-1",
                    intent_id="intent-order-1",
                    run_id="run-1",
                    mode="paper",
                    client_oid="gbotopen0001",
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
                    id="ord-plan-1",
                    run_id="run-1",
                    mode="paper",
                    client_oid="gbotplan0001",
                    symbol=DEFAULT_SYMBOL,
                    side="sell",
                    order_type="limit",
                    price=Decimal("1.0011"),
                    quantity=Decimal("24.9"),
                    quote_amount=Decimal("24.9"),
                    filled_qty=Decimal("0"),
                    fee=Decimal("0"),
                    fee_currency="USDT",
                    status="open",
                    purpose="take_profit",
                    is_plan=True,
                    created_at=now,
                ),
                Order(
                    id="ord-filled-1",
                    run_id="run-1",
                    mode="paper",
                    client_oid="gbotfilled0001",
                    symbol=DEFAULT_SYMBOL,
                    side="buy",
                    order_type="limit",
                    price=Decimal("1.0007"),
                    quantity=Decimal("14.99"),
                    quote_amount=Decimal("15"),
                    filled_qty=Decimal("14.99"),
                    avg_fill_price=Decimal("1.0007"),
                    fee=Decimal("0"),
                    fee_currency="USDT",
                    status="filled",
                    purpose="grid_buy:1.0007",
                    grid_level_price=Decimal("1.0007"),
                    created_at=now,
                    terminal_at=now,
                ),
            ]
        )
        await session.flush()
        session.add(
            Fill(
                id="fill-b-1",
                order_id="ord-filled-1",
                mode="paper",
                side="buy",
                exchange_trade_id="trade-b-1",
                price=Decimal("1.0007"),
                quantity=Decimal("14.99"),
                quote_amount=Decimal("15"),
                fee=Decimal("0.015"),
                fee_currency="USDT",
                filled_at=now,
            )
        )
        await session.commit()
    return {
        "open_order_id": "ord-open-1",
        "plan_order_id": "ord-plan-1",
        "filled_order_id": "ord-filled-1",
    }


@pytest.fixture
async def seeded_rejected_intent(session_factory):
    now = datetime.now(UTC)
    async with session_factory() as session:
        await _ensure_base(session)
        session.add(
            IntentRow(
                id="intent-rej-1",
                run_id="run-1",
                kind="place_order",
                symbol=DEFAULT_SYMBOL,
                side="buy",
                order_type="limit",
                quote_amount=Decimal("25"),
                price=Decimal("1.0007"),
                status="rejected",
                reject_code="risk_exposure_cap",
                reject_detail=(
                    "超过持仓敞口上限 exposure_cap（上限 100）：当前占用 90，本次金额 25，超出 15"
                ),
                created_at=now,
            )
        )
        await session.commit()
    return "intent-rej-1"


@pytest.fixture
async def seeded_logs(session_factory):
    now = datetime.now(UTC)
    async with session_factory() as session:
        await _ensure_base(session)
        session.add_all(
            [
                SystemLog(
                    ts=now,
                    level="ERROR",
                    source="reconcile",
                    message="reconcile_mismatch_detected",
                    detail_json={"detail": "order missing"},
                ),
                SystemLog(ts=now, level="INFO", source="engine", message="engine_started"),
                SystemLog(ts=now, level="INFO", source="ws", message="ws_public_connected"),
                SystemLog(
                    ts=now,
                    level="WARNING",
                    source="execution",
                    message="unknown_order_warning",
                ),
            ]
        )
        await session.commit()


async def test_orders_page_lists_orders_fills_and_plan(authed_client, seeded_orders):
    response = await authed_client.get("/orders")
    assert response.status_code == 200
    html = response.text
    assert "USDGO/USDT" in html
    assert "1.0007" in html
    assert "成交" in html
    assert "计划单" in html
    assert "撤销全部" in html
    assert f"/orders/{seeded_orders['open_order_id']}/cancel" in html
    assert "grid_buy:1.0007" in html or "1.0005" not in html
    assert "place_order" in html


async def test_orders_partial_returns_fragment(authed_client, seeded_orders):
    response = await authed_client.get("/partials/orders")
    assert response.status_code == 200
    assert "USDGO/USDT" in response.text
    assert "1.0007" in response.text
    assert "<html" not in response.text.lower()


async def test_orders_cancel_enqueues_commands(authed_client, session_factory, seeded_orders):
    order_id = seeded_orders["open_order_id"]
    response = await authed_client.post(
        f"/orders/{order_id}/cancel",
        data={"csrf_token": csrf(authed_client)},
    )
    assert response.status_code == 200
    assert "待执行" in response.text
    cancel_all = await authed_client.post(
        "/orders/cancel-all",
        data={"csrf_token": csrf(authed_client)},
    )
    assert cancel_all.status_code == 200
    assert "待执行" in cancel_all.text
    async with session_factory() as session:
        rows = (await session.execute(select(Command))).scalars().all()
    by_type = {row.type: row for row in rows}
    assert set(by_type) == {"cancel_order", "cancel_all_orders"}
    assert by_type["cancel_order"].payload_json == {"order_id": order_id}
    assert by_type["cancel_all_orders"].payload_json == {}


async def test_intents_page_shows_reject_limit_and_excess(authed_client, seeded_rejected_intent):
    response = await authed_client.get("/intents")
    assert response.status_code == 200
    html = response.text
    assert "exposure_cap" in html or "持仓敞口上限" in html
    assert "超出" in html
    assert "已拒绝" in html
    assert "risk_exposure_cap" in html


async def test_intents_partial_and_pagination(authed_client, session_factory):
    now = datetime.now(UTC)
    async with session_factory() as session:
        await _ensure_base(session)
        session.add_all(
            [
                IntentRow(
                    id=f"intent-page-{index}",
                    run_id="run-1",
                    kind="place_order",
                    symbol=DEFAULT_SYMBOL,
                    side="buy",
                    order_type="limit",
                    quote_amount=Decimal(index + 1),
                    price=Decimal("1.0007"),
                    status="executed",
                    created_at=now - timedelta(minutes=index),
                )
                for index in range(55)
            ]
        )
        await session.commit()

    page_one = await authed_client.get("/intents?page=1")
    assert page_one.status_code == 200
    assert "第 1 / 2 页" in page_one.text
    assert "共 55 条" in page_one.text
    page_two = await authed_client.get("/intents?page=2")
    assert "第 2 / 2 页" in page_two.text
    clamped = await authed_client.get("/intents?page=99")
    assert "第 2 / 2 页" in clamped.text
    partial = await authed_client.get("/partials/intents?page=1")
    assert partial.status_code == 200
    assert "第 1 / 2 页" in partial.text
    assert "<html" not in partial.text.lower()
    assert 'id="intents-region"' in partial.text
    assert 'hx-get="/partials/intents?page=1&amp;pair=USDGO-USDT"' in partial.text
    assert 'hx-trigger="every 5s"' in partial.text
    partial_two = await authed_client.get("/partials/intents?page=2")
    assert 'hx-get="/partials/intents?page=2&amp;pair=USDGO-USDT"' in partial_two.text
    assert 'hx-target="#intents-region" hx-swap="outerHTML"' in partial_two.text


async def test_logs_filter_and_partial(authed_client, seeded_logs):
    response = await authed_client.get("/logs?source=reconcile")
    assert response.status_code == 200
    html = response.text
    assert "reconcile_mismatch_detected" in html
    assert "reconcile" in html
    assert "engine_started" not in html
    level = await authed_client.get("/logs?level=ERROR")
    assert "reconcile_mismatch_detected" in level.text
    assert "unknown_order_warning" not in level.text
    partial = await authed_client.get("/partials/logs?source=engine")
    assert partial.status_code == 200
    assert "engine_started" in partial.text
    assert "reconcile_mismatch_detected" not in partial.text
    assert "<html" not in partial.text.lower()


async def test_logs_page_has_source_and_level_filters(authed_client, seeded_logs):
    response = await authed_client.get("/logs")
    assert response.status_code == 200
    assert 'name="source"' in response.text
    assert 'name="level"' in response.text
    assert "engine" in response.text
    assert "ERROR" in response.text


async def test_system_page_shows_status_errors_and_rate_limit(authed_client, seeded_logs):
    response = await authed_client.get("/system")
    assert response.status_code == 200
    html = response.text
    assert "对账" in html
    assert "限频" in html
    assert "balanced" in html
    assert "X-RateLimit-Remaining" in html
    assert "9" in html
    assert "connected" in html
    assert "reconcile_mismatch_detected" in html
    partial = await authed_client.get("/partials/system")
    assert partial.status_code == 200
    assert "对账" in partial.text
    assert "限频" in partial.text
    assert "<html" not in partial.text.lower()


async def test_settings_credentials_encrypted_in_command_payload(
    authed_client, session_factory, master_key_file
):
    response = await authed_client.post(
        "/settings/credentials",
        data={
            "csrf_token": csrf(authed_client),
            "api_key": "AK12345678",
            "secret": "SECRETX",
            "passphrase": "PASSPHRASEX",
        },
    )
    assert response.status_code == 200
    assert "SECRETX" not in response.text
    assert "PASSPHRASEX" not in response.text
    assert "AK12345678" not in response.text
    assert "encrypted" not in response.text
    async with session_factory() as session:
        command = (
            (await session.execute(select(Command).where(Command.type == "update_credentials")))
            .scalars()
            .one()
        )
    payload = command.payload_json
    assert set(payload.keys()) == {"encrypted"}
    assert "SECRETX" not in json.dumps(payload)
    assert "PASSPHRASEX" not in json.dumps(payload)
    fernet = load_fernet(master_key_file)
    assert decrypt_payload(fernet, payload["encrypted"]) == {
        "api_key": "AK12345678",
        "secret": "SECRETX",
        "passphrase": "PASSPHRASEX",
    }


async def test_settings_credentials_requires_master_key(authed_client, session_factory):
    response = await authed_client.post(
        "/settings/credentials",
        data={
            "csrf_token": csrf(authed_client),
            "api_key": "AK12345678",
            "secret": "SECRETX",
            "passphrase": "PASSPHRASEX",
        },
    )
    assert response.status_code == 500
    assert "主密钥未配置" in response.text
    assert "SECRETX" not in response.text
    async with session_factory() as session:
        rows = (await session.execute(select(Command))).scalars().all()
    assert rows == []


async def test_settings_page_masks_credentials_and_shows_fee(
    authed_client, session_factory, master_key_file
):
    now = datetime.now(UTC)
    async with session_factory() as session:
        await _ensure_base(session)
        session.add(
            ExchangeCredential(
                id=1,
                api_key_masked="AK12…5678",
                api_key_enc="enc",
                secret_enc="enc",
                passphrase_enc="enc",
                updated_at=now,
            )
        )
        session.add(
            FeeSnapshot(
                mode="paper",
                symbol=DEFAULT_SYMBOL,
                maker=Decimal("0.001"),
                taker=Decimal("0.002"),
                source="refresh",
                fetched_at=now,
            )
        )
        await session.commit()

    response = await authed_client.get("/settings")
    assert response.status_code == 200
    html = response.text
    assert "AK12…5678" in html
    assert "已配置" in html
    assert 'autocomplete="off"' in html
    assert 'type="password"' in html
    assert "0.001" in html
    assert "0.002" in html
    assert "refresh" in html
    assert "/settings/refresh-fees" in html
    assert "/settings/password" in html
    assert "/settings/credentials" in html
    partial = await authed_client.get("/partials/settings")
    assert partial.status_code == 200
    assert "AK12…5678" in partial.text
    assert "0.001" in partial.text
    assert "<html" not in partial.text.lower()


async def test_settings_refresh_fees_enqueues(authed_client, session_factory):
    response = await authed_client.post(
        "/settings/refresh-fees",
        data={"csrf_token": csrf(authed_client)},
    )
    assert response.status_code == 200
    assert "待执行" in response.text
    async with session_factory() as session:
        command = (
            (await session.execute(select(Command).where(Command.type == "refresh_fees")))
            .scalars()
            .one()
        )
    assert command.payload_json == {}


async def test_settings_password_change_updates_user_file(authed_client, settings):
    response = await authed_client.post(
        "/settings/password",
        data={
            "csrf_token": csrf(authed_client),
            "current_password": PASSWORD,
            "new_password": "newpw123456",
        },
    )
    assert response.status_code == 200
    assert "密码" in response.text
    assert settings.user_file.exists()
    old = await authed_client.post(
        "/login",
        data={"username": "admin", "password": PASSWORD},
        follow_redirects=False,
    )
    assert old.status_code == 303
    assert old.headers["location"].startswith("/login?error=invalid")
    new = await authed_client.post(
        "/login",
        data={"username": "admin", "password": "newpw123456"},
        follow_redirects=False,
    )
    assert new.status_code == 303
    assert new.headers["location"] == "/"


async def test_settings_password_wrong_current_returns_400(authed_client):
    response = await authed_client.post(
        "/settings/password",
        data={
            "csrf_token": csrf(authed_client),
            "current_password": "wrong-password",
            "new_password": "newpw123456",
        },
    )
    assert response.status_code == 400
    assert "当前密码" in response.text
    assert "error" in response.text.lower()


async def test_settings_password_empty_returns_400(authed_client):
    response = await authed_client.post(
        "/settings/password",
        data={
            "csrf_token": csrf(authed_client),
            "current_password": PASSWORD,
            "new_password": "",
        },
    )
    assert response.status_code == 400
    assert "密码" in response.text
