"""Integration tests for the per-pair web pages, pair list and scoped commands."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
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
    Fill,
    Order,
    PairStatus,
    PositionState,
    Reservation,
    RiskLimitsRow,
    StrategyConfig,
    StrategyRun,
)
from gridbot.risk import RiskManager
from gridbot.security import hash_password
from gridbot.web.app import create_app
from gridbot.web.auth import SESSION_COOKIE, csrf_token
from gridbot.web.queries import _usage, get_limits

D = Decimal
PASSWORD = "pw123456"
SESSION_SECRET = "test-secret"
BTC = "BTC/USDT"
BTC_PARAMS = {
    "buy_levels": [
        {"price": "59900", "quote_amount": "50"},
        {"price": "59800", "quote_amount": "50"},
        {"price": "59700", "quote_amount": "50"},
        {"price": "59600", "quote_amount": "50"},
    ],
    "profit_ticks": 2,
    "guard_low": "50000",
    "guard_high": "70000",
    "rearm": True,
}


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
async def authed_client(app):
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        response = await client.post(
            "/login",
            data={"username": "admin", "password": PASSWORD},
            follow_redirects=False,
        )
        assert response.status_code == 303
        yield client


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
                    active_run_id="run-usdgo",
                    version="test",
                ),
                StrategyConfig(
                    symbol=DEFAULT_SYMBOL,
                    strategy_type="grid",
                    params_json=DEFAULT_GRID_PARAMS,
                    created_at=now - timedelta(minutes=1),
                ),
                StrategyConfig(
                    symbol=BTC,
                    strategy_type="grid",
                    params_json=BTC_PARAMS,
                    created_at=now,
                ),
                RiskLimitsRow(
                    symbol=DEFAULT_SYMBOL,
                    per_order_cap=D("30"),
                    exposure_cap=D("100"),
                    buy_cumulative_cap=D("300"),
                    window_hours=24,
                ),
                RiskLimitsRow(
                    symbol=BTC,
                    per_order_cap=D("100"),
                    exposure_cap=D("500"),
                    buy_cumulative_cap=D("1000"),
                    window_hours=12,
                ),
                PairStatus(
                    symbol=DEFAULT_SYMBOL,
                    mode="paper",
                    ws_public_state="connected",
                    reconcile_state="ok",
                    last_price=D("1.0008"),
                    last_bid=D("1.0007"),
                    last_ask=D("1.0009"),
                    last_price_at=now,
                ),
                PairStatus(
                    symbol=BTC,
                    mode="paper",
                    ws_public_state="connected",
                    reconcile_state="ok",
                    last_price=D("60000"),
                    last_bid=D("59999"),
                    last_ask=D("60001"),
                    last_price_at=now,
                ),
                StrategyRun(
                    id="run-usdgo",
                    strategy_type="grid",
                    symbol=DEFAULT_SYMBOL,
                    mode="paper",
                    params_json=DEFAULT_GRID_PARAMS,
                    status=run_status,
                    created_at=now,
                    started_at=now,
                ),
                StrategyRun(
                    id="run-btc",
                    strategy_type="grid",
                    symbol=BTC,
                    mode="paper",
                    params_json=BTC_PARAMS,
                    status=run_status,
                    created_at=now,
                    started_at=now,
                ),
                Balance(mode="paper", asset="USDT", available=D("1000"), frozen=D("0")),
                Balance(mode="paper", asset="USDGO", available=D("30"), frozen=D("0")),
                Balance(mode="paper", asset="BTC", available=D("0.001"), frozen=D("0")),
                PositionState(
                    mode="paper",
                    symbol=DEFAULT_SYMBOL,
                    robot_qty=D("30"),
                    robot_cost=D("30"),
                ),
                PositionState(
                    mode="paper",
                    symbol=BTC,
                    robot_qty=D("0"),
                    robot_cost=D("0"),
                ),
            ]
        )
        await session.flush()
        session.add_all(
            [
                Order(
                    id="order-usdgo",
                    run_id="run-usdgo",
                    mode="paper",
                    client_oid="cid-usdgo",
                    symbol=DEFAULT_SYMBOL,
                    side="buy",
                    order_type="limit",
                    price=D("1.0007"),
                    quantity=D("25"),
                    quote_amount=D("25"),
                    status="open",
                    purpose="grid_buy:1.0007",
                ),
                Order(
                    id="order-btc",
                    run_id="run-btc",
                    mode="paper",
                    client_oid="cid-btc",
                    symbol=BTC,
                    side="buy",
                    order_type="limit",
                    price=D("59900"),
                    quantity=D("0.00083472"),
                    quote_amount=D("50"),
                    status="open",
                    purpose="grid_buy:59900",
                ),
            ]
        )
        await session.commit()


async def _commands(session_factory) -> list[Command]:
    async with session_factory() as session:
        return list(
            (await session.execute(select(Command).order_by(Command.created_at, Command.id)))
            .scalars()
            .all()
        )


async def test_pairs_page_lists_configured_pairs(authed_client, session_factory) -> None:
    await _seed(session_factory)
    response = await authed_client.get("/pairs")
    assert response.status_code == 200
    text = response.text
    assert "已配置交易对" in text
    assert "USDGO/USDT" in text
    assert "BTC/USDT" in text
    assert 'href="/pairs/USDGO-USDT"' in text
    assert 'href="/pairs/BTC-USDT"' in text
    assert 'value="grid"' in text
    assert 'value="trend_following"' in text
    assert "趋势跟踪" in text

    partial = await authed_client.get("/partials/pairs")
    assert partial.status_code == 200
    assert "USDGO/USDT" in partial.text
    assert "BTC/USDT" in partial.text


async def test_pairs_page_empty_state(authed_client) -> None:
    response = await authed_client.get("/pairs")
    assert response.status_code == 200
    assert "已配置交易对" in response.text
    assert "还没有配置任何交易对" in response.text


async def test_add_pair_form_validation(authed_client, session_factory) -> None:
    await _seed(session_factory)
    token = csrf(authed_client)

    missing = await authed_client.post("/pairs/add", data={"csrf_token": token})
    assert missing.status_code == 422
    assert "请输入交易对，例如 BTC/USDT" in missing.text

    bad_format = await authed_client.post(
        "/pairs/add", data={"csrf_token": token, "symbol": "BTCUSDT", "strategy_type": "grid"}
    )
    assert bad_format.status_code == 422
    assert "交易对格式应为 BASE/QUOTE，例如 BTC/USDT" in bad_format.text

    unavailable = await authed_client.post(
        "/pairs/add",
        data={"csrf_token": token, "symbol": "ETH/USDT", "strategy_type": "dca"},
    )
    assert unavailable.status_code == 422
    assert "策略类型不可用：dca" in unavailable.text

    existing = await authed_client.post(
        "/pairs/add", data={"csrf_token": token, "symbol": "btc/usdt", "strategy_type": "grid"}
    )
    assert existing.status_code == 422
    assert "交易对 BTC/USDT 已存在" in existing.text
    assert "/pairs/BTC-USDT" in existing.text

    assert await _commands(session_factory) == []


async def test_add_pair_enqueues_normalized_command(authed_client, session_factory) -> None:
    await _seed(session_factory)
    token = csrf(authed_client)
    response = await authed_client.post(
        "/pairs/add",
        data={"csrf_token": token, "symbol": " eth/usdt ", "strategy_type": "grid"},
    )
    assert response.status_code == 200
    assert "待执行" in response.text
    commands = await _commands(session_factory)
    assert len(commands) == 1
    assert commands[0].type == "add_pair"
    assert commands[0].payload_json == {"symbol": "ETH/USDT", "strategy_type": "grid"}
    assert commands[0].status == "pending"


async def test_pair_detail_and_unknown_pair(authed_client, session_factory) -> None:
    await _seed(session_factory)
    detail = await authed_client.get("/pairs/BTC-USDT")
    assert detail.status_code == 200
    assert "交易对详情 · BTC/USDT" in detail.text
    assert "尚未配置" not in detail.text

    partial = await authed_client.get("/partials/pair-detail?pair=BTC-USDT")
    assert partial.status_code == 200
    assert "BTC/USDT" in partial.text

    missing = await authed_client.get("/pairs/ETH-USDT")
    assert missing.status_code == 404
    assert "交易对不存在" in missing.text
    assert "/pairs" in missing.text

    bad = await authed_client.get("/pairs/not-a-pair!")
    assert bad.status_code == 404
    assert "交易对不存在" in bad.text


async def test_orders_page_is_scoped_to_selected_pair(authed_client, session_factory) -> None:
    await _seed(session_factory)
    btc = await authed_client.get("/orders?pair=BTC-USDT")
    assert btc.status_code == 200
    assert "当前挂单 · BTC/USDT" in btc.text
    assert "grid_buy:59900" in btc.text
    assert "grid_buy:1.0007" not in btc.text

    default = await authed_client.get("/orders")
    assert default.status_code == 200
    assert "当前挂单 · USDGO/USDT" in default.text
    assert "grid_buy:1.0007" in default.text
    assert "grid_buy:59900" not in default.text

    partial = await authed_client.get("/partials/orders?pair=BTC-USDT")
    assert partial.status_code == 200
    assert "grid_buy:59900" in partial.text
    assert "grid_buy:1.0007" not in partial.text

    missing = await authed_client.get("/orders?pair=ETH-USDT")
    assert missing.status_code == 404
    assert "交易对不存在" in missing.text


async def test_risk_page_shows_pair_specific_limits(authed_client, session_factory) -> None:
    await _seed(session_factory)
    btc = await authed_client.get("/risk?pair=BTC-USDT")
    assert btc.status_code == 200
    assert "额度占用 · BTC/USDT" in btc.text
    assert "当前限额 · BTC/USDT" in btc.text
    assert "单笔上限（USDT）</dt><dd>100" in btc.text
    assert "总敞口上限（USDT）</dt><dd>500" in btc.text
    assert "窗口时长</dt><dd>12 小时" in btc.text

    usdgo = await authed_client.get("/risk?pair=USDGO-USDT")
    assert usdgo.status_code == 200
    assert "额度占用 · USDGO/USDT" in usdgo.text
    assert "单笔上限（USDT）</dt><dd>30" in usdgo.text
    assert "窗口时长</dt><dd>24 小时" in usdgo.text


async def test_strategy_page_is_scoped_to_selected_pair(authed_client, session_factory) -> None:
    await _seed(session_factory)
    btc = await authed_client.get("/strategy?pair=BTC-USDT")
    assert btc.status_code == 200
    assert "BTC/USDT" in btc.text
    assert "grid_buy:59900" in btc.text
    assert "grid_buy:1.0007" not in btc.text

    default = await authed_client.get("/strategy")
    assert default.status_code == 200
    assert "USDGO/USDT" in default.text
    assert "grid_buy:1.0007" in default.text
    assert "grid_buy:59900" not in default.text

    missing = await authed_client.get("/strategy?pair=ETH-USDT")
    assert missing.status_code == 404
    assert "交易对不存在" in missing.text


async def test_strategy_commands_carry_selected_pair(authed_client, session_factory) -> None:
    await _seed(session_factory)
    token = csrf(authed_client)

    start = await authed_client.post(
        "/strategy/start", data={"csrf_token": token, "pair": "BTC-USDT"}
    )
    assert start.status_code == 200
    assert "待执行" in start.text

    pause = await authed_client.post(
        "/strategy/pause", data={"csrf_token": token, "pair": "BTC-USDT"}
    )
    assert pause.status_code == 200

    default = await authed_client.post("/strategy/stop", data={"csrf_token": token})
    assert default.status_code == 200

    commands = await _commands(session_factory)
    assert [(c.type, c.payload_json) for c in commands] == [
        ("start_strategy", {"symbol": BTC}),
        ("pause_strategy", {"symbol": BTC}),
        ("stop_strategy", {}),
    ]

    missing = await authed_client.post(
        "/strategy/start", data={"csrf_token": token, "pair": "ETH-USDT"}
    )
    assert missing.status_code == 404
    assert "交易对不存在" in missing.text
    assert len(await _commands(session_factory)) == 3


async def test_config_and_cancel_commands_carry_selected_pair(
    authed_client, session_factory
) -> None:
    await _seed(session_factory)
    token = csrf(authed_client)

    config = await authed_client.post(
        "/strategy/config",
        data={
            "csrf_token": token,
            "pair": "BTC-USDT",
            "params_json": json.dumps(BTC_PARAMS),
        },
    )
    assert config.status_code == 200
    assert "待执行" in config.text

    empty_params = await authed_client.post(
        "/strategy/config",
        data={"csrf_token": token, "pair": "BTC-USDT", "params_json": "{}"},
    )
    assert empty_params.status_code == 422

    cancel_all = await authed_client.post(
        "/orders/cancel-all", data={"csrf_token": token, "pair": "BTC-USDT"}
    )
    assert cancel_all.status_code == 200
    assert "待执行" in cancel_all.text

    cancel_one = await authed_client.post("/orders/order-btc/cancel", data={"csrf_token": token})
    assert cancel_one.status_code == 200

    commands = await _commands(session_factory)
    assert [(c.type, c.payload_json) for c in commands] == [
        ("update_strategy_config", {"params": BTC_PARAMS, "symbol": BTC}),
        ("cancel_all_orders", {"symbol": BTC}),
        ("cancel_order", {"order_id": "order-btc"}),
    ]


TREND = "ETH/USDT"
TREND_PARAMS = {
    "granularity": "1day",
    "entry_window": 20,
    "exit_window": 10,
    "quote_amount": "25",
}


async def test_trend_pair_pages_render_and_save_trend_params(
    authed_client, session_factory
) -> None:
    await _seed(session_factory)
    now = datetime.now(UTC)
    async with session_factory() as session:
        session.add(
            StrategyConfig(
                symbol=TREND,
                strategy_type="trend_following",
                params_json=TREND_PARAMS,
                created_at=now,
            )
        )
        session.add(
            PairStatus(
                symbol=TREND,
                mode="paper",
                last_price=D("2050"),
                last_bid=D("2049.99"),
                last_ask=D("2050.01"),
                last_price_at=now,
                candles_state="stale",
            )
        )
        await session.commit()

    detail = await authed_client.get("/pairs/ETH-USDT")
    assert detail.status_code == 200
    assert "趋势策略参数" in detail.text
    assert "日线" in detail.text
    assert "入场窗口" in detail.text and "20 日" in detail.text
    assert "出场窗口" in detail.text and "10 日" in detail.text
    assert "网格参数" not in detail.text

    page = await authed_client.get("/strategy?pair=ETH-USDT")
    assert page.status_code == 200
    assert 'name="granularity" value="1day"' in page.text
    assert "日线（UTC+8 收盘）" in page.text
    assert 'name="entry_window"' in page.text
    assert 'name="exit_window"' in page.text
    assert 'name="quote_amount"' in page.text
    assert 'name="fast_window"' not in page.text
    assert 'name="slow_window"' not in page.text
    assert 'name="buy_price"' not in page.text
    assert "K 线：延迟（使用上次有效快照）" in page.text

    token = csrf(authed_client)
    updated = {
        "granularity": "1day",
        "entry_window": 5,
        "exit_window": 12,
        "quote_amount": "40",
    }
    response = await authed_client.post(
        "/strategy/config",
        data={
            "csrf_token": token,
            "pair": "ETH-USDT",
            "params_json": json.dumps(updated),
        },
    )
    assert response.status_code == 200
    assert "待执行" in response.text
    commands = await _commands(session_factory)
    assert [(c.type, c.payload_json) for c in commands] == [
        ("update_strategy_config", {"params": updated, "symbol": TREND}),
    ]

    legacy = await authed_client.post(
        "/strategy/config",
        data={
            "csrf_token": token,
            "pair": "ETH-USDT",
            "params_json": json.dumps(
                {
                    "granularity": "5min",
                    "fast_window": 5,
                    "slow_window": 20,
                    "quote_amount": "25",
                }
            ),
        },
    )
    assert legacy.status_code == 422
    assert "已废弃" in legacy.text
    assert len(await _commands(session_factory)) == 1


async def test_legacy_1month_granularity_is_rejected_by_web_config(
    authed_client, session_factory
) -> None:
    await _seed(session_factory)
    now = datetime.now(UTC)
    async with session_factory() as session:
        session.add(
            StrategyConfig(
                symbol=TREND,
                strategy_type="trend_following",
                params_json={**TREND_PARAMS, "granularity": "1month"},
                created_at=now,
            )
        )
        await session.commit()

    page = await authed_client.get("/strategy?pair=ETH-USDT")
    assert page.status_code == 200
    assert 'name="granularity" value="1day"' in page.text
    assert 'value="1month"' not in page.text

    token = csrf(authed_client)
    response = await authed_client.post(
        "/strategy/config",
        data={
            "csrf_token": token,
            "pair": "ETH-USDT",
            "params_json": json.dumps({**TREND_PARAMS, "granularity": "1month"}),
        },
    )
    assert response.status_code == 422
    assert "只支持日线" in response.text
    assert await _commands(session_factory) == []


async def test_trend_page_shows_candle_states_and_pending_configuration(
    authed_client, session_factory
) -> None:
    await _seed(session_factory)
    now = datetime.now(UTC)

    async def set_trend(*, params: dict | None, candles_state: str) -> None:
        async with session_factory() as session:
            config = await session.get(StrategyConfig, TREND)
            if config is None:
                config = StrategyConfig(
                    symbol=TREND,
                    strategy_type="trend_following",
                    params_json=params,
                    created_at=now,
                    updated_at=now,
                )
                session.add(config)
            else:
                config.params_json = params
            status_row = await session.get(PairStatus, TREND)
            if status_row is None:
                status_row = PairStatus(symbol=TREND, mode="paper")
                session.add(status_row)
            status_row.candles_state = candles_state
            await session.commit()

    # Unconfigured trend pair: pending hint and disabled start button.
    await set_trend(params=None, candles_state="unknown")
    pending = await authed_client.get("/strategy?pair=ETH-USDT")
    assert pending.status_code == 200
    assert "待配置" in pending.text
    assert "去配置参数" in pending.text
    assert 'disabled title="请先保存策略参数"' in pending.text
    assert "启动（需先配置）" in pending.text

    await set_trend(params=TREND_PARAMS, candles_state="ok")
    ok = await authed_client.get("/strategy?pair=ETH-USDT")
    assert ok.status_code == 200
    assert "K 线：正常" in ok.text
    assert "日线（UTC+8 收盘）" in ok.text
    assert 'name="granularity" value="1day"' in ok.text
    assert 'name="entry_window"' in ok.text and 'name="exit_window"' in ok.text
    assert 'name="fast_window"' not in ok.text
    assert 'name="slow_window"' not in ok.text

    detail = await authed_client.get("/pairs/ETH-USDT")
    assert detail.status_code == 200
    assert "单笔买入金额" in detail.text
    assert "20 日" in detail.text and "10 日" in detail.text

    await set_trend(params=TREND_PARAMS, candles_state="error")
    error = await authed_client.get("/strategy?pair=ETH-USDT")
    assert error.status_code == 200
    assert "K 线：不可用（暂停决策）" in error.text

    await set_trend(params=TREND_PARAMS, candles_state="unknown")
    unknown = await authed_client.get("/strategy?pair=ETH-USDT")
    assert unknown.status_code == 200
    assert "K 线：尚未获取" in unknown.text

    # The grid pair keeps its existing page and shows no candle badge.
    grid = await authed_client.get("/strategy?pair=USDGO-USDT")
    assert grid.status_code == 200
    assert "K 线：" not in grid.text
    assert 'name="entry_window"' not in grid.text


async def test_limits_command_carries_selected_pair(authed_client, session_factory) -> None:
    await _seed(session_factory)
    token = csrf(authed_client)
    response = await authed_client.post(
        "/risk/limits",
        data={
            "csrf_token": token,
            "pair": "BTC-USDT",
            "per_order_cap": "60",
            "exposure_cap": "600",
            "buy_cumulative_cap": "1200",
            "window_hours": "8",
        },
    )
    assert response.status_code == 200
    assert "待执行" in response.text
    commands = await _commands(session_factory)
    assert len(commands) == 1
    assert commands[0].type == "update_limits"
    assert commands[0].payload_json == {
        "per_order_cap": "60",
        "exposure_cap": "600",
        "buy_cumulative_cap": "1200",
        "window_hours": 8,
        "symbol": BTC,
    }

    missing = await authed_client.post(
        "/risk/limits",
        data={
            "csrf_token": token,
            "pair": "ETH-USDT",
            "per_order_cap": "60",
            "exposure_cap": "600",
            "buy_cumulative_cap": "1200",
            "window_hours": "8",
        },
    )
    assert missing.status_code == 404
    assert "交易对不存在" in missing.text
    assert len(await _commands(session_factory)) == 1


async def test_mode_switch_precheck_lists_all_blocking_pairs(
    authed_client, session_factory
) -> None:
    await _seed(session_factory)
    token = csrf(authed_client)
    blocked = await authed_client.post("/risk/mode", data={"csrf_token": token, "mode": "live"})
    assert blocked.status_code == 422
    assert "USDGO/USDT、BTC/USDT" in blocked.text
    assert await _commands(session_factory) == []

    async with session_factory() as session:
        for run in (await session.execute(select(StrategyRun))).scalars():
            run.status = "stopped"
        for order in (await session.execute(select(Order))).scalars():
            order.status = "canceled"
        await session.commit()

    allowed = await authed_client.post("/risk/mode", data={"csrf_token": token, "mode": "live"})
    assert allowed.status_code == 200
    assert "待执行" in allowed.text
    commands = await _commands(session_factory)
    assert [(c.type, c.payload_json) for c in commands] == [("switch_mode", {"mode": "live"})]


ETHBTC = "ETH/BTC"
ETHBTC_PARAMS = {
    "buy_levels": [
        {"price": "0.03208", "quote_amount": "0.00033"},
        {"price": "0.0319", "quote_amount": "0.00033"},
    ],
    "profit_ticks": 2,
    "guard_low": "0.02",
    "guard_high": "0.05",
    "rearm": True,
}


async def _seed_ethbtc_pair_with_fills(session_factory) -> None:
    await _seed(session_factory)
    now = datetime.now(UTC)
    async with session_factory() as session:
        session.add_all(
            [
                StrategyConfig(
                    symbol=ETHBTC,
                    strategy_type="grid",
                    params_json=ETHBTC_PARAMS,
                    created_at=now + timedelta(minutes=1),
                ),
                RiskLimitsRow(
                    symbol=ETHBTC,
                    per_order_cap=D("0.001"),
                    exposure_cap=D("0.01"),
                    buy_cumulative_cap=D("0.02"),
                    window_hours=24,
                ),
                PairStatus(
                    symbol=ETHBTC,
                    mode="paper",
                    ws_public_state="connected",
                    reconcile_state="ok",
                    last_price=D("0.0321"),
                    last_bid=D("0.03209"),
                    last_ask=D("0.03211"),
                    last_price_at=now,
                ),
                StrategyRun(
                    id="run-ethbtc",
                    strategy_type="grid",
                    symbol=ETHBTC,
                    mode="paper",
                    params_json=ETHBTC_PARAMS,
                    status="running",
                    created_at=now,
                    started_at=now,
                ),
                PositionState(
                    mode="paper",
                    symbol=ETHBTC,
                    robot_qty=D("0.01"),
                    robot_cost=D("0.0003208"),
                ),
                Balance(mode="paper", asset="ETH", available=D("0"), frozen=D("0")),
            ]
        )
        await session.flush()
        session.add_all(
            [
                Order(
                    id="order-eth-fill",
                    run_id="run-ethbtc",
                    mode="paper",
                    client_oid="cid-eth-fill",
                    exchange_order_id="ex-eth-fill",
                    symbol=ETHBTC,
                    side="buy",
                    order_type="limit",
                    price=D("0.03208"),
                    quantity=D("0.01"),
                    quote_amount=D("0.0003208"),
                    filled_qty=D("0.01"),
                    avg_fill_price=D("0.03208"),
                    status="filled",
                    purpose="grid_buy:0.03208",
                    created_at=now,
                    terminal_at=now,
                ),
                Order(
                    id="order-eth-open",
                    run_id="run-ethbtc",
                    mode="paper",
                    client_oid="cid-eth-open",
                    symbol=ETHBTC,
                    side="buy",
                    order_type="limit",
                    price=D("0.0319"),
                    quantity=D("0.010344827586206897"),
                    quote_amount=D("0.00033"),
                    status="open",
                    purpose="grid_buy:0.0319",
                    created_at=now,
                ),
                Order(
                    id="order-usdgo-fill",
                    run_id="run-usdgo",
                    mode="paper",
                    client_oid="cid-usdgo-fill",
                    exchange_order_id="ex-usdgo-fill",
                    symbol=DEFAULT_SYMBOL,
                    side="buy",
                    order_type="limit",
                    price=D("1.0007"),
                    quantity=D("25"),
                    quote_amount=D("25.0175"),
                    filled_qty=D("25"),
                    avg_fill_price=D("1.0007"),
                    status="filled",
                    purpose="grid_buy:1.0007",
                    created_at=now,
                    terminal_at=now,
                ),
            ]
        )
        await session.flush()
        session.add_all(
            [
                Fill(
                    id="fill-eth",
                    order_id="order-eth-fill",
                    mode="paper",
                    side="buy",
                    exchange_trade_id="trade-eth",
                    price=D("0.03208"),
                    quantity=D("0.01"),
                    quote_amount=D("0.0003208"),
                    fee=D("0"),
                    fee_currency="BTC",
                    filled_at=now,
                    created_at=now,
                ),
                Fill(
                    id="fill-usdgo",
                    order_id="order-usdgo-fill",
                    mode="paper",
                    side="buy",
                    exchange_trade_id="trade-usdgo",
                    price=D("1.0007"),
                    quantity=D("25"),
                    quote_amount=D("25.0175"),
                    fee=D("0"),
                    fee_currency="USDT",
                    filled_at=now,
                    created_at=now,
                ),
            ]
        )
        await session.commit()


async def test_non_usdt_pair_pages_show_correct_fill_and_position_numbers(
    authed_client, session_factory
) -> None:
    await _seed_ethbtc_pair_with_fills(session_factory)

    # Pair detail: position, cost, average, unrealized PnL and last fill of ETH/BTC.
    detail = await authed_client.get("/pairs/ETH-BTC")
    assert detail.status_code == 200
    text = detail.text
    assert "持仓与盈亏 · ETH/BTC" in text
    assert "<dt>机器人持仓</dt><dd>0.01 ETH</dd>" in text
    assert "<dt>持仓成本</dt><dd>0.0003208 BTC</dd>" in text
    assert "<dt>平均成本</dt><dd>0.03208 BTC</dd>" in text
    # 0.01 * (0.0321 - 0.03208) = 0.0000002 BTC, quoted in the pair's quote asset.
    assert "<dt>浮动盈亏</dt><dd>0.0000002 BTC</dd>" in text
    assert "0.03208 · " in text

    # Orders page: only ETH/BTC fills and their BTC-denominated amounts.
    orders_eth = (await authed_client.get("/orders?pair=ETH-BTC")).text
    assert "0.03208" in orders_eth
    assert "0.0003208" in orders_eth
    assert "1.0007" not in orders_eth
    assert "25.0175" not in orders_eth
    orders_usdgo = (await authed_client.get("/orders")).text
    assert "1.0007" in orders_usdgo
    assert "25.0175" in orders_usdgo
    assert "0.03208" not in orders_usdgo

    # Strategy page: same position numbers, without a quote-asset suffix there.
    strategy_eth = (await authed_client.get("/strategy?pair=ETH-BTC")).text
    assert "<dt>机器人持仓</dt><dd>0.01</dd>" in strategy_eth
    assert "<dt>持仓成本</dt><dd>0.0003208</dd>" in strategy_eth
    assert "<dt>浮动盈亏</dt><dd>0.0000002</dd>" in strategy_eth
    assert "0.03208" in strategy_eth

    # Risk page: usage and limits are expressed in the quote asset (BTC).
    risk_eth = (await authed_client.get("/risk?pair=ETH-BTC")).text
    assert "额度占用 · ETH/BTC" in risk_eth
    assert "<dt>机器人持仓成本（BTC）</dt><dd>0.0003208</dd>" in risk_eth
    assert "<dt>窗口已成交（BTC）</dt><dd>0.0003208</dd>" in risk_eth
    assert "单笔上限（BTC）</dt><dd>0.001" in risk_eth
    assert "总敞口上限（BTC）</dt><dd>0.01" in risk_eth
    assert "窗口累计买入上限（BTC）</dt><dd>0.02" in risk_eth
    risk_usdgo = (await authed_client.get("/risk?pair=USDGO-USDT")).text
    assert "<dt>机器人持仓成本（USDT）</dt><dd>30</dd>" in risk_usdgo
    assert "0.0003208" not in risk_usdgo

    # Pair list row shows the ETH/BTC position and PnL without mixing pairs.
    pairs_text = (await authed_client.get("/pairs")).text
    assert "0.01 / 0.0000002" in pairs_text


BTC_USDC = "BTC/USDC"


async def test_web_usage_matches_risk_manager_across_same_base_pairs(
    session_factory,
) -> None:
    """Web usage and RiskManager.usage agree, including shared-base holdings."""
    now = datetime.now(UTC)
    async with session_factory() as session:
        session.add_all(
            [
                Balance(mode="paper", asset="BTC", available=D("1.0"), frozen=D("0.2")),
                PositionState(mode="paper", symbol=BTC, robot_qty=D("0.5"), robot_cost=D("30000")),
                PositionState(
                    mode="paper", symbol=BTC_USDC, robot_qty=D("0.3"), robot_cost=D("19000")
                ),
                RiskLimitsRow(
                    symbol=BTC,
                    per_order_cap=D("100"),
                    exposure_cap=D("100000"),
                    buy_cumulative_cap=D("1000"),
                    window_hours=12,
                ),
                RiskLimitsRow(
                    symbol=BTC_USDC,
                    per_order_cap=D("100"),
                    exposure_cap=D("100000"),
                    buy_cumulative_cap=D("1000"),
                    window_hours=12,
                ),
                Order(
                    id="order-btc-usdt",
                    mode="paper",
                    client_oid="cid-btc-usdt",
                    symbol=BTC,
                    side="buy",
                    order_type="limit",
                    price=D("59000"),
                    quantity=D("0.001"),
                    quote_amount=D("59"),
                    status="submitting",
                    purpose="test",
                    created_at=now,
                ),
                Order(
                    id="order-btc-usdc",
                    mode="paper",
                    client_oid="cid-btc-usdc",
                    symbol=BTC_USDC,
                    side="buy",
                    order_type="limit",
                    price=D("59000"),
                    quantity=D("0.001"),
                    quote_amount=D("59"),
                    status="submitting",
                    purpose="test",
                    created_at=now,
                ),
            ]
        )
        await session.flush()
        session.add_all(
            [
                Reservation(
                    order_id="order-btc-usdt",
                    mode="paper",
                    amount=D("60"),
                    consumed_amount=D("10"),
                    state="active",
                ),
                Reservation(
                    order_id="order-btc-usdc",
                    mode="paper",
                    amount=D("777"),
                    consumed_amount=D("0"),
                    state="active",
                ),
                Order(
                    id="order-btc-usdt-filled",
                    mode="paper",
                    client_oid="cid-btc-usdt-filled",
                    symbol=BTC,
                    side="buy",
                    order_type="limit",
                    price=D("60000"),
                    quantity=D("0.00166667"),
                    quote_amount=D("100"),
                    filled_qty=D("0.00166667"),
                    status="filled",
                    purpose="test",
                    created_at=now,
                    terminal_at=now,
                ),
                Order(
                    id="order-btc-usdc-filled",
                    mode="paper",
                    client_oid="cid-btc-usdc-filled",
                    symbol=BTC_USDC,
                    side="buy",
                    order_type="limit",
                    price=D("60000"),
                    quantity=D("0.01665"),
                    quote_amount=D("999"),
                    filled_qty=D("0.01665"),
                    status="filled",
                    purpose="test",
                    created_at=now,
                    terminal_at=now,
                ),
            ]
        )
        await session.flush()
        session.add_all(
            [
                Fill(
                    id="fill-btc-usdt",
                    order_id="order-btc-usdt-filled",
                    mode="paper",
                    side="buy",
                    exchange_trade_id="trade-btc-usdt",
                    price=D("60000"),
                    quantity=D("0.00166667"),
                    quote_amount=D("100"),
                    fee=D("0"),
                    filled_at=now - timedelta(hours=1),
                    created_at=now,
                ),
                Fill(
                    id="fill-btc-usdc",
                    order_id="order-btc-usdc-filled",
                    mode="paper",
                    side="buy",
                    exchange_trade_id="trade-btc-usdc",
                    price=D("60000"),
                    quantity=D("0.01665"),
                    quote_amount=D("999"),
                    fee=D("0"),
                    filled_at=now - timedelta(hours=1),
                    created_at=now,
                ),
            ]
        )
        await session.commit()

    # BTC balance 1.2 - robot 0.5 - robot 0.3 = 0.4 external for both pairs.
    expected = {
        BTC: {
            "robot_qty": D("0.5"),
            "robot_cost": D("30000"),
            "external_qty": D("0.4"),
            "external_value": D("24000"),
            "active_buy_reserved": D("50"),
            "window_filled": D("100"),
            "window_reserved": D("50"),
            "window_used": D("150"),
            "exposure_used": D("54050"),
        },
        BTC_USDC: {
            "robot_qty": D("0.3"),
            "robot_cost": D("19000"),
            "external_qty": D("0.4"),
            "external_value": D("24000"),
            "active_buy_reserved": D("777"),
            "window_filled": D("999"),
            "window_reserved": D("777"),
            "window_used": D("1776"),
            "exposure_used": D("43777"),
        },
    }
    risk = RiskManager(session_factory)
    async with session_factory() as session:
        for symbol, wanted in expected.items():
            limits = await get_limits(session, symbol)
            web_usage = await _usage(
                session,
                mode="paper",
                symbol=symbol,
                base="BTC",
                quote=symbol.split("/", 1)[1],
                limits=limits,
                last_price=D("60000"),
                now=now,
            )
            risk_usage = await risk.usage(
                session, mode="paper", symbol=symbol, reference_price=D("60000"), now=now
            )
            assert web_usage == wanted
            assert (
                risk_usage.robot_cost,
                risk_usage.external_value,
                risk_usage.active_buy_reserved,
                risk_usage.window_filled,
                risk_usage.window_reserved,
                risk_usage.window_used,
                risk_usage.exposure_used,
            ) == (
                wanted["robot_cost"],
                wanted["external_value"],
                wanted["active_buy_reserved"],
                wanted["window_filled"],
                wanted["window_reserved"],
                wanted["window_used"],
                wanted["exposure_used"],
            )
