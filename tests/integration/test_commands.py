"""Integration tests for the command consumer and its handlers."""

from __future__ import annotations

import asyncio
import time
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest
from cryptography.fernet import Fernet
from sqlalchemy import select

from gridbot.config import Settings
from gridbot.db.commands import enqueue_command
from gridbot.db.defaults import ensure_defaults
from gridbot.db.models import (
    Command,
    ExchangeCredential,
    FeeSnapshot,
    IntentRow,
    Order,
    RiskLimitsRow,
    StrategyConfig,
    StrategyRun,
    SystemLog,
)
from gridbot.domain.types import (
    MarketEvent,
    Mode,
    OrderStatus,
    OrderType,
    PlaceAction,
    ResolvedOrder,
    RunStatus,
    Side,
    Ticker,
    TimeInForce,
)
from gridbot.engine.app import Engine
from gridbot.security import encrypt_payload
from gridbot.strategy.grid import GridParams
from tests.support.fake_adapter import FakeAdapter

D = Decimal
SYMBOL = "USDGO/USDT"


def _utcnow() -> datetime:
    return datetime.now(UTC)


def _settings(tmp_path: Path) -> Settings:
    return Settings(
        _env_file=None,
        database_url="postgresql+asyncpg://localhost:5432/gridbot",
        master_key_file=tmp_path / "master.key",
        heartbeat_s=0.1,
        market_poll_s=0.2,
        reconcile_period_s=60.0,
        strategy_eval_s=0.2,
        unknown_order_grace_s=60,
        command_poll_s=0.05,
    )


def _ticker() -> Ticker:
    return Ticker(
        symbol=SYMBOL,
        last=D("1.0008"),
        bid=D("1.0007"),
        ask=D("1.0009"),
        high_24h=D("0"),
        low_24h=D("0"),
        ts=_utcnow(),
    )


async def _wait_until(
    predicate: Callable[[], Awaitable[bool] | bool],
    *,
    timeout: float = 5.0,
    interval: float = 0.02,
) -> None:
    deadline = time.monotonic() + timeout
    while True:
        result = predicate()
        if asyncio.iscoroutine(result):
            result = await result
        if result:
            return
        if time.monotonic() >= deadline:
            raise AssertionError("condition not met before timeout")
        await asyncio.sleep(interval)


@pytest.fixture
async def seeded(session_factory) -> None:
    async with session_factory() as session:
        await ensure_defaults(session)
        await session.commit()


async def _enqueue(session_factory, command_type: str, payload: dict[str, Any]) -> str:
    async with session_factory() as session:
        command_id = await enqueue_command(session, command_type, payload)
        await session.commit()
    return command_id


async def _drain(consumer: Any, *, limit: int = 20) -> int:
    processed = 0
    while await consumer.poll_once():
        processed += 1
        if processed > limit:
            raise AssertionError("command consumer did not settle")
    return processed


async def _run_command(
    session_factory,
    consumer: Any,
    command_type: str,
    payload: dict[str, Any] | None = None,
) -> Command:
    command_id = await _enqueue(session_factory, command_type, payload or {})
    await _drain(consumer)
    async with session_factory() as session:
        row = await session.get(Command, command_id)
    assert row is not None
    return row


async def _command(session_factory, command_id: str) -> Command:
    async with session_factory() as session:
        row = await session.get(Command, command_id)
    assert row is not None
    return row


async def _orders(session_factory, run_id: str | None = None) -> list[Order]:
    async with session_factory() as session:
        stmt = select(Order).order_by(Order.created_at, Order.client_oid)
        if run_id is not None:
            stmt = stmt.where(Order.run_id == run_id)
        return list((await session.execute(stmt)).scalars())


async def _runs(session_factory) -> list[StrategyRun]:
    async with session_factory() as session:
        return list((await session.execute(select(StrategyRun))).scalars())


async def _run_row(session_factory, run_id: str) -> StrategyRun:
    async with session_factory() as session:
        row = await session.get(StrategyRun, run_id)
    assert row is not None
    return row


async def _start_engine(
    adapter: FakeAdapter,
    session_factory,
    tmp_path: Path,
) -> Engine:
    engine = Engine(_settings(tmp_path), adapter=adapter, session_factory=session_factory)
    await engine.start()
    assert engine.consumer is not None
    # Drive commands deterministically through poll_once in these tests.
    await engine.consumer.stop()
    adapter.push_market(MarketEvent(kind="ticker", symbol=SYMBOL, ticker=_ticker()))
    await _wait_until(lambda: engine.latest_price() == D("1.0008"))
    return engine


async def _new_intent(session_factory, run_id: str) -> str:
    intent_id = str(uuid4())
    async with session_factory() as session:
        session.add(
            IntentRow(
                id=intent_id,
                run_id=run_id,
                kind="place_order",
                symbol=SYMBOL,
                status="received",
            )
        )
        await session.commit()
    return intent_id


async def _place_manual_order(
    engine: Engine,
    session_factory,
    run_id: str,
    *,
    price: Decimal | None = None,
) -> str:
    intent_id = await _new_intent(session_factory, run_id)
    resolved = ResolvedOrder(
        intent_id=intent_id,
        symbol=SYMBOL,
        side=Side.BUY,
        order_type=OrderType.LIMIT,
        price=price if price is not None else D("1.0006"),
        quantity=D("25"),
        quote_amount=D("25"),
        time_in_force=TimeInForce.GTC,
        purpose="manual_test",
    )
    action = PlaceAction(intent_id=intent_id, order=resolved)
    outcome = await engine.orders.place(
        action,
        run_id=run_id,
        mode=engine.mode,
        reference_price=engine.latest_price(),
    )
    assert outcome.ok, outcome.error_code
    assert outcome.order_id is not None
    return outcome.order_id


async def test_start_pause_resume_stop_commands(session_factory, seeded, tmp_path) -> None:
    adapter = FakeAdapter()
    engine = await _start_engine(adapter, session_factory, tmp_path)
    try:
        started = await _run_command(session_factory, engine.consumer, "start_strategy", {})
        assert started.status == "done"
        run_id = started.result_json["run_id"]
        run = await _run_row(session_factory, run_id)
        assert run.status == RunStatus.RUNNING.value
        orders = await _orders(session_factory, run_id)
        assert len(orders) == 4
        assert all(o.status == OrderStatus.OPEN.value for o in orders)

        paused = await _run_command(session_factory, engine.consumer, "pause_strategy", {})
        assert paused.status == "done"
        assert paused.result_json == {"run_id": run_id}
        assert (await _run_row(session_factory, run_id)).status == RunStatus.PAUSED.value
        assert len([o for o in await _orders(session_factory, run_id) if o.status == "open"]) == 4

        resumed = await _run_command(session_factory, engine.consumer, "resume_strategy", {})
        assert resumed.status == "done"
        assert resumed.result_json == {"run_id": run_id}
        assert (await _run_row(session_factory, run_id)).status == RunStatus.RUNNING.value

        stopped = await _run_command(session_factory, engine.consumer, "stop_strategy", {})
        assert stopped.status == "done"
        assert stopped.result_json == {"run_id": run_id}
        assert (await _run_row(session_factory, run_id)).status == RunStatus.STOPPED.value
        orders = await _orders(session_factory, run_id)
        active = [
            o for o in orders if o.status in ("submitting", "open", "partially_filled", "unknown")
        ]
        assert active == []
        assert all(o.side == Side.BUY.value for o in orders)
    finally:
        await engine.shutdown()


async def test_start_is_idempotent_for_same_params(session_factory, seeded, tmp_path) -> None:
    adapter = FakeAdapter()
    engine = await _start_engine(adapter, session_factory, tmp_path)
    try:
        first = await _run_command(session_factory, engine.consumer, "start_strategy", {})
        assert first.status == "done"
        run_id = first.result_json["run_id"]

        async with session_factory() as session:
            row = await session.get(Command, first.id)
            assert row is not None
            row.status = "pending"
            row.result_json = None
            await session.commit()
        await _drain(engine.consumer)

        replay = await _command(session_factory, first.id)
        assert replay.status == "done"
        assert replay.result_json["run_id"] == run_id
        assert len(await _runs(session_factory)) == 1
        assert len(await _orders(session_factory, run_id)) == 4
    finally:
        await engine.shutdown()


async def test_emergency_stop_stops_run_and_cancels_orders(
    session_factory, seeded, tmp_path
) -> None:
    adapter = FakeAdapter()
    engine = await _start_engine(adapter, session_factory, tmp_path)
    try:
        started = await _run_command(session_factory, engine.consumer, "start_strategy", {})
        run_id = started.result_json["run_id"]
        stopped = await _run_command(session_factory, engine.consumer, "emergency_stop", {})
        assert stopped.status == "done"
        assert stopped.result_json == {"canceled": 4}
        run = await _run_row(session_factory, run_id)
        assert run.status == RunStatus.STOPPED.value
        orders = await _orders(session_factory, run_id)
        assert all(o.status == OrderStatus.CANCELED.value for o in orders)
    finally:
        await engine.shutdown()


async def test_update_strategy_config_only_when_stopped(session_factory, seeded, tmp_path) -> None:
    adapter = FakeAdapter()
    engine = await _start_engine(adapter, session_factory, tmp_path)
    try:
        await _run_command(session_factory, engine.consumer, "start_strategy", {})
        new_params = GridParams.default().to_dict()
        new_params["profit_ticks"] = 3

        blocked = await _run_command(
            session_factory,
            engine.consumer,
            "update_strategy_config",
            {"params": new_params},
        )
        assert blocked.status == "failed"
        assert blocked.error is not None and "strategy_not_stopped" in blocked.error

        await _run_command(session_factory, engine.consumer, "stop_strategy", {})
        updated = await _run_command(
            session_factory,
            engine.consumer,
            "update_strategy_config",
            {"params": new_params},
        )
        assert updated.status == "done"
        assert updated.result_json["params"]["profit_ticks"] == 3
        async with session_factory() as session:
            config = await session.get(StrategyConfig, "USDGO/USDT")
            assert config is not None
            assert config.params_json["profit_ticks"] == 3
    finally:
        await engine.shutdown()


async def test_update_limits_command_and_audit(session_factory, seeded, tmp_path) -> None:
    adapter = FakeAdapter()
    engine = await _start_engine(adapter, session_factory, tmp_path)
    try:
        valid = await _run_command(
            session_factory,
            engine.consumer,
            "update_limits",
            {
                "per_order_cap": "40",
                "exposure_cap": "200",
                "buy_cumulative_cap": "500",
                "window_hours": 24,
            },
        )
        assert valid.status == "done"
        assert valid.result_json["limits"] == {
            "per_order_cap": "40",
            "exposure_cap": "200",
            "buy_cumulative_cap": "500",
            "window_hours": 24,
        }
        async with session_factory() as session:
            row = await session.get(RiskLimitsRow, "USDGO/USDT")
            assert row is not None
            assert row.exposure_cap == D("200")
            logs = list(
                (
                    await session.execute(
                        select(SystemLog).where(
                            SystemLog.source == "audit",
                            SystemLog.message == "risk_limits_updated",
                        )
                    )
                ).scalars()
            )
        assert logs

        await _run_command(session_factory, engine.consumer, "start_strategy", {})
        rejected = await _run_command(
            session_factory,
            engine.consumer,
            "update_limits",
            {
                "per_order_cap": "40",
                "exposure_cap": "50",
                "buy_cumulative_cap": "500",
                "window_hours": 24,
            },
        )
        assert rejected.status == "failed"
        assert rejected.result_json["rejection"]["code"] == "limit_below_usage"
        assert rejected.result_json["rejection"]["limit"] == "exposure_cap"
        assert rejected.error == "limit_below_usage"
        assert "敞口" in rejected.result_json["detail"]
    finally:
        await engine.shutdown()


async def test_cancel_order_and_cancel_all_commands(session_factory, seeded, tmp_path) -> None:
    adapter = FakeAdapter()
    engine = await _start_engine(adapter, session_factory, tmp_path)
    try:
        now = _utcnow()
        async with session_factory() as session:
            session.add(
                StrategyRun(
                    id="run-cancel",
                    strategy_type="grid",
                    symbol=SYMBOL,
                    mode=Mode.PAPER.value,
                    params_json=GridParams.default().to_dict(),
                    status=RunStatus.STOPPED.value,
                    created_at=now,
                    started_at=now,
                    stopped_at=now,
                    updated_at=now,
                )
            )
            await session.commit()
        first_id = await _place_manual_order(
            engine, session_factory, "run-cancel", price=D("1.0006")
        )
        await _place_manual_order(engine, session_factory, "run-cancel", price=D("1.0005"))

        canceled = await _run_command(
            session_factory,
            engine.consumer,
            "cancel_order",
            {"order_id": first_id},
        )
        assert canceled.status == "done"
        assert canceled.result_json == {"ok": True, "error_code": None}

        remaining = await _run_command(
            session_factory,
            engine.consumer,
            "cancel_all_orders",
            {"symbol": SYMBOL},
        )
        assert remaining.status == "done"
        assert remaining.result_json == {"canceled": 1}
        orders = await _orders(session_factory, "run-cancel")
        assert all(o.status == OrderStatus.CANCELED.value for o in orders)

        missing = await _run_command(
            session_factory,
            engine.consumer,
            "cancel_order",
            {"order_id": "missing-order"},
        )
        assert missing.status == "done"
        assert missing.result_json == {"ok": False, "error_code": "order_not_found"}
    finally:
        await engine.shutdown()


async def test_switch_mode_blocked_until_clean(session_factory, seeded, tmp_path) -> None:
    adapter = FakeAdapter()
    engine = await _start_engine(adapter, session_factory, tmp_path)
    try:
        # Configure live credentials directly (same master key the engine reads).
        key = Fernet.generate_key()
        fernet = Fernet(key)
        key_path = tmp_path / "master.key"
        key_path.write_bytes(key)
        key_path.chmod(0o600)
        async with session_factory() as session:
            session.add(
                ExchangeCredential(
                    id=1,
                    api_key_masked="AK12…5678",
                    api_key_enc=fernet.encrypt(b"AK12345678").decode(),
                    secret_enc=fernet.encrypt(b"SECRETX").decode(),
                    passphrase_enc=fernet.encrypt(b"PASSPHRASEX").decode(),
                )
            )
            await session.commit()

        started = await _run_command(session_factory, engine.consumer, "start_strategy", {})
        run_id = started.result_json["run_id"]
        blocked = await _run_command(
            session_factory,
            engine.consumer,
            "switch_mode",
            {"mode": "live"},
        )
        assert blocked.status == "failed"
        assert blocked.error == "working_state_exists"

        stopped = await _run_command(session_factory, engine.consumer, "stop_strategy", {})
        assert stopped.status == "done"

        manual_id = await _place_manual_order(engine, session_factory, run_id)
        blocked_order = await _run_command(
            session_factory,
            engine.consumer,
            "switch_mode",
            {"mode": "live"},
        )
        assert blocked_order.status == "failed"
        assert blocked_order.error == "working_state_exists"

        canceled = await _run_command(
            session_factory,
            engine.consumer,
            "cancel_order",
            {"order_id": manual_id},
        )
        assert canceled.status == "done"
        switched = await _run_command(
            session_factory,
            engine.consumer,
            "switch_mode",
            {"mode": "live"},
        )
        assert switched.status == "done"
        assert switched.result_json == {"mode": "live"}
        assert engine.mode is Mode.LIVE
    finally:
        await engine.shutdown()


async def test_update_credentials_encrypts_stores_and_clears_payload(
    session_factory, seeded, tmp_path
) -> None:
    adapter = FakeAdapter()
    engine = await _start_engine(adapter, session_factory, tmp_path)
    try:
        key = Fernet.generate_key()
        fernet = Fernet(key)
        key_path = tmp_path / "master.key"
        key_path.write_bytes(key)
        key_path.chmod(0o600)
        payload = {
            "encrypted": encrypt_payload(
                fernet,
                {
                    "api_key": "AK12345678",
                    "secret": "SECRETX",
                    "passphrase": "PASSPHRASEX",
                },
            )
        }
        result = await _run_command(session_factory, engine.consumer, "update_credentials", payload)
        assert result.status == "done"
        assert result.result_json == {"api_key_masked": "AK12…5678"}
        assert result.payload_json is None
        async with session_factory() as session:
            row = await session.get(ExchangeCredential, 1)
            assert row is not None
            assert row.api_key_masked == "AK12…5678"
            assert fernet.decrypt(row.api_key_enc.encode()).decode() == "AK12345678"
            assert fernet.decrypt(row.secret_enc.encode()).decode() == "SECRETX"
            assert fernet.decrypt(row.passphrase_enc.encode()).decode() == "PASSPHRASEX"
            logs = list((await session.execute(select(SystemLog))).scalars())
        assert not any("SECRETX" in (log.detail_json or {}).__str__() for log in logs)
        assert not any("PASSPHRASEX" in (log.detail_json or {}).__str__() for log in logs)

        bad = await _run_command(
            session_factory,
            engine.consumer,
            "update_credentials",
            {"encrypted": "not-a-token"},
        )
        assert bad.status == "failed"
        assert bad.error == "invalid_credentials"
        assert bad.payload_json is None
        async with session_factory() as session:
            logs = list((await session.execute(select(SystemLog))).scalars())
        assert not any("not-a-token" in (log.detail_json or {}).__str__() for log in logs)
    finally:
        await engine.shutdown()


async def test_refresh_fees_command(session_factory, seeded, tmp_path) -> None:
    adapter = FakeAdapter()
    engine = await _start_engine(adapter, session_factory, tmp_path)
    try:
        done = await _run_command(session_factory, engine.consumer, "refresh_fees", {})
        assert done.status == "done"
        assert done.result_json == {"symbols": [SYMBOL], "maker": "0", "taker": "0"}
        async with session_factory() as session:
            rows = list(
                (
                    await session.execute(
                        select(FeeSnapshot).where(FeeSnapshot.source == "refresh")
                    )
                ).scalars()
            )
        assert len(rows) == 1
        assert rows[0].maker == D("0")
        assert rows[0].taker == D("0")
        assert rows[0].symbol == SYMBOL
    finally:
        await engine.shutdown()


async def test_processing_commands_reset_on_startup(session_factory, seeded, tmp_path) -> None:
    adapter = FakeAdapter()
    engine = await _start_engine(adapter, session_factory, tmp_path)
    try:
        async with session_factory() as session:
            stale = Command(
                id=str(uuid4()),
                type="refresh_fees",
                payload_json={},
                status="processing",
                started_at=_utcnow(),
            )
            session.add(stale)
            await session.commit()
        await engine.consumer.reset_processing_on_startup()
        stale = await _command(session_factory, stale.id)
        assert stale.status == "pending"
        assert stale.started_at is None
        await _drain(engine.consumer)
        stale = await _command(session_factory, stale.id)
        assert stale.status == "done"
    finally:
        await engine.shutdown()


async def test_unknown_command_fails(session_factory, seeded, tmp_path) -> None:
    adapter = FakeAdapter()
    engine = await _start_engine(adapter, session_factory, tmp_path)
    try:
        done = await _run_command(session_factory, engine.consumer, "no_such_command", {})
        assert done.status == "failed"
        assert done.error == "unknown_command"
    finally:
        await engine.shutdown()
