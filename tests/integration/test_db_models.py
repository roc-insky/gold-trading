"""Integration tests for ORM models, defaults, logs and command queue."""

from __future__ import annotations

from decimal import Decimal

import pytest
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError

from gridbot.db.commands import enqueue_command
from gridbot.db.defaults import ensure_defaults
from gridbot.db.logs import log_system
from gridbot.db.models import (
    Command,
    EngineStatus,
    Order,
    RiskLimitsRow,
    StrategyConfig,
    SystemLog,
)


def make_order(client_oid: str, order_id: str) -> Order:
    return Order(
        id=order_id,
        mode="paper",
        client_oid=client_oid,
        symbol="USDGO/USDT",
        side="buy",
        order_type="limit",
        price=Decimal("1.0005"),
        quantity=Decimal("10"),
        quote_amount=Decimal("10.005"),
        purpose="test",
    )


async def test_ensure_defaults_is_idempotent(session_factory):
    async with session_factory() as session:
        await ensure_defaults(session)
        await ensure_defaults(session)
        await session.commit()

    async with session_factory() as session:
        limits = await session.get(RiskLimitsRow, "USDGO/USDT")
        assert limits is not None
        assert (
            limits.per_order_cap,
            limits.exposure_cap,
            limits.buy_cumulative_cap,
            limits.window_hours,
        ) == (Decimal("30"), Decimal("100"), Decimal("300"), 24)

        engine = await session.get(EngineStatus, 1)
        assert engine is not None
        assert engine.mode == "paper"
        assert engine.ws_public_state == "disconnected"
        assert engine.ws_private_state == "disconnected"
        assert engine.reconcile_state == "unknown"

        config = await session.get(StrategyConfig, "USDGO/USDT")
        assert config is not None
        assert config.strategy_type == "grid"
        assert config.symbol == "USDGO/USDT"
        assert config.params_json["buy_levels"][0] == {
            "price": "1.0007",
            "quote_amount": "25",
        }


async def test_orders_client_oid_unique(session_factory):
    async with session_factory() as session:
        session.add(make_order("gbot" + "a" * 32, "o1"))
        await session.commit()

    async with session_factory() as session:
        session.add(make_order("gbot" + "a" * 32, "o2"))
        with pytest.raises(IntegrityError):
            await session.commit()


async def test_enqueue_command_and_log_system(session_factory):
    async with session_factory() as session:
        command_id = await enqueue_command(session, "start_strategy", {"run_id": "r1"})
        await log_system(
            session,
            level="INFO",
            source="test",
            message="hello",
            detail={"k": "v"},
        )
        await session.commit()

    async with session_factory() as session:
        command = await session.get(Command, command_id)
        assert command is not None
        assert command.status == "pending"
        assert command.type == "start_strategy"
        assert command.payload_json == {"run_id": "r1"}

        logs = (await session.execute(select(SystemLog))).scalars().all()
        assert len(logs) == 1
        assert logs[0].message == "hello"
        assert logs[0].detail_json == {"k": "v"}
