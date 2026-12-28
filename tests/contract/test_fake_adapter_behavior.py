"""Additional FakeAdapter behavior tests used by later tasks."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from gridbot.domain.types import (
    MarketEvent,
    OrderRef,
    OrderStatus,
    OrderType,
    PlaceOrderRequest,
    Side,
    Ticker,
)
from gridbot.execution.protocol import (
    CLIENT_OID_PREFIX,
    ExchangeAdapter,
    ExchangeRejected,
    ExchangeTransportError,
    make_client_oid,
)
from tests.support.fake_adapter import FakeAdapter

SYMBOL = "USDGO/USDT"


async def test_protocol_conformance_and_oid_contract():
    adapter = FakeAdapter()
    assert isinstance(adapter, ExchangeAdapter)
    oid = make_client_oid()
    assert oid.startswith(CLIENT_OID_PREFIX) and len(oid) == 36


async def test_fill_order_updates_order_and_pushes_event():
    adapter = FakeAdapter()
    req = PlaceOrderRequest(
        order_id="o1",
        client_oid=make_client_oid(),
        symbol=SYMBOL,
        side=Side.BUY,
        order_type=OrderType.LIMIT,
        quantity=Decimal("10"),
        price=Decimal("1.0005"),
    )
    await adapter.place_order(req)
    fill = await adapter.fill_order(req.client_oid, Decimal("4"), Decimal("1.0005"))
    state = await adapter.order_info(OrderRef("o1", req.client_oid))
    assert state.status is OrderStatus.PARTIALLY_FILLED
    assert state.filled_qty == Decimal("4")
    assert fill.quote_amount == Decimal("4.0020")
    event = await asyncio.wait_for(adapter.private_stream().__anext__(), timeout=1)
    assert event.kind == "fill" and event.fill == fill
    await adapter.fill_order(req.client_oid, Decimal("6"), Decimal("1.0005"))
    state = await adapter.order_info(OrderRef("o1", req.client_oid))
    assert state.status is OrderStatus.FILLED
    fills = await adapter.recent_fills(SYMBOL, start_time=datetime.now(UTC) - timedelta(days=1))
    assert len(fills) == 2


async def test_reject_timeout_and_missing_order():
    adapter = FakeAdapter()
    req = PlaceOrderRequest(
        order_id="o1",
        client_oid=make_client_oid(),
        symbol=SYMBOL,
        side=Side.BUY,
        order_type=OrderType.LIMIT,
        quantity=Decimal("10"),
        price=Decimal("1.0005"),
    )
    adapter.reject_next_place("40008", "insufficient balance")
    with pytest.raises(ExchangeRejected) as exc:
        await adapter.place_order(req)
    assert exc.value.code == "40008"
    adapter.timeout_next_place()
    with pytest.raises(ExchangeTransportError):
        await adapter.place_order(req)
    with pytest.raises(ExchangeRejected) as exc:
        await adapter.order_info(OrderRef("missing", "gbotmissing"))
    assert exc.value.code == "order_not_found"


async def test_market_stream_filters_symbol_and_close_ends_stream():
    adapter = FakeAdapter()
    adapter.set_ticker(Decimal("1.0008"))
    ticker = Ticker(
        SYMBOL,
        Decimal("1.0008"),
        Decimal("1.0007"),
        Decimal("1.0009"),
        Decimal("0"),
        Decimal("0"),
        datetime.now(UTC),
    )
    adapter.push_market(MarketEvent(kind="ticker", symbol=SYMBOL, ticker=ticker))

    async def first():
        async for event in adapter.market_stream(SYMBOL, ["ticker"]):
            return event
        return None

    event = await asyncio.wait_for(first(), timeout=1)
    assert event is not None and event.ticker == ticker

    async def drain():
        async for _ in adapter.market_stream(SYMBOL, ["ticker"]):
            pass

    task = asyncio.create_task(drain())
    await asyncio.sleep(0)
    await adapter.close()
    await asyncio.wait_for(task, timeout=1)
