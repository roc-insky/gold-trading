"""Integration tests for PaperAdapter: ledger persistence, matching, plans, events."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from decimal import Decimal

import pytest

from gridbot.domain.types import (
    CancelOrderRequest,
    MarketEvent,
    OrderRef,
    OrderStatus,
    OrderType,
    PlaceOrderRequest,
    PlanOrderRequest,
    ReplaceOrderRequest,
    Side,
    Ticker,
)
from gridbot.execution.paper import PaperAdapter
from gridbot.execution.protocol import ExchangeRejected, make_client_oid
from tests.support.fake_market import DEFAULT_SYMBOL, FakeMarket

SYMBOL = DEFAULT_SYMBOL


def _ticker(last: str, *, bid: str | None = None, ask: str | None = None) -> Ticker:
    return Ticker(
        symbol=SYMBOL,
        last=Decimal(last),
        bid=Decimal(last if bid is None else bid),
        ask=Decimal(last if ask is None else ask),
        high_24h=Decimal("0"),
        low_24h=Decimal("0"),
        ts=datetime.now(UTC),
    )


def _ticker_event(last: str, *, bid: str | None = None, ask: str | None = None) -> MarketEvent:
    return MarketEvent("ticker", SYMBOL, ticker=_ticker(last, bid=bid, ask=ask))


@pytest.fixture
async def market():
    fake = FakeMarket()
    yield fake
    await fake.close()


@pytest.fixture
async def paper(session_factory, market):
    adapter = PaperAdapter(session_factory, market)
    await adapter.start()
    yield adapter
    await adapter.close()


async def test_limit_buy_rests_then_fills_on_ask_touch(paper):
    oid = make_client_oid()
    ack = await paper.place_order(
        PlaceOrderRequest(
            "o1",
            oid,
            SYMBOL,
            Side.BUY,
            OrderType.LIMIT,
            Decimal("25"),
            price=Decimal("1.0007"),
        )
    )
    assert ack.accepted and ack.exchange_order_id

    ref = OrderRef("o1", oid, ack.exchange_order_id)
    st = await paper.order_info(ref)
    assert st.status == OrderStatus.OPEN

    snap = await paper.account_snapshot()
    assert snap.balance("USDT").available == Decimal("100") - Decimal("1.0007") * 25
    assert snap.balance("USDT").frozen == Decimal("1.0007") * 25
    assert snap.balance("USDGO").total == 0

    await paper.feed.push(_ticker_event("1.0007"))

    st = await paper.order_info(ref)
    assert st.status == OrderStatus.FILLED
    assert st.filled_qty == Decimal("25")
    assert st.avg_fill_price == Decimal("1.0007")

    snap = await paper.account_snapshot()
    assert snap.balance("USDGO").total == Decimal("25")
    assert snap.balance("USDT").total == Decimal("100") - Decimal("1.0007") * 25
    assert snap.balance("USDT").frozen == 0


async def test_limit_sell_rests_then_fills_on_bid_touch_and_cancel_releases_frozen(paper):
    # Acquire base asset at the default ask (1.0009).
    buy_ack = await paper.place_order(
        PlaceOrderRequest(
            "b1",
            make_client_oid(),
            SYMBOL,
            Side.BUY,
            OrderType.MARKET,
            Decimal("25"),
        )
    )
    assert buy_ack.accepted

    oid = make_client_oid()
    ack = await paper.place_order(
        PlaceOrderRequest(
            "s1",
            oid,
            SYMBOL,
            Side.SELL,
            OrderType.LIMIT,
            Decimal("10"),
            price=Decimal("1.0009"),
        )
    )
    assert ack.accepted
    ref = OrderRef("s1", oid, ack.exchange_order_id)
    assert (await paper.order_info(ref)).status == OrderStatus.OPEN

    snap = await paper.account_snapshot()
    assert snap.balance("USDGO").available == Decimal("15")
    assert snap.balance("USDGO").frozen == Decimal("10")

    await paper.feed.push(_ticker_event("1.0009", bid="1.0009", ask="1.0010"))

    st = await paper.order_info(ref)
    assert st.status == OrderStatus.FILLED
    assert st.avg_fill_price == Decimal("1.0009")
    snap = await paper.account_snapshot()
    assert snap.balance("USDGO").total == Decimal("15")
    assert snap.balance("USDGO").frozen == 0
    assert snap.balance("USDT").total == (
        Decimal("100") - Decimal("25") * Decimal("1.0009") + Decimal("10") * Decimal("1.0009")
    )

    # A resting sell that is canceled releases its frozen base quantity.
    cancel_oid = make_client_oid()
    cancel_ack = await paper.place_order(
        PlaceOrderRequest(
            "s2",
            cancel_oid,
            SYMBOL,
            Side.SELL,
            OrderType.LIMIT,
            Decimal("5"),
            price=Decimal("1.0011"),
        )
    )
    assert cancel_ack.accepted
    snap = await paper.account_snapshot()
    assert snap.balance("USDGO").available == Decimal("10")
    assert snap.balance("USDGO").frozen == Decimal("5")

    cack = await paper.cancel_order(
        CancelOrderRequest(
            SYMBOL,
            OrderRef("s2", cancel_oid, cancel_ack.exchange_order_id),
        )
    )
    assert cack.accepted
    snap = await paper.account_snapshot()
    assert snap.balance("USDGO").available == Decimal("15")
    assert snap.balance("USDGO").frozen == 0
    st2 = await paper.order_info(OrderRef("s2", cancel_oid, cancel_ack.exchange_order_id))
    assert st2.status == OrderStatus.CANCELED


async def test_market_sell_fills_at_bid(paper):
    await paper.place_order(
        PlaceOrderRequest(
            "b1",
            make_client_oid(),
            SYMBOL,
            Side.BUY,
            OrderType.MARKET,
            Decimal("20"),
        )
    )
    oid = make_client_oid()
    ack = await paper.place_order(
        PlaceOrderRequest(
            "s1",
            oid,
            SYMBOL,
            Side.SELL,
            OrderType.MARKET,
            Decimal("10"),
        )
    )
    assert ack.accepted
    assert ack.status == OrderStatus.FILLED
    st = await paper.order_info(OrderRef("s1", oid, ack.exchange_order_id))
    assert st.status == OrderStatus.FILLED
    assert st.avg_fill_price == Decimal("1.0007")

    snap = await paper.account_snapshot()
    assert snap.balance("USDGO").total == Decimal("10")
    assert snap.balance("USDT").total == (
        Decimal("100") - Decimal("20") * Decimal("1.0009") + Decimal("10") * Decimal("1.0007")
    )


async def test_plan_order_triggers_child_and_plan_sub_orders(paper):
    oid = make_client_oid()
    req = PlanOrderRequest(
        "p1",
        oid,
        SYMBOL,
        Side.BUY,
        OrderType.LIMIT,
        Decimal("1.0004"),
        Decimal("25"),
        "market_price",
        Decimal("1.0003"),
    )
    ack = await paper.place_plan_order(req)
    assert ack.accepted and ack.exchange_order_id

    ref = OrderRef("p1", oid, ack.exchange_order_id)
    st = await paper.order_info(ref, is_plan=True)
    assert st.is_plan and st.status == OrderStatus.OPEN
    assert await paper.plan_sub_orders(ref) == []
    snap = await paper.account_snapshot()
    assert snap.balance("USDT").frozen == Decimal("1.0004") * 25

    # Default last is 1.0008, above the buy trigger, so nothing happens yet.
    assert (await paper.order_info(ref, is_plan=True)).status == OrderStatus.OPEN

    await paper.feed.push(_ticker_event("1.0003"))

    st = await paper.order_info(ref, is_plan=True)
    assert st.status == OrderStatus.FILLED
    subs = await paper.plan_sub_orders(ref)
    assert len(subs) == 1
    child = subs[0]
    assert child.is_plan is False
    assert child.parent_exchange_order_id == ack.exchange_order_id
    assert child.side == Side.BUY
    assert child.order_type == OrderType.LIMIT
    assert child.price == Decimal("1.0004")
    assert child.quantity == Decimal("25")
    assert child.status == OrderStatus.FILLED
    assert child.filled_qty == Decimal("25")

    snap = await paper.account_snapshot()
    assert snap.balance("USDGO").total == Decimal("25")
    assert snap.balance("USDT").total == Decimal("100") - Decimal("1.0004") * 25
    assert snap.balance("USDT").frozen == 0


async def test_ledger_and_open_orders_persist_across_restart(session_factory, market):
    first = PaperAdapter(session_factory, market, initial_usdt=Decimal("100"))
    await first.start()
    oid = make_client_oid()
    ack = await first.place_order(
        PlaceOrderRequest(
            "o1",
            oid,
            SYMBOL,
            Side.BUY,
            OrderType.LIMIT,
            Decimal("25"),
            price=Decimal("1.0005"),
        )
    )
    assert ack.accepted
    await first.close()

    second = PaperAdapter(
        session_factory,
        market,
        initial_usdt=Decimal("999"),
        initial_usdgo=Decimal("999"),
    )
    await second.start()
    try:
        snap = await second.account_snapshot()
        assert snap.balance("USDT").available == Decimal("100") - Decimal("1.0005") * 25
        assert snap.balance("USDT").frozen == Decimal("1.0005") * 25
        assert snap.balance("USDGO").total == 0
        open_orders = await second.open_orders(SYMBOL)
        assert [o.client_oid for o in open_orders] == [oid]
        st = await second.order_info(OrderRef("o1", oid, ack.exchange_order_id))
        assert st.status == OrderStatus.OPEN
    finally:
        await second.close()


async def test_private_stream_emits_order_and_fill_events(paper):
    stream = paper.private_stream()
    oid = make_client_oid()
    ack = await paper.place_order(
        PlaceOrderRequest(
            "o1",
            oid,
            SYMBOL,
            Side.BUY,
            OrderType.LIMIT,
            Decimal("25"),
            price=Decimal("1.0007"),
        )
    )
    assert ack.accepted

    placed = await asyncio.wait_for(anext(stream), timeout=2)
    assert placed.kind == "order"
    assert placed.order is not None
    assert placed.order.client_oid == oid
    assert placed.order.status == OrderStatus.OPEN

    await paper.feed.push(_ticker_event("1.0007"))

    events = []
    for _ in range(2):
        events.append(await asyncio.wait_for(anext(stream), timeout=2))
    assert events[0].kind == "order"
    assert events[0].order is not None
    assert events[0].order.status == OrderStatus.FILLED
    assert events[1].kind == "fill"
    assert events[1].fill is not None
    assert events[1].fill.exchange_order_id == ack.exchange_order_id
    assert events[1].fill.client_oid == oid
    assert events[1].fill.price == Decimal("1.0007")
    assert events[1].fill.quantity == Decimal("25")
    assert events[1].fill.fee == 0
    await stream.aclose()


async def test_rejects_insufficient_balance_and_supports_replace(paper):
    with pytest.raises(ExchangeRejected) as exc:
        await paper.place_order(
            PlaceOrderRequest(
                "big",
                make_client_oid(),
                SYMBOL,
                Side.BUY,
                OrderType.LIMIT,
                Decimal("1000"),
                price=Decimal("1.0005"),
            )
        )
    assert exc.value.code == "insufficient_balance"

    oid = make_client_oid()
    ack = await paper.place_order(
        PlaceOrderRequest(
            "o1",
            oid,
            SYMBOL,
            Side.BUY,
            OrderType.LIMIT,
            Decimal("10"),
            price=Decimal("1.0005"),
        )
    )
    assert ack.accepted

    new_oid = make_client_oid()
    rack = await paper.replace_order(
        ReplaceOrderRequest(
            SYMBOL,
            OrderRef("o1", oid, ack.exchange_order_id),
            new_oid,
            Decimal("1.0006"),
            Decimal("20"),
        )
    )
    assert rack.accepted
    assert rack.client_oid == new_oid and rack.exchange_order_id
    old = await paper.order_info(OrderRef("o1", oid, ack.exchange_order_id))
    assert old.status == OrderStatus.CANCELED
    new = await paper.order_info(OrderRef("r1", new_oid, rack.exchange_order_id))
    assert new.status == OrderStatus.OPEN
    assert new.price == Decimal("1.0006")
    assert new.quantity == Decimal("20")
    snap = await paper.account_snapshot()
    assert snap.balance("USDT").frozen == Decimal("1.0006") * 20
    assert snap.balance("USDT").available == Decimal("100") - Decimal("1.0006") * 20

    with pytest.raises(ExchangeRejected) as exc2:
        await paper.cancel_order(CancelOrderRequest(SYMBOL, OrderRef("missing", make_client_oid())))
    assert exc2.value.code == "order_not_found"
