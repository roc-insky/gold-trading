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


async def test_paper_fee_rate_charges_buy_in_base_and_sell_in_quote(session_factory, market):
    adapter = PaperAdapter(session_factory, market, fee_rate=Decimal("0.001"))
    await adapter.start()
    try:
        buy_oid = make_client_oid()
        buy_ack = await adapter.place_order(
            PlaceOrderRequest("fee-buy", buy_oid, SYMBOL, Side.BUY, OrderType.MARKET, Decimal("25"))
        )
        assert buy_ack.accepted
        buy_ref = OrderRef("fee-buy", buy_oid, buy_ack.exchange_order_id)
        buy = await adapter.order_info(buy_ref)
        buy_quote = Decimal("1.0009") * Decimal("25")
        buy_fee = (Decimal("25") * Decimal("0.001")).quantize(
            Decimal("0.0000000001"), rounding="ROUND_DOWN"
        )
        assert buy.status == OrderStatus.FILLED
        assert buy.fee == buy_fee == Decimal("0.025")
        assert buy.fee_currency == "USDGO"
        snap = await adapter.account_snapshot()
        assert snap.balance("USDGO").available == Decimal("25") - buy_fee
        assert snap.balance("USDGO").total == Decimal("25") - buy_fee
        assert snap.balance("USDT").total == Decimal("100") - buy_quote

        await adapter.feed.push(_ticker_event("1.0012"))
        sell_qty = Decimal("25") - buy_fee  # buy fee is charged in base asset
        sell_oid = make_client_oid()
        sell_ack = await adapter.place_order(
            PlaceOrderRequest("fee-sell", sell_oid, SYMBOL, Side.SELL, OrderType.MARKET, sell_qty)
        )
        assert sell_ack.accepted
        sell_ref = OrderRef("fee-sell", sell_oid, sell_ack.exchange_order_id)
        sell = await adapter.order_info(sell_ref)
        sell_quote = Decimal("1.0012") * sell_qty
        sell_fee = (sell_quote * Decimal("0.001")).quantize(
            Decimal("0.0000000001"), rounding="ROUND_DOWN"
        )
        assert sell.status == OrderStatus.FILLED
        assert sell.fee == sell_fee == Decimal("0.02500497")
        assert sell.fee_currency == "USDT"
        snap = await adapter.account_snapshot()
        assert snap.balance("USDGO").total == 0
        assert snap.balance("USDT").total == (Decimal("100") - buy_quote + sell_quote - sell_fee)

        fills = await adapter.recent_fills(SYMBOL, start_time=datetime(2000, 1, 1, tzinfo=UTC))
        assert [(f.side, f.fee, f.fee_currency) for f in fills] == [
            (Side.BUY, buy_fee, "USDGO"),
            (Side.SELL, sell_fee, "USDT"),
        ]
        rates = await adapter.fee_rates(SYMBOL)
        assert (rates.maker, rates.taker) == (Decimal("0.001"), Decimal("0.001"))
    finally:
        await adapter.close()


async def test_paper_fee_rate_is_carried_in_private_events(session_factory, market):
    adapter = PaperAdapter(session_factory, market, fee_rate=Decimal("0.001"))
    await adapter.start()
    stream = adapter.private_stream()
    try:
        oid = make_client_oid()
        ack = await adapter.place_order(
            PlaceOrderRequest("fee-evt", oid, SYMBOL, Side.BUY, OrderType.MARKET, Decimal("25"))
        )
        assert ack.accepted
        placed = await asyncio.wait_for(anext(stream), timeout=2)
        assert placed.kind == "order"
        events = [await asyncio.wait_for(anext(stream), timeout=2) for _ in range(2)]
        assert events[0].kind == "order"
        assert events[0].order is not None
        assert events[0].order.fee == Decimal("0.025")
        assert events[0].order.fee_currency == "USDGO"
        assert events[1].kind == "fill"
        assert events[1].fill is not None
        assert events[1].fill.fee == Decimal("0.025")
        assert events[1].fill.fee_currency == "USDGO"
    finally:
        await stream.aclose()
        await adapter.close()


async def test_paper_fee_rate_zero_restores_fee_free_balances(session_factory, market):
    adapter = PaperAdapter(session_factory, market, fee_rate=Decimal("0"))
    await adapter.start()
    try:
        oid = make_client_oid()
        ack = await adapter.place_order(
            PlaceOrderRequest("free-buy", oid, SYMBOL, Side.BUY, OrderType.MARKET, Decimal("25"))
        )
        assert ack.accepted
        order = await adapter.order_info(OrderRef("free-buy", oid, ack.exchange_order_id))
        assert order.fee == 0
        assert order.fee_currency == "USDGO"
        snap = await adapter.account_snapshot()
        assert snap.balance("USDGO").total == Decimal("25")
        assert snap.balance("USDT").total == Decimal("100") - Decimal("1.0009") * Decimal("25")
        rates = await adapter.fee_rates(SYMBOL)
        assert (rates.maker, rates.taker) == (0, 0)
    finally:
        await adapter.close()


async def test_paper_fee_rounds_down_to_ten_decimals(session_factory, market):
    adapter = PaperAdapter(session_factory, market, fee_rate=Decimal("0.00123456789"))
    await adapter.start()
    try:
        oid = make_client_oid()
        ack = await adapter.place_order(
            PlaceOrderRequest("round-buy", oid, SYMBOL, Side.BUY, OrderType.MARKET, Decimal("25"))
        )
        assert ack.accepted
        order = await adapter.order_info(OrderRef("round-buy", oid, ack.exchange_order_id))
        # 25 * 0.00123456789 = 0.03086419725 -> rounded down to 10 decimal places.
        assert order.fee == Decimal("0.0308641972")
        snap = await adapter.account_snapshot()
        assert snap.balance("USDGO").total == Decimal("25") - Decimal("0.0308641972")
    finally:
        await adapter.close()


@pytest.mark.parametrize(
    "fee_rate",
    [
        Decimal("-0.01"),
        Decimal("0.0500000001"),
        Decimal("NaN"),
        Decimal("Infinity"),
    ],
)
def test_paper_adapter_rejects_out_of_range_fee_rate(session_factory, fee_rate):
    from tests.support.fake_market import FakeMarket

    market = FakeMarket()
    try:
        with pytest.raises(ValueError, match="fee_rate 必须在 0 到 0.05 之间"):
            PaperAdapter(session_factory, market, fee_rate=fee_rate)
    finally:
        asyncio.run(market.close())


@pytest.mark.parametrize("fee_rate", [Decimal("0"), Decimal("0.05")])
async def test_paper_adapter_accepts_fee_rate_boundaries(session_factory, market, fee_rate):
    adapter = PaperAdapter(session_factory, market, fee_rate=fee_rate)
    await adapter.start()
    try:
        rates = await adapter.fee_rates(SYMBOL)
        assert (rates.maker, rates.taker) == (fee_rate, fee_rate)
    finally:
        await adapter.close()
