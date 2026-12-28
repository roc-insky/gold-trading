import dataclasses
from datetime import UTC, datetime
from decimal import Decimal

import pytest

from gridbot.domain.types import (
    AccountSnapshot,
    Balance,
    BookLevel,
    Capabilities,
    FillState,
    Intent,
    IntentKind,
    Mode,
    OrderBook,
    OrderRef,
    OrderState,
    OrderStatus,
    OrderType,
    Side,
    SymbolRules,
    Target,
    TimeInForce,
    Trigger,
)


def test_orderbook_best_and_missing_balance():
    ob = OrderBook(
        "USDGO/USDT",
        (BookLevel(Decimal("1.0008"), Decimal("10")),),
        (BookLevel(Decimal("1.0009"), Decimal("5")),),
        datetime.now(UTC),
    )
    assert ob.best_bid == Decimal("1.0008") and ob.best_ask == Decimal("1.0009")
    snap = AccountSnapshot(balances=(), fetched_at=datetime.now(UTC))
    assert snap.balance("USDGO").total == Decimal("0")


def test_intent_is_frozen_and_has_defaults():
    i = Intent(
        id="i1",
        strategy_run_id="r1",
        created_at=datetime.now(UTC),
        kind=IntentKind.PLACE_ORDER,
        symbol="USDGO/USDT",
    )
    with pytest.raises(dataclasses.FrozenInstanceError):
        i.symbol = "X"
    assert i.metadata == {}


def test_orderbook_empty_side_has_no_best():
    ob = OrderBook("USDGO/USDT", (), (), datetime.now(UTC))
    assert ob.best_bid is None and ob.best_ask is None


def test_balance_total_and_lookup():
    available = Balance("USDGO", Decimal("1.5"), Decimal("0.5"))
    assert available.total == Decimal("2.0")
    snap = AccountSnapshot(balances=(available,), fetched_at=datetime.now(UTC))
    assert snap.balance("USDGO") is available


def test_enum_values_are_lowercase_db_strings():
    assert Side.BUY.value == "buy" and Side.SELL.value == "sell"
    assert OrderStatus.PARTIALLY_FILLED.value == "partially_filled"
    assert TimeInForce.GTC.value == "gtc"
    assert IntentKind.PLACE_PLAN_ORDER.value == "place_plan_order"
    assert Mode.LIVE.value == "live" and Mode.PAPER.value == "paper"
    assert isinstance(Side.BUY, str)


def test_defaults_for_capabilities_and_requests():
    caps = Capabilities()
    assert caps.ws_public is True
    assert (
        caps.plan_orders
        is caps.cancel_replace
        is caps.batch_orders
        is caps.ws_private
        is caps.plan_sub_orders
        is False
    )
    now = datetime.now(UTC)
    rules = SymbolRules(
        "USDGO/USDT",
        "USDGO",
        "USDT",
        Decimal("0.0001"),
        4,
        4,
        Decimal("1"),
        Decimal("0"),
        Decimal("20000000"),
        Decimal("1000"),
    )
    assert rules.price_tick == Decimal("0.0001")
    ref = OrderRef(order_id="o1", client_oid="gbot1")
    assert ref.exchange_order_id is None
    assert Target() == Target(order_ref=None, intent_id=None)
    assert Trigger("price", Decimal("1.0007")).trigger_price == Decimal("1.0007")
    fill = FillState(
        exchange_trade_id="t1",
        exchange_order_id="e1",
        client_oid="gbot1",
        symbol="USDGO/USDT",
        side=Side.BUY,
        price=Decimal("1.0007"),
        quantity=Decimal("25"),
        quote_amount=Decimal("25.0175"),
        fee=Decimal("0"),
        fee_currency="USDGO",
        filled_at=now,
    )
    assert fill.side is Side.BUY
    state = OrderState(
        exchange_order_id="e1",
        client_oid="gbot1",
        symbol="USDGO/USDT",
        side=Side.BUY,
        order_type=OrderType.LIMIT,
        price=Decimal("1.0007"),
        quantity=Decimal("25"),
        filled_qty=Decimal("0"),
        avg_fill_price=Decimal("0"),
        fee=Decimal("0"),
        fee_currency="USDGO",
        status=OrderStatus.OPEN,
        exchange_status="live",
        created_at=now,
        updated_at=now,
    )
    assert state.is_plan is False and state.parent_exchange_order_id is None
