"""Integration tests for OrderManager: reservations, fills, plan orders, recovery."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from uuid import uuid4

import pytest
from sqlalchemy import func, select

from gridbot.db.defaults import ensure_defaults
from gridbot.db.models import (
    Balance,
    Fill,
    IntentRow,
    Order,
    PositionState,
    Reservation,
    StrategyRun,
    SystemLog,
)
from gridbot.domain.types import (
    CancelAction,
    CancelOrdersAction,
    FillState,
    Mode,
    ModifyPlanAction,
    OrderRef,
    OrderStatus,
    OrderType,
    PlaceAction,
    PlaceOrderRequest,
    PlacePlanAction,
    ReplaceAction,
    ResolvedOrder,
    Side,
    TimeInForce,
    Trigger,
)
from gridbot.execution.orders import OrderManager
from gridbot.execution.protocol import CLIENT_OID_PREFIX
from gridbot.risk import RiskLimits, RiskManager
from tests.support.fake_adapter import FakeAdapter

D = Decimal
MODE = Mode.PAPER
SYMBOL = "USDGO/USDT"
PRICE = D("1.0007")
REFERENCE = D("1.0008")
NOTIONAL = D("25")
QTY = D("24.9825")


class MutableClock:
    def __init__(self, now: datetime) -> None:
        self.now = now

    def __call__(self) -> datetime:
        return self.now

    def advance(self, **kwargs: float) -> None:
        self.now += timedelta(**kwargs)


@pytest.fixture
def clock() -> MutableClock:
    return MutableClock(datetime(2026, 1, 1, 12, 0, tzinfo=UTC))


@pytest.fixture
def adapter(clock: MutableClock) -> FakeAdapter:
    return FakeAdapter(clock=clock)


@pytest.fixture
async def risk(session_factory, clock: MutableClock) -> RiskManager:
    return RiskManager(session_factory, clock=clock)


@pytest.fixture
async def seeded(session_factory):
    async with session_factory() as session:
        await ensure_defaults(session)
        session.add_all(
            [
                Balance(mode=MODE.value, asset="USDGO", available=D("0"), frozen=D("0")),
                Balance(mode=MODE.value, asset="USDT", available=D("1000"), frozen=D("0")),
                StrategyRun(
                    id="r1",
                    strategy_type="grid",
                    symbol=SYMBOL,
                    mode=MODE.value,
                    status="running",
                ),
                StrategyRun(
                    id="r2",
                    strategy_type="grid",
                    symbol=SYMBOL,
                    mode=MODE.value,
                    status="running",
                ),
            ]
        )
        await session.commit()


@pytest.fixture
def orders(adapter, risk, session_factory, clock, seeded) -> OrderManager:
    return OrderManager(
        adapter,
        risk,
        session_factory,
        clock=clock,
        unknown_order_grace_s=60,
    )


async def new_intent(
    session_factory,
    *,
    run_id: str = "r1",
    kind: str = "place_order",
) -> str:
    intent_id = str(uuid4())
    async with session_factory() as session:
        session.add(
            IntentRow(
                id=intent_id,
                run_id=run_id,
                kind=kind,
                symbol=SYMBOL,
                status="received",
            )
        )
        await session.commit()
    return intent_id


def buy_action(
    intent_id: str,
    *,
    notional: Decimal = NOTIONAL,
    price: Decimal = PRICE,
    quantity: Decimal = QTY,
) -> PlaceAction:
    resolved = ResolvedOrder(
        intent_id=intent_id,
        symbol=SYMBOL,
        side=Side.BUY,
        order_type=OrderType.LIMIT,
        price=price,
        quantity=quantity,
        quote_amount=notional,
        time_in_force=TimeInForce.GTC,
        purpose="grid_buy",
    )
    return PlaceAction(intent_id=intent_id, order=resolved)


def plan_action(
    intent_id: str,
    *,
    notional: Decimal = NOTIONAL,
    price: Decimal = PRICE,
    quantity: Decimal = QTY,
    trigger_price: Decimal | None = None,
) -> PlacePlanAction:
    resolved = ResolvedOrder(
        intent_id=intent_id,
        symbol=SYMBOL,
        side=Side.BUY,
        order_type=OrderType.LIMIT,
        price=price,
        quantity=quantity,
        quote_amount=notional,
        time_in_force=TimeInForce.GTC,
        purpose="grid_plan",
        is_plan=True,
        trigger=Trigger(
            "mark_price",
            trigger_price if trigger_price is not None else D("1.0008"),
        ),
    )
    return PlacePlanAction(intent_id=intent_id, order=resolved)


async def load_order(session_factory, order_id: str) -> Order | None:
    async with session_factory() as session:
        return await session.get(Order, order_id)


async def load_reservation(session_factory, order_id: str) -> Reservation | None:
    async with session_factory() as session:
        return (
            await session.execute(select(Reservation).where(Reservation.order_id == order_id))
        ).scalar_one_or_none()


async def load_intent(session_factory, intent_id: str) -> IntentRow | None:
    async with session_factory() as session:
        return await session.get(IntentRow, intent_id)


async def count_rows(session_factory, model) -> int:
    async with session_factory() as session:
        return int(await session.scalar(select(func.count()).select_from(model)) or 0)


async def test_place_limit_buy_reserves_and_opens(
    orders: OrderManager, adapter: FakeAdapter, session_factory, clock: MutableClock
) -> None:
    intent_id = await new_intent(session_factory)
    out = await orders.place(
        buy_action(intent_id), run_id="r1", mode=MODE, reference_price=REFERENCE
    )
    assert out.ok
    assert out.status == OrderStatus.OPEN
    assert out.order_id is not None

    order = await load_order(session_factory, out.order_id)
    assert order is not None
    assert order.status == OrderStatus.OPEN.value
    assert order.client_oid.startswith(CLIENT_OID_PREFIX)
    assert order.exchange_order_id is not None
    assert order.quote_amount == NOTIONAL
    assert order.submitted_at is not None

    reservation = await load_reservation(session_factory, order.id)
    assert reservation is not None
    assert reservation.state == "active"
    assert reservation.amount == NOTIONAL
    assert reservation.consumed_amount == D("0")

    intent = await load_intent(session_factory, intent_id)
    assert intent is not None and intent.status == "submitted"

    state = await adapter.order_info(OrderRef(order.id, order.client_oid, order.exchange_order_id))
    assert state.status == OrderStatus.OPEN
    assert state.quantity == QTY
    assert state.price == PRICE


async def test_risk_rejection_leaves_no_order_or_reservation(
    orders: OrderManager, risk: RiskManager, session_factory
) -> None:
    result = await risk.update_limits(
        RiskLimits(
            per_order_cap=D("30"),
            exposure_cap=D("20"),
            buy_cumulative_cap=D("300"),
            window_hours=24,
        ),
        reference_price=REFERENCE,
    )
    assert result.ok
    intent_id = await new_intent(session_factory)
    out = await orders.place(
        buy_action(intent_id), run_id="r1", mode=MODE, reference_price=REFERENCE
    )
    assert not out.ok
    assert out.error_code == "risk_exposure_cap"
    assert await count_rows(session_factory, Order) == 0
    assert await count_rows(session_factory, Reservation) == 0
    intent = await load_intent(session_factory, intent_id)
    assert intent is not None and intent.status == "received"


async def test_exchange_rejection_releases_reservation(
    orders: OrderManager, adapter: FakeAdapter, session_factory
) -> None:
    adapter.reject_next_place("40008", "insufficient balance")
    intent_id = await new_intent(session_factory)
    out = await orders.place(
        buy_action(intent_id), run_id="r1", mode=MODE, reference_price=REFERENCE
    )
    assert not out.ok
    assert out.error_code == "40008"
    assert out.order_id is not None
    order = await load_order(session_factory, out.order_id)
    assert order is not None
    assert order.status == OrderStatus.REJECTED.value
    assert order.exchange_status == "40008"
    assert order.terminal_at is not None
    reservation = await load_reservation(session_factory, order.id)
    assert reservation is not None and reservation.state == "released"
    intent = await load_intent(session_factory, intent_id)
    assert intent is not None
    assert intent.status == "failed"
    assert intent.reject_code == "40008"


async def test_timeout_marks_unknown_and_recover(
    orders: OrderManager,
    adapter: FakeAdapter,
    session_factory,
    clock: MutableClock,
) -> None:
    adapter.timeout_next_place()
    intent_id = await new_intent(session_factory)
    out = await orders.place(
        buy_action(intent_id), run_id="r1", mode=MODE, reference_price=REFERENCE
    )
    assert not out.ok
    assert out.error_code == "transport_unknown"
    assert out.order_id is not None
    order = await load_order(session_factory, out.order_id)
    assert order is not None
    assert order.status == OrderStatus.UNKNOWN.value
    reservation = await load_reservation(session_factory, order.id)
    assert reservation is not None and reservation.state == "active"

    clock.advance(seconds=61)
    recovered = await orders.recover_unknown(mode=MODE)
    assert recovered == 1
    order = await load_order(session_factory, out.order_id)
    assert order is not None
    assert order.status == OrderStatus.REJECTED.value
    reservation = await load_reservation(session_factory, order.id)
    assert reservation is not None and reservation.state == "released"
    intent = await load_intent(session_factory, intent_id)
    assert intent is not None and intent.status == "failed"

    async with session_factory() as session:
        log = (
            await session.execute(
                select(SystemLog).where(
                    SystemLog.source == "audit",
                    SystemLog.message == "unknown_order_expired",
                )
            )
        ).scalar_one_or_none()
    assert log is not None


async def test_recover_unknown_confirms_open_order(
    orders: OrderManager,
    adapter: FakeAdapter,
    session_factory,
    clock: MutableClock,
) -> None:
    adapter.timeout_next_place()
    intent_id = await new_intent(session_factory)
    out = await orders.place(
        buy_action(intent_id), run_id="r1", mode=MODE, reference_price=REFERENCE
    )
    assert out.order_id is not None
    order = await load_order(session_factory, out.order_id)
    assert order is not None

    # The exchange accepted the order even though the client timed out.
    ack = await adapter.place_order(
        PlaceOrderRequest(
            order_id=order.id,
            client_oid=order.client_oid,
            symbol=SYMBOL,
            side=Side.BUY,
            order_type=OrderType.LIMIT,
            quantity=QTY,
            price=PRICE,
            time_in_force=TimeInForce.GTC,
            purpose="grid_buy",
        )
    )

    clock.advance(seconds=61)
    recovered = await orders.recover_unknown(mode=MODE)
    assert recovered == 1
    order = await load_order(session_factory, out.order_id)
    assert order is not None
    assert order.status == OrderStatus.OPEN.value
    assert order.exchange_order_id == ack.exchange_order_id
    reservation = await load_reservation(session_factory, order.id)
    assert reservation is not None and reservation.state == "active"


async def test_partial_fill_consumes_reservation_and_updates_intent(
    orders: OrderManager,
    adapter: FakeAdapter,
    session_factory,
    clock: MutableClock,
) -> None:
    intent_id = await new_intent(session_factory)
    out = await orders.place(
        buy_action(intent_id), run_id="r1", mode=MODE, reference_price=REFERENCE
    )
    assert out.order_id is not None
    order = await load_order(session_factory, out.order_id)
    assert order is not None

    fill1 = FillState(
        exchange_trade_id="fill-1",
        exchange_order_id=order.exchange_order_id or "",
        client_oid=order.client_oid,
        symbol=SYMBOL,
        side=Side.BUY,
        price=PRICE,
        quantity=D("9.993"),
        quote_amount=D("10"),
        fee=D("0"),
        fee_currency="USDGO",
        filled_at=clock(),
    )
    await orders.apply_fill(fill1, mode=MODE)

    order = await load_order(session_factory, out.order_id)
    assert order is not None
    assert order.status == OrderStatus.PARTIALLY_FILLED.value
    assert order.filled_qty == D("9.993")
    reservation = await load_reservation(session_factory, order.id)
    assert reservation is not None
    assert reservation.state == "active"
    assert reservation.consumed_amount == D("10")
    intent = await load_intent(session_factory, intent_id)
    assert intent is not None and intent.status == "partially_filled"
    async with session_factory() as session:
        position = await session.get(PositionState, (MODE.value, SYMBOL))
    assert position is not None
    assert position.robot_qty == D("9.993")
    assert position.robot_cost == D("10")

    fill2 = FillState(
        exchange_trade_id="fill-2",
        exchange_order_id=order.exchange_order_id or "",
        client_oid=order.client_oid,
        symbol=SYMBOL,
        side=Side.BUY,
        price=PRICE,
        quantity=D("14.9895"),
        quote_amount=D("14.99998775"),
        fee=D("0"),
        fee_currency="USDGO",
        filled_at=clock(),
    )
    await orders.apply_fill(fill2, mode=MODE)

    order = await load_order(session_factory, out.order_id)
    assert order is not None
    assert order.status == OrderStatus.FILLED.value
    assert order.filled_qty == QTY
    assert order.terminal_at is not None
    reservation = await load_reservation(session_factory, order.id)
    assert reservation is not None
    assert reservation.state == "consumed"
    assert reservation.consumed_amount == D("24.99998775")
    intent = await load_intent(session_factory, intent_id)
    assert intent is not None and intent.status == "executed"
    async with session_factory() as session:
        position = await session.get(PositionState, (MODE.value, SYMBOL))
    assert position is not None
    assert position.robot_qty == QTY
    assert position.robot_cost == D("24.99998775")
    assert await count_rows(session_factory, Fill) == 2


async def test_apply_fill_is_idempotent(
    orders: OrderManager, session_factory, clock: MutableClock
) -> None:
    intent_id = await new_intent(session_factory)
    out = await orders.place(
        buy_action(intent_id), run_id="r1", mode=MODE, reference_price=REFERENCE
    )
    assert out.order_id is not None
    order = await load_order(session_factory, out.order_id)
    assert order is not None
    fill = FillState(
        exchange_trade_id="fill-idem",
        exchange_order_id=order.exchange_order_id or "",
        client_oid=order.client_oid,
        symbol=SYMBOL,
        side=Side.BUY,
        price=PRICE,
        quantity=D("9.993"),
        quote_amount=D("10"),
        fee=D("0"),
        fee_currency="USDGO",
        filled_at=clock(),
    )
    first = await orders.apply_fill(fill, mode=MODE)
    second = await orders.apply_fill(fill, mode=MODE)
    assert first == second == out.order_id
    order = await load_order(session_factory, out.order_id)
    assert order is not None
    assert order.filled_qty == D("9.993")
    assert await count_rows(session_factory, Fill) == 1
    reservation = await load_reservation(session_factory, order.id)
    assert reservation is not None and reservation.consumed_amount == D("10")


async def test_cancel_releases_remaining_reservation(
    orders: OrderManager, adapter: FakeAdapter, session_factory
) -> None:
    intent_id = await new_intent(session_factory)
    out = await orders.place(
        buy_action(intent_id), run_id="r1", mode=MODE, reference_price=REFERENCE
    )
    assert out.order_id is not None
    order = await load_order(session_factory, out.order_id)
    assert order is not None
    shift = await orders.cancel(
        CancelAction(
            intent_id=await new_intent(session_factory, kind="cancel_order"),
            symbol=SYMBOL,
            ref=OrderRef(order.id, order.client_oid, order.exchange_order_id),
        ),
        mode=MODE,
    )
    assert shift.ok
    assert shift.status == OrderStatus.CANCELED
    order = await load_order(session_factory, out.order_id)
    assert order is not None and order.status == OrderStatus.CANCELED.value
    reservation = await load_reservation(session_factory, order.id)
    assert reservation is not None and reservation.state == "released"
    state = await adapter.order_info(OrderRef(order.id, order.client_oid, order.exchange_order_id))
    assert state.status == OrderStatus.CANCELED


async def test_plan_order_child_fill_consumes_parent_reservation(
    orders: OrderManager,
    adapter: FakeAdapter,
    session_factory,
    clock: MutableClock,
) -> None:
    intent_id = await new_intent(session_factory, kind="place_plan_order")
    out = await orders.place(
        plan_action(intent_id), run_id="r1", mode=MODE, reference_price=REFERENCE
    )
    assert out.ok and out.status == OrderStatus.OPEN
    assert out.order_id is not None
    parent = await load_order(session_factory, out.order_id)
    assert parent is not None
    assert parent.is_plan is True
    assert parent.trigger_json == {"trigger_type": "mark_price", "trigger_price": "1.0008"}
    parent_reservation = await load_reservation(session_factory, parent.id)
    assert parent_reservation is not None
    assert parent_reservation.state == "active"
    assert parent_reservation.amount == NOTIONAL
    plan_state = await adapter.order_info(
        OrderRef(parent.id, parent.client_oid, parent.exchange_order_id), is_plan=True
    )
    assert plan_state.trigger_price == D("1.0008")

    child_oid = "gbotchild-" + uuid4().hex[:8]
    child_open = adapter.add_sub_order(
        parent.client_oid,
        client_oid=child_oid,
        price=PRICE,
        quantity=QTY,
        status=OrderStatus.OPEN,
    )
    child_id = await orders.apply_order_state(child_open, mode=MODE)
    assert child_id is not None
    child = await load_order(session_factory, child_id)
    assert child is not None
    assert child.parent_order_id == parent.id
    assert child.is_plan is False
    assert child.status == OrderStatus.OPEN.value
    parent = await load_order(session_factory, parent.id)
    assert parent is not None and parent.status == OrderStatus.OPEN.value

    fill = FillState(
        exchange_trade_id="child-fill-1",
        exchange_order_id=child_open.exchange_order_id,
        client_oid=child_oid,
        symbol=SYMBOL,
        side=Side.BUY,
        price=PRICE,
        quantity=D("9.993"),
        quote_amount=D("10"),
        fee=D("0"),
        fee_currency="USDGO",
        filled_at=clock(),
    )
    await orders.apply_fill(fill, mode=MODE)
    parent_reservation = await load_reservation(session_factory, parent.id)
    assert parent_reservation is not None
    assert parent_reservation.state == "active"
    assert parent_reservation.consumed_amount == D("10")
    parent = await load_order(session_factory, parent.id)
    assert parent is not None and parent.status == OrderStatus.OPEN.value

    child_final = adapter.set_order_state(
        child_oid, OrderStatus.FILLED, filled_qty=QTY, push_event=False
    )
    # The child state carries the parent exchange id, as delivered over WS.
    await orders.apply_order_state(
        child_final,
        mode=MODE,
        parent_order_id=parent.id,
    )
    parent = await load_order(session_factory, parent.id)
    assert parent is not None
    assert parent.status == OrderStatus.FILLED.value
    assert parent.filled_qty == QTY
    assert parent.terminal_at is not None
    parent_reservation = await load_reservation(session_factory, parent.id)
    assert parent_reservation is not None
    assert parent_reservation.state == "released"
    assert parent_reservation.consumed_amount == D("10")
    intent = await load_intent(session_factory, intent_id)
    assert intent is not None and intent.status == "executed"


async def test_plan_child_resolved_via_parent_exchange_id(
    orders: OrderManager,
    adapter: FakeAdapter,
    session_factory,
) -> None:
    intent_id = await new_intent(session_factory, kind="place_plan_order")
    out = await orders.place(
        plan_action(intent_id), run_id="r1", mode=MODE, reference_price=REFERENCE
    )
    assert out.order_id is not None
    parent = await load_order(session_factory, out.order_id)
    assert parent is not None
    child = adapter.add_sub_order(
        parent.client_oid,
        client_oid="gbotchild-" + uuid4().hex[:8],
        price=PRICE,
        quantity=QTY,
        status=OrderStatus.FILLED,
    )
    assert child.parent_exchange_order_id == parent.exchange_order_id
    child_id = await orders.apply_order_state(child, mode=MODE)
    assert child_id is not None
    row = await load_order(session_factory, child_id)
    assert row is not None and row.parent_order_id == parent.id


async def test_modify_plan_increase_checks_limits_decrease_releases(
    orders: OrderManager, adapter: FakeAdapter, session_factory
) -> None:
    intent_id = await new_intent(session_factory, kind="place_plan_order")
    out = await orders.place(
        plan_action(intent_id), run_id="r1", mode=MODE, reference_price=REFERENCE
    )
    assert out.order_id is not None
    parent = await load_order(session_factory, out.order_id)
    assert parent is not None
    ref = OrderRef(parent.id, parent.client_oid, parent.exchange_order_id)

    increase = await orders.modify_plan(
        ModifyPlanAction(
            intent_id=await new_intent(session_factory, kind="modify_plan_order"),
            symbol=SYMBOL,
            ref=ref,
            price=D("1"),
            quantity=D("40"),
        ),
        mode=MODE,
        reference_price=REFERENCE,
    )
    assert not increase.ok
    assert increase.error_code == "risk_per_order_cap"
    parent = await load_order(session_factory, out.order_id)
    assert parent is not None
    assert parent.price == PRICE
    assert parent.quantity == QTY
    assert parent.quote_amount == NOTIONAL
    reservation = await load_reservation(session_factory, parent.id)
    assert reservation is not None
    assert reservation.amount == NOTIONAL
    assert reservation.state == "active"

    decrease = await orders.modify_plan(
        ModifyPlanAction(
            intent_id=await new_intent(session_factory, kind="modify_plan_order"),
            symbol=SYMBOL,
            ref=ref,
            price=D("1"),
            quantity=D("20"),
            trigger=Trigger("mark_price", D("1.0010")),
        ),
        mode=MODE,
        reference_price=REFERENCE,
    )
    assert decrease.ok
    parent = await load_order(session_factory, out.order_id)
    assert parent is not None
    assert parent.price == D("1")
    assert parent.quantity == D("20")
    assert parent.quote_amount == D("20")
    assert parent.trigger_json is not None
    assert parent.trigger_json["trigger_price"] == "1.0010"
    reservation = await load_reservation(session_factory, parent.id)
    assert reservation is not None
    assert reservation.amount == D("20")
    assert reservation.state == "active"
    state = await adapter.order_info(ref, is_plan=True)
    assert state.price == D("1")
    assert state.quantity == D("20")
    assert state.trigger_price == D("1.0010")


async def test_replace_cancels_old_and_places_new(
    orders: OrderManager,
    adapter: FakeAdapter,
    session_factory,
    monkeypatch,
) -> None:
    intent_id = await new_intent(session_factory)
    out = await orders.place(
        buy_action(intent_id), run_id="r1", mode=MODE, reference_price=REFERENCE
    )
    assert out.order_id is not None
    old = await load_order(session_factory, out.order_id)
    assert old is not None

    calls = {"place": 0, "cancel": 0}
    real_place = adapter.place_order
    real_cancel = adapter.cancel_order

    async def place_spy(req):
        calls["place"] += 1
        return await real_place(req)

    async def cancel_spy(req):
        calls["cancel"] += 1
        return await real_cancel(req)

    monkeypatch.setattr(adapter, "place_order", place_spy)
    monkeypatch.setattr(adapter, "cancel_order", cancel_spy)

    new_init = await new_intent(session_factory, kind="replace_order")
    replaced = await orders.replace(
        ReplaceAction(
            intent_id=new_init,
            symbol=SYMBOL,
            ref=OrderRef(old.id, old.client_oid, old.exchange_order_id),
            price=D("1.0005"),
            quantity=D("24.9875"),
        ),
        run_id="r1",
        mode=MODE,
        reference_price=REFERENCE,
    )
    assert replaced.ok
    assert replaced.status == OrderStatus.OPEN
    assert replaced.order_id is not None
    assert replaced.order_id != old.id
    assert calls == {"place": 1, "cancel": 1}

    old_row = await load_order(session_factory, old.id)
    assert old_row is not None and old_row.status == OrderStatus.CANCELED.value
    old_reservation = await load_reservation(session_factory, old.id)
    assert old_reservation is not None and old_reservation.state == "released"
    old_state = await adapter.order_info(OrderRef(old.id, old.client_oid, old.exchange_order_id))
    assert old_state.status == OrderStatus.CANCELED

    expected_quote = D("1.0005") * D("24.9875")
    new_row = await load_order(session_factory, replaced.order_id)
    assert new_row is not None
    assert new_row.status == OrderStatus.OPEN.value
    assert new_row.intent_id == new_init
    assert new_row.quote_amount == expected_quote
    new_reservation = await load_reservation(session_factory, new_row.id)
    assert new_reservation is not None
    assert new_reservation.state == "active"
    assert new_reservation.amount == expected_quote
    new_state = await adapter.order_info(
        OrderRef(new_row.id, new_row.client_oid, new_row.exchange_order_id)
    )
    assert new_state.status == OrderStatus.OPEN


async def test_cancel_run_orders_and_cancel_all(orders: OrderManager, session_factory) -> None:
    r1_i1 = await new_intent(session_factory)
    r1_i2 = await new_intent(session_factory)
    plan_i = await new_intent(session_factory, kind="place_plan_order")
    r2_i = await new_intent(session_factory, run_id="r2")
    r1_order_1 = await orders.place(
        buy_action(r1_i1), run_id="r1", mode=MODE, reference_price=REFERENCE
    )
    r1_order_2 = await orders.place(
        buy_action(r1_i2), run_id="r1", mode=MODE, reference_price=REFERENCE
    )
    r1_plan = await orders.place(
        plan_action(plan_i), run_id="r1", mode=MODE, reference_price=REFERENCE
    )
    r2_order = await orders.place(
        buy_action(r2_i), run_id="r2", mode=MODE, reference_price=REFERENCE
    )
    assert r1_order_1.ok and r1_order_2.ok and r1_plan.ok and r2_order.ok

    first = await orders.cancel_run_orders(
        CancelOrdersAction(
            intent_id=await new_intent(session_factory, kind="cancel_orders"),
            run_id="r1",
            symbol=SYMBOL,
        ),
        mode=MODE,
    )
    assert len(first) == 3
    assert all(o.ok and o.status == OrderStatus.CANCELED for o in first)
    for oid in (r1_order_1.order_id, r1_order_2.order_id, r1_plan.order_id):
        assert oid is not None
        row = await load_order(session_factory, oid)
        assert row is not None and row.status == OrderStatus.CANCELED.value
        reservation = await load_reservation(session_factory, oid)
        assert reservation is not None and reservation.state == "released"
    assert r2_order.order_id is not None
    remaining = await load_order(session_factory, r2_order.order_id)
    assert remaining is not None and remaining.status == OrderStatus.OPEN.value

    second = await orders.cancel_all_orders(mode=MODE, symbol=SYMBOL)
    assert len(second) == 1
    assert second[0].ok and second[0].status == OrderStatus.CANCELED
    assert second[0].order_id == r2_order.order_id
    remaining = await load_order(session_factory, r2_order.order_id)
    assert remaining is not None and remaining.status == OrderStatus.CANCELED.value


async def insert_submitting_order(
    session_factory,
    clock: MutableClock,
    *,
    client_oid: str,
    intent_id: str,
    exchange_order_id: str | None = None,
) -> str:
    order_id = str(uuid4())
    now = clock()
    async with session_factory() as session:
        session.add(
            Order(
                id=order_id,
                intent_id=intent_id,
                run_id="r1",
                mode=MODE.value,
                client_oid=client_oid,
                exchange_order_id=exchange_order_id,
                symbol=SYMBOL,
                side=Side.BUY.value,
                order_type=OrderType.LIMIT.value,
                price=PRICE,
                quantity=QTY,
                quote_amount=NOTIONAL,
                status=OrderStatus.SUBMITTING.value,
                created_at=now,
                updated_at=now,
            )
        )
        session.add(
            Reservation(
                order_id=order_id,
                mode=MODE.value,
                amount=NOTIONAL,
                state="active",
                created_at=now,
            )
        )
        await session.commit()
    return order_id


async def test_crash_restart_preserves_submitting_reservation(
    orders: OrderManager,
    adapter: FakeAdapter,
    risk: RiskManager,
    session_factory,
    clock: MutableClock,
) -> None:
    intent_missing = await new_intent(session_factory)
    missing_oid = "gbot" + uuid4().hex
    missing_order_id = await insert_submitting_order(
        session_factory, clock, client_oid=missing_oid, intent_id=intent_missing
    )

    intent_open = await new_intent(session_factory)
    open_oid = "gbot" + uuid4().hex
    ack = await adapter.place_order(
        PlaceOrderRequest(
            order_id="placeholder",
            client_oid=open_oid,
            symbol=SYMBOL,
            side=Side.BUY,
            order_type=OrderType.LIMIT,
            quantity=QTY,
            price=PRICE,
            time_in_force=TimeInForce.GTC,
            purpose="grid_buy",
        )
    )
    open_order_id = await insert_submitting_order(
        session_factory, clock, client_oid=open_oid, intent_id=intent_open
    )

    clock.advance(seconds=61)
    restarted = OrderManager(
        adapter,
        risk,
        session_factory,
        clock=clock,
        unknown_order_grace_s=60,
    )
    recovered = await restarted.recover_unknown(mode=MODE)
    assert recovered == 2

    missing = await load_order(session_factory, missing_order_id)
    assert missing is not None and missing.status == OrderStatus.REJECTED.value
    missing_res = await load_reservation(session_factory, missing_order_id)
    assert missing_res is not None and missing_res.state == "released"
    assert (await load_intent(session_factory, intent_missing)).status == "failed"

    opened = await load_order(session_factory, open_order_id)
    assert opened is not None
    assert opened.status == OrderStatus.OPEN.value
    assert opened.exchange_order_id == ack.exchange_order_id
    open_res = await load_reservation(session_factory, open_order_id)
    assert open_res is not None and open_res.state == "active"
