"""Integration tests for Reconciler: state sync, fills, plans, orphans, balances."""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal
from uuid import uuid4

import pytest
from sqlalchemy import func, select

from gridbot.db.defaults import ensure_defaults
from gridbot.db.models import (
    Balance,
    Fill,
    Order,
    PositionState,
    Reservation,
    SystemLog,
)
from gridbot.domain.types import (
    CancelOrderRequest,
    Mode,
    OrderRef,
    OrderStatus,
    OrderType,
    PlaceOrderRequest,
    PlanOrderRequest,
    Side,
)
from gridbot.execution.orders import OrderManager
from gridbot.execution.protocol import ExchangeRejected, ExchangeTransportError
from gridbot.execution.reconciler import Reconciler
from gridbot.risk import RiskManager
from tests.support.fake_adapter import FakeAdapter

D = Decimal
MODE = Mode.PAPER
SYMBOL = "USDGO/USDT"
PRICE = D("1")
QTY = D("25")
NOTIONAL = D("25")


class MutableClock:
    def __init__(self, now: datetime) -> None:
        self.now = now

    def __call__(self) -> datetime:
        return self.now


def make_client_oid() -> str:
    return f"gbot{uuid4().hex}"


@pytest.fixture
def clock() -> MutableClock:
    return MutableClock(datetime(2026, 1, 1, 12, 0, tzinfo=UTC))


@pytest.fixture
def adapter(clock: MutableClock) -> FakeAdapter:
    return FakeAdapter(clock=clock)


@pytest.fixture
async def seeded(session_factory):
    async with session_factory() as session:
        await ensure_defaults(session)
        await session.commit()


@pytest.fixture
def orders(adapter, session_factory, clock, seeded) -> OrderManager:
    risk = RiskManager(session_factory, clock=clock)
    return OrderManager(adapter, risk, session_factory, clock=clock)


@pytest.fixture
def reconciler(adapter, orders, session_factory, clock, seeded) -> Reconciler:
    return Reconciler(adapter, orders, session_factory, clock=clock)


def make_reconciler(adapter: FakeAdapter, session_factory, clock: MutableClock) -> Reconciler:
    risk = RiskManager(session_factory, clock=clock)
    orders = OrderManager(adapter, risk, session_factory, clock=clock)
    return Reconciler(adapter, orders, session_factory, clock=clock)


async def place_remote_order(
    adapter: FakeAdapter,
    client_oid: str,
    *,
    price: Decimal = PRICE,
    quantity: Decimal = QTY,
) -> str:
    ack = await adapter.place_order(
        PlaceOrderRequest(
            order_id=str(uuid4()),
            client_oid=client_oid,
            symbol=SYMBOL,
            side=Side.BUY,
            order_type=OrderType.LIMIT,
            quantity=quantity,
            price=price,
            purpose="grid_buy",
        )
    )
    assert ack.accepted and ack.exchange_order_id is not None
    return ack.exchange_order_id


async def place_remote_plan(
    adapter: FakeAdapter,
    client_oid: str,
    *,
    price: Decimal,
    quantity: Decimal,
    trigger_price: Decimal,
) -> str:
    ack = await adapter.place_plan_order(
        PlanOrderRequest(
            order_id=str(uuid4()),
            client_oid=client_oid,
            symbol=SYMBOL,
            side=Side.BUY,
            order_type=OrderType.LIMIT,
            price=price,
            quantity=quantity,
            trigger_type="mark_price",
            trigger_price=trigger_price,
            purpose="grid_plan",
        )
    )
    assert ack.accepted and ack.exchange_order_id is not None
    return ack.exchange_order_id


async def insert_local_order(
    session_factory,
    *,
    client_oid: str,
    exchange_order_id: str | None,
    status: str = "open",
    is_plan: bool = False,
    price: Decimal | None = PRICE,
    quantity: Decimal = QTY,
    quote_amount: Decimal | None = NOTIONAL,
    reserve: Decimal | None = NOTIONAL,
    trigger_json: dict | None = None,
) -> str:
    order = Order(
        id=str(uuid4()),
        mode=MODE.value,
        client_oid=client_oid,
        exchange_order_id=exchange_order_id,
        symbol=SYMBOL,
        side="buy",
        order_type="limit",
        price=price,
        quantity=quantity,
        quote_amount=quote_amount,
        filled_qty=D("0"),
        fee=D("0"),
        status=status,
        purpose="grid_plan" if is_plan else "grid_buy",
        is_plan=is_plan,
        trigger_json=trigger_json,
    )
    async with session_factory() as session:
        session.add(order)
        if reserve is not None:
            session.add(
                Reservation(
                    order_id=order.id,
                    mode=MODE.value,
                    amount=reserve,
                    consumed_amount=D("0"),
                    state="active",
                )
            )
        await session.commit()
    return order.id


async def load_order(session_factory, order_id: str) -> Order | None:
    async with session_factory() as session:
        return await session.get(Order, order_id)


async def load_order_by_oid(session_factory, client_oid: str) -> Order | None:
    async with session_factory() as session:
        return (
            await session.execute(select(Order).where(Order.client_oid == client_oid))
        ).scalar_one_or_none()


async def load_reservation(session_factory, order_id: str) -> Reservation | None:
    async with session_factory() as session:
        return (
            await session.execute(select(Reservation).where(Reservation.order_id == order_id))
        ).scalar_one_or_none()


async def count_rows(session_factory, model) -> int:
    async with session_factory() as session:
        return (await session.execute(select(func.count()).select_from(model))).scalar_one()


async def load_position(session_factory) -> PositionState | None:
    async with session_factory() as session:
        return await session.get(PositionState, (MODE.value, SYMBOL))


async def test_reconcile_updates_local_open_order_and_backfills_fills(
    adapter, reconciler, session_factory
):
    oid = make_client_oid()
    exchange_oid = await place_remote_order(adapter, oid)
    local_id = await insert_local_order(
        session_factory,
        client_oid=oid,
        exchange_order_id=exchange_oid,
    )
    fill = await adapter.fill_order(oid)
    assert fill.quote_amount == NOTIONAL

    result = await reconciler.reconcile(mode=MODE, symbol=SYMBOL)

    assert result.ok
    assert result.warnings == ()
    assert result.orphans == ()
    assert result.fills_added == 1
    assert result.orders_updated == 1

    row = await load_order(session_factory, local_id)
    assert row is not None
    assert row.status == "filled"
    assert row.filled_qty == QTY
    assert row.avg_fill_price == PRICE
    assert row.terminal_at is not None
    assert await count_rows(session_factory, Fill) == 1

    reservation = await load_reservation(session_factory, local_id)
    assert reservation is not None
    assert reservation.state == "consumed"
    assert reservation.consumed_amount == NOTIONAL

    position = await load_position(session_factory)
    assert position is not None
    assert position.robot_qty == QTY
    assert position.robot_cost == NOTIONAL

    again = await reconciler.reconcile(mode=MODE, symbol=SYMBOL)
    assert again.ok
    assert again.fills_added == 0
    assert again.orders_updated == 0
    assert await count_rows(session_factory, Fill) == 1


async def test_missing_local_order_canceled_and_released(adapter, reconciler, session_factory):
    local_id = await insert_local_order(
        session_factory,
        client_oid=make_client_oid(),
        exchange_order_id="missing-exchange-id",
    )

    result = await reconciler.reconcile(mode=MODE, symbol=SYMBOL)

    assert result.ok
    assert result.warnings == ()
    assert result.orphans == ()
    row = await load_order(session_factory, local_id)
    assert row is not None
    assert row.status == "canceled"
    assert row.exchange_status == "order_not_found"
    assert row.terminal_at is not None
    reservation = await load_reservation(session_factory, local_id)
    assert reservation is not None
    assert reservation.state == "released"
    assert reservation.released_at is not None


async def test_local_submitting_never_found_marked_rejected(adapter, reconciler, session_factory):
    local_id = await insert_local_order(
        session_factory,
        client_oid=make_client_oid(),
        exchange_order_id=None,
        status="submitting",
    )

    result = await reconciler.reconcile(mode=MODE, symbol=SYMBOL)

    assert result.ok
    assert result.warnings == ()
    row = await load_order(session_factory, local_id)
    assert row is not None
    assert row.status == "rejected"
    assert row.exchange_order_id is None
    assert row.terminal_at is not None
    reservation = await load_reservation(session_factory, local_id)
    assert reservation is not None
    assert reservation.state == "released"
    assert reservation.released_at is not None


async def test_external_orders_ignored_without_warning(adapter, reconciler, session_factory):
    await place_remote_order(adapter, "manual123")

    result = await reconciler.reconcile(mode=MODE, symbol=SYMBOL)

    assert result.ok
    assert result.warnings == ()
    assert result.orphans == ()
    assert await count_rows(session_factory, Order) == 0


async def test_orphan_prefixed_order_warns(adapter, reconciler, session_factory):
    orphan_oid = f"gbot{'b' * 32}"
    await place_remote_order(adapter, orphan_oid)

    result = await reconciler.reconcile(mode=MODE, symbol=SYMBOL)

    assert result.ok
    assert result.orphans == (orphan_oid,)
    assert result.warnings
    assert any(orphan_oid in warning for warning in result.warnings)
    assert await count_rows(session_factory, Order) == 0
    async with session_factory() as session:
        logs = (
            (
                await session.execute(
                    select(SystemLog).where(
                        SystemLog.source == "reconcile",
                        SystemLog.message == "reconcile_warning",
                    )
                )
            )
            .scalars()
            .all()
        )
    assert len(logs) == 1
    assert orphan_oid in str(logs[0].detail_json)


async def test_manual_user_cancel_is_normal_terminal(adapter, reconciler, session_factory):
    oid = make_client_oid()
    exchange_oid = await place_remote_order(adapter, oid)
    local_id = await insert_local_order(
        session_factory,
        client_oid=oid,
        exchange_order_id=exchange_oid,
    )
    await adapter.cancel_order(
        CancelOrderRequest(
            symbol=SYMBOL,
            ref=OrderRef(order_id=local_id, client_oid=oid, exchange_order_id=exchange_oid),
        )
    )

    result = await reconciler.reconcile(mode=MODE, symbol=SYMBOL)

    assert result.ok
    assert result.warnings == ()
    assert result.orphans == ()
    row = await load_order(session_factory, local_id)
    assert row is not None
    assert row.status == "canceled"
    assert row.terminal_at is not None
    reservation = await load_reservation(session_factory, local_id)
    assert reservation is not None
    assert reservation.state == "released"
    assert reservation.released_at is not None


async def test_plan_sub_orders_discovered_and_parent_settled(adapter, reconciler, session_factory):
    parent_oid = make_client_oid()
    plan_price = D("1.0007")
    plan_qty = D("24.9825")
    exchange_oid = await place_remote_plan(
        adapter,
        parent_oid,
        price=plan_price,
        quantity=plan_qty,
        trigger_price=D("0.9990"),
    )
    parent_id = await insert_local_order(
        session_factory,
        client_oid=parent_oid,
        exchange_order_id=exchange_oid,
        is_plan=True,
        price=plan_price,
        quantity=plan_qty,
        quote_amount=NOTIONAL,
        reserve=NOTIONAL,
        trigger_json={"trigger_type": "mark_price", "trigger_price": "0.9990"},
    )
    child_oid = make_client_oid()
    child_state = adapter.add_sub_order(
        parent_oid,
        client_oid=child_oid,
        price=plan_price,
        quantity=plan_qty,
        status=OrderStatus.FILLED,
    )
    expected_quote = plan_price * plan_qty
    assert expected_quote == D("24.99998775")

    result = await reconciler.reconcile(mode=MODE, symbol=SYMBOL)

    assert result.ok
    assert result.warnings == ()
    assert result.orphans == ()
    assert result.fills_added == 1
    assert result.orders_updated == 2

    parent = await load_order(session_factory, parent_id)
    assert parent is not None
    assert parent.status == "filled"
    assert parent.filled_qty == plan_qty
    assert parent.avg_fill_price == plan_price
    assert parent.terminal_at is not None

    child = await load_order_by_oid(session_factory, child_oid)
    assert child is not None
    assert child.parent_order_id == parent_id
    assert child.exchange_order_id == child_state.exchange_order_id
    assert child.status == "filled"
    assert child.filled_qty == plan_qty
    assert child.avg_fill_price == plan_price

    reservation = await load_reservation(session_factory, parent_id)
    assert reservation is not None
    assert reservation.state == "released"
    assert reservation.consumed_amount == expected_quote
    assert reservation.released_at is not None

    assert await count_rows(session_factory, Fill) == 1
    position = await load_position(session_factory)
    assert position is not None
    assert position.robot_qty == plan_qty
    assert position.robot_cost == expected_quote

    again = await reconciler.reconcile(mode=MODE, symbol=SYMBOL)
    assert again.ok
    assert again.warnings == ()
    assert again.fills_added == 0
    assert await count_rows(session_factory, Fill) == 1


async def test_adapter_error_returns_not_ok(session_factory, clock, seeded):
    class ExplodingAdapter(FakeAdapter):
        async def open_orders(self, symbol: str | None = None):
            raise ExchangeTransportError("boom")

    adapter = ExplodingAdapter(clock=clock)
    reconciler = make_reconciler(adapter, session_factory, clock)

    result = await reconciler.reconcile(mode=MODE, symbol=SYMBOL)

    assert not result.ok
    assert result.warnings == ("boom",)
    assert result.orders_updated == 0
    assert result.fills_added == 0
    assert result.orphans == ()
    async with session_factory() as session:
        logs = (
            (
                await session.execute(
                    select(SystemLog).where(
                        SystemLog.source == "reconcile",
                        SystemLog.message == "reconcile_failed",
                    )
                )
            )
            .scalars()
            .all()
        )
    assert len(logs) == 1
    assert logs[0].level == "error"
    assert "boom" in str(logs[0].detail_json)


async def test_balances_snapshot_updated(adapter, reconciler, session_factory, clock):
    async with session_factory() as session:
        session.add(
            Balance(
                mode=MODE.value,
                asset="USDT",
                available=D("50"),
                frozen=D("0"),
            )
        )
        session.add(
            Balance(
                mode="live",
                asset="USDT",
                available=D("999"),
                frozen=D("0"),
            )
        )
        await session.commit()
    adapter.set_balance("USDT", "100")
    adapter.set_balance("USDGO", "5")

    result = await reconciler.reconcile(mode=MODE, symbol=SYMBOL)

    assert result.ok
    async with session_factory() as session:
        paper = {
            row.asset: row
            for row in (await session.execute(select(Balance).where(Balance.mode == MODE.value)))
            .scalars()
            .all()
        }
        live = await session.get(Balance, ("live", "USDT"))
    assert set(paper) == {"USDT", "USDGO"}
    assert paper["USDT"].available == D("100")
    assert paper["USDT"].frozen == D("0")
    assert paper["USDGO"].available == D("5")
    assert live is not None
    assert live.available == D("999")
    assert await count_rows(session_factory, Balance) == 3


async def test_unacknowledged_plan_order_skips_sub_order_lookup(
    session_factory, clock, seeded
) -> None:
    class StrictPlanAdapter(FakeAdapter):
        async def plan_sub_orders(self, ref: OrderRef) -> list:
            if ref.exchange_order_id is None:
                raise ExchangeRejected("invalid_request", "plan_sub_orders requires plan order id")
            return await super().plan_sub_orders(ref)

    strict = StrictPlanAdapter(clock=clock)
    rec = make_reconciler(strict, session_factory, clock)
    local_id = await insert_local_order(
        session_factory,
        client_oid=make_client_oid(),
        exchange_order_id=None,
        status="submitting",
        is_plan=True,
        trigger_json={
            "triggerType": "mark_price",
            "triggerPrice": "0.99",
            "orderType": "limit",
            "executePrice": "1",
            "planType": "amount",
            "size": "25",
        },
    )

    result = await rec.reconcile(mode=MODE, symbol=SYMBOL)

    assert result.ok
    assert result.warnings == ()
    row = await load_order(session_factory, local_id)
    assert row is not None
    assert row.status == "rejected"
    reservation = await load_reservation(session_factory, local_id)
    assert reservation is not None
    assert reservation.state == "released"
