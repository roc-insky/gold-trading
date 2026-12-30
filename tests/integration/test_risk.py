"""Integration tests for RiskManager: hard caps, reservations, cost basis, rolling window."""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from uuid import uuid4

import pytest
from sqlalchemy import delete, func, select

from gridbot.db.defaults import ensure_defaults
from gridbot.db.models import (
    Balance,
    Fill,
    Order,
    RiskLimitsRow,
    SystemLog,
)
from gridbot.db.models import PositionState as PositionStateRow
from gridbot.db.models import Reservation as ReservationRow
from gridbot.domain.types import FillState, Mode, Side
from gridbot.risk import RiskLimits, RiskManager
from gridbot.risk.position import PositionState, apply_buy, apply_sell

D = Decimal
MODE = Mode.PAPER
SYMBOL = "USDGO/USDT"
BASE = "USDGO"
QUOTE = "USDT"

_ZERO = D("0")
_ONE = D("1")
_DEFAULT_QTY = D("25")
_DEFAULT_REFERENCE = D("1.0008")
_PER_ORDER_CAP = D("30")
_EXPOSURE_CAP = D("100")
_BUY_CUMULATIVE_CAP = D("300")

DEFAULT_LIMITS = RiskLimits(
    per_order_cap=D("30"),
    exposure_cap=D("100"),
    buy_cumulative_cap=D("300"),
    window_hours=24,
)


class MutableClock:
    def __init__(self, now: datetime) -> None:
        self.now = now

    def __call__(self) -> datetime:
        return self.now


@pytest.fixture
def clock() -> MutableClock:
    return MutableClock(datetime(2026, 1, 1, 12, 0, tzinfo=UTC))


@pytest.fixture
async def risk(session_factory, clock) -> RiskManager:
    return RiskManager(session_factory, clock=clock)


@pytest.fixture
async def seeded(session_factory) -> None:
    async with session_factory() as session:
        await ensure_defaults(session)
        session.add(Balance(mode=MODE.value, asset=BASE, available=D("0"), frozen=D("0")))
        await session.commit()


async def set_limits(
    session_factory,
    *,
    per_order_cap: Decimal = _PER_ORDER_CAP,
    exposure_cap: Decimal = _EXPOSURE_CAP,
    buy_cumulative_cap: Decimal = _BUY_CUMULATIVE_CAP,
    window_hours: int = 24,
) -> None:
    async with session_factory() as session:
        row = await session.get(RiskLimitsRow, "USDGO/USDT")
        assert row is not None
        row.per_order_cap = per_order_cap
        row.exposure_cap = exposure_cap
        row.buy_cumulative_cap = buy_cumulative_cap
        row.window_hours = window_hours
        await session.commit()


async def set_balance(session_factory, asset: str, total: Decimal) -> None:
    async with session_factory() as session:
        row = await session.get(Balance, (MODE.value, asset))
        if row is None:
            session.add(Balance(mode=MODE.value, asset=asset, available=total, frozen=D("0")))
        else:
            row.available = total
            row.frozen = D("0")
        await session.commit()


async def add_order(
    session_factory,
    order_id: str,
    *,
    side: str = "buy",
    quantity: Decimal = _DEFAULT_QTY,
    price: Decimal = _ONE,
    status: str = "open",
    filled_qty: Decimal = _ZERO,
) -> None:
    async with session_factory() as session:
        session.add(
            Order(
                id=order_id,
                mode=MODE.value,
                client_oid=f"gbot{order_id}",
                symbol=SYMBOL,
                side=side,
                order_type="limit",
                price=price,
                quantity=quantity,
                quote_amount=quantity * price,
                filled_qty=filled_qty,
                status=status,
                purpose="test",
            )
        )
        await session.commit()


def make_fill(
    order_id: str,
    side: Side,
    quantity: Decimal,
    price: Decimal,
    *,
    fee: Decimal = _ZERO,
    fee_currency: str = QUOTE,
    filled_at: datetime | None = None,
) -> FillState:
    return FillState(
        exchange_trade_id=f"trade-{uuid4().hex}",
        exchange_order_id=f"ex-{order_id}",
        client_oid=f"gbot{order_id}",
        symbol=SYMBOL,
        side=side,
        price=price,
        quantity=quantity,
        quote_amount=quantity * price,
        fee=fee,
        fee_currency=fee_currency,
        filled_at=filled_at or datetime.now(UTC),
    )


def make_buy_fill(
    order_id: str,
    qty: Decimal,
    price: Decimal,
    fee: Decimal = _ZERO,
    fee_currency: str = QUOTE,
    *,
    filled_at: datetime | None = None,
) -> FillState:
    return make_fill(
        order_id,
        Side.BUY,
        D(qty),
        D(price),
        fee=D(fee),
        fee_currency=fee_currency,
        filled_at=filled_at,
    )


async def insert_fill_row(session_factory, order_id: str, fill: FillState) -> None:
    async with session_factory() as session:
        session.add(
            Fill(
                order_id=order_id,
                mode=MODE.value,
                side=fill.side.value,
                exchange_trade_id=fill.exchange_trade_id,
                price=fill.price,
                quantity=fill.quantity,
                quote_amount=fill.quote_amount,
                fee=fill.fee,
                fee_currency=fill.fee_currency,
                filled_at=fill.filled_at,
            )
        )
        await session.commit()


async def apply_risk_fill(
    risk: RiskManager,
    session_factory,
    order_id: str,
    fill: FillState,
) -> None:
    await insert_fill_row(session_factory, order_id, fill)
    async with session_factory() as session:
        await risk.apply_fill(session, order_id=order_id, mode=MODE, symbol=SYMBOL, fill=fill)
        await session.commit()


async def reservation_count(session) -> int:
    return (await session.execute(select(func.count()).select_from(ReservationRow))).scalar_one()


async def reserve(
    risk: RiskManager,
    session_factory,
    order_id: str,
    notional: Decimal,
    reference_price: Decimal | None = _DEFAULT_REFERENCE,
) -> object:
    async with session_factory() as session:
        result = await risk.check_and_reserve(
            session,
            order_id=order_id,
            mode=MODE,
            symbol=SYMBOL,
            notional=notional,
            reference_price=reference_price,
        )
        await session.commit()
        return result


async def get_reservation(session_factory, order_id: str) -> ReservationRow:
    async with session_factory() as session:
        row = (
            await session.execute(select(ReservationRow).where(ReservationRow.order_id == order_id))
        ).scalar_one()
        return row


# ---------------------------------------------------------------------------
# Position cost basis
# ---------------------------------------------------------------------------


def test_position_average_cost_and_truncation() -> None:
    state = PositionState(robot_qty=D("0"), robot_cost=D("0"))
    state = apply_buy(state, qty_net=D("10"), quote_cost=D("10"))
    assert state == PositionState(robot_qty=D("10"), robot_cost=D("10"))

    state = apply_buy(state, qty_net=D("10"), quote_cost=D("12"))
    assert state == PositionState(robot_qty=D("20"), robot_cost=D("22"))

    state = apply_sell(state, qty=D("10"))
    assert state == PositionState(robot_qty=D("10"), robot_cost=D("11"))

    state = apply_sell(state, qty=D("100"))
    assert state == PositionState(robot_qty=D("0"), robot_cost=D("0"))

    empty = PositionState(robot_qty=D("0"), robot_cost=D("0"))
    assert apply_sell(empty, qty=D("5")) == empty


# ---------------------------------------------------------------------------
# Reservations and hard caps
# ---------------------------------------------------------------------------


async def test_within_limits_reserves(risk, session_factory, seeded) -> None:
    await add_order(session_factory, "o1")
    async with session_factory() as s:
        r = await risk.check_and_reserve(
            s,
            order_id="o1",
            mode=MODE,
            symbol=SYMBOL,
            notional=D("25"),
            reference_price=D("1.0008"),
        )
        assert r is None
        u = await risk.usage(s, mode=MODE, symbol=SYMBOL, reference_price=D("1.0008"))
        assert u.exposure_used == D("25") and u.window_used == D("25")
        assert u.active_buy_reserved == D("25")
        assert u.window_reserved == D("25")
        assert u.window_filled == D("0")
        assert u.robot_cost == D("0")
        assert u.external_value == D("0")
        await s.commit()

    reservation = await get_reservation(session_factory, "o1")
    assert reservation.state == "active"
    assert reservation.amount == D("25")
    assert reservation.consumed_amount == D("0")
    assert reservation.mode == MODE.value


async def test_per_order_cap_rejects(risk, session_factory, seeded) -> None:
    await add_order(session_factory, "o1")
    async with session_factory() as s:
        r = await risk.check_and_reserve(
            s,
            order_id="o1",
            mode=MODE,
            symbol=SYMBOL,
            notional=D("30.0001"),
            reference_price=D("1"),
        )
        assert r is not None
        assert r.code == "risk_per_order_cap" and r.excess == D("0.0001")
        assert r.current == D("30")
        assert r.requested == D("30.0001")
        assert r.limit == "per_order_cap"
        assert await reservation_count(s) == 0
        await s.rollback()


async def test_exposure_cap_includes_external_holdings(risk, session_factory, seeded) -> None:
    await set_balance(session_factory, BASE, D("100"))
    await add_order(session_factory, "o1")
    async with session_factory() as s:
        r = await risk.check_and_reserve(
            s,
            order_id="o1",
            mode=MODE,
            symbol=SYMBOL,
            notional=D("25"),
            reference_price=D("1.0008"),
        )
        assert r is not None
        assert r.code == "risk_exposure_cap"
        assert r.current == D("100.08")
        assert r.excess == D("25.08")
        assert r.requested == D("25")
        assert r.limit == "exposure_cap"
        assert await reservation_count(s) == 0
        u = await risk.usage(s, mode=MODE, symbol=SYMBOL, reference_price=D("1.0008"))
        assert u.external_value == D("100.08")
        assert u.exposure_used == D("100.08")
        await s.rollback()


async def test_missing_snapshot_or_reference_price_rejects(risk, session_factory, seeded) -> None:
    await add_order(session_factory, "o1")
    async with session_factory() as s:
        await s.execute(delete(Balance).where(Balance.mode == MODE.value))
        await s.commit()

    async with session_factory() as s:
        r = await risk.check_and_reserve(
            s,
            order_id="o1",
            mode=MODE,
            symbol=SYMBOL,
            notional=D("25"),
            reference_price=D("1"),
        )
        assert r is not None and r.code == "risk_no_balance_snapshot"
        await s.rollback()

    await set_balance(session_factory, BASE, D("0"))
    async with session_factory() as s:
        r = await risk.check_and_reserve(
            s,
            order_id="o1",
            mode=MODE,
            symbol=SYMBOL,
            notional=D("25"),
            reference_price=None,
        )
        assert r is not None and r.code == "risk_no_reference_price"
        await s.rollback()

    async with session_factory() as s:
        assert await reservation_count(s) == 0


# ---------------------------------------------------------------------------
# Fills, cost basis and releases
# ---------------------------------------------------------------------------


async def test_fill_consumes_reservation_and_updates_cost_basis(
    risk, session_factory, seeded
) -> None:
    # The order is fully filled at 24.9825 @ 1.0007 (quote 24.99998775).
    await add_order(
        session_factory,
        "o1",
        quantity=D("24.9825"),
        price=D("1.0007"),
        status="filled",
        filled_qty=D("24.9825"),
    )
    assert await reserve(risk, session_factory, "o1", D("25")) is None

    fill = make_buy_fill("o1", D("24.9825"), D("1.0007"))
    await apply_risk_fill(risk, session_factory, "o1", fill)

    reservation = await get_reservation(session_factory, "o1")
    assert reservation.consumed_amount == D("24.99998775")
    assert reservation.state == "consumed"

    async with session_factory() as s:
        position = await s.get(PositionStateRow, (MODE.value, SYMBOL))
        assert position is not None
        assert position.robot_cost == D("24.99998775")
        assert position.robot_qty == D("24.9825")
        u = await risk.usage(s, mode=MODE, symbol=SYMBOL, reference_price=D("1.0008"))
        assert u.robot_cost == D("24.99998775")
        assert u.active_buy_reserved == D("0")
        assert u.exposure_used == D("24.99998775")

    await add_order(session_factory, "o2")
    assert await reserve(risk, session_factory, "o2", D("25")) is None
    async with session_factory() as s:
        u = await risk.usage(s, mode=MODE, symbol=SYMBOL, reference_price=D("1.0008"))
        assert u.exposure_used == D("49.99998775")


async def test_partial_fill_keeps_remaining_reservation_active(
    risk, session_factory, seeded, clock
) -> None:
    await add_order(
        session_factory,
        "o1",
        quantity=D("25"),
        price=D("1"),
        status="partially_filled",
        filled_qty=D("9.99"),
    )
    assert await reserve(risk, session_factory, "o1", D("25")) is None

    fill = make_buy_fill(
        "o1", D("10"), D("1"), fee=D("0.01"), fee_currency=BASE, filled_at=clock.now
    )
    await apply_risk_fill(risk, session_factory, "o1", fill)

    reservation = await get_reservation(session_factory, "o1")
    assert reservation.consumed_amount == D("10")
    assert reservation.state == "active"

    async with session_factory() as s:
        position = await s.get(PositionStateRow, (MODE.value, SYMBOL))
        assert position is not None
        assert position.robot_qty == D("9.99")  # base-asset fee is deducted from qty
        assert position.robot_cost == D("10")
        u = await risk.usage(s, mode=MODE, symbol=SYMBOL, reference_price=D("1"))
        assert u.active_buy_reserved == D("15")
        assert u.exposure_used == D("25")
        assert u.window_used == D("25")


async def test_sell_reduces_exposure_at_average_cost(risk, session_factory, seeded, clock) -> None:
    await add_order(session_factory, "b1", side="buy", quantity=D("10"), price=D("1"))
    await add_order(session_factory, "b2", side="buy", quantity=D("10"), price=D("1.2"))
    await add_order(session_factory, "s1", side="sell", quantity=D("10"), price=D("1.5"))

    await apply_risk_fill(
        risk, session_factory, "b1", make_buy_fill("b1", D("10"), D("1"), filled_at=clock.now)
    )
    await apply_risk_fill(
        risk, session_factory, "b2", make_buy_fill("b2", D("10"), D("1.2"), filled_at=clock.now)
    )
    sell_fill = make_fill("s1", Side.SELL, D("10"), D("1.5"), filled_at=clock.now)
    await apply_risk_fill(risk, session_factory, "s1", sell_fill)

    async with session_factory() as s:
        position = await s.get(PositionStateRow, (MODE.value, SYMBOL))
        assert position is not None
        assert position.robot_qty == D("10")
        assert position.robot_cost == D("11")
        u = await risk.usage(s, mode=MODE, symbol=SYMBOL, reference_price=D("1"))
        assert u.exposure_used == D("11")
        assert u.window_filled == D("22")
        assert u.window_used == D("22")
        assert u.active_buy_reserved == D("0")


async def test_release_returns_unconsumed_and_is_idempotent(
    risk, session_factory, seeded, clock
) -> None:
    await add_order(session_factory, "o1")
    async with session_factory() as s:
        s.add(
            ReservationRow(
                order_id="o1",
                mode=MODE.value,
                amount=D("25"),
                consumed_amount=D("10"),
                state="active",
            )
        )
        await s.commit()

    async with session_factory() as s:
        released = await risk.release(s, order_id="o1")
        assert released == D("15")
        await s.commit()

    reservation = await get_reservation(session_factory, "o1")
    assert reservation.state == "released"
    assert reservation.released_at == clock.now

    async with session_factory() as s:
        assert await risk.release(s, order_id="o1") == D("0")
        assert await risk.release(s, order_id="missing") == D("0")
        await s.commit()


# ---------------------------------------------------------------------------
# Rolling window and age-independent reservations
# ---------------------------------------------------------------------------


async def test_rolling_window_expires(risk, session_factory, seeded, clock) -> None:
    await set_limits(
        session_factory,
        per_order_cap=D("1000"),
        exposure_cap=D("1000"),
        buy_cumulative_cap=D("300"),
    )
    for order_id in ("f_old", "f_new", "r1", "r2", "r3"):
        await add_order(session_factory, order_id)

    now = clock.now
    await insert_fill_row(
        session_factory,
        "f_old",
        make_buy_fill("f_old", D("100"), D("1"), filled_at=now - timedelta(hours=25)),
    )
    await insert_fill_row(
        session_factory,
        "f_new",
        make_buy_fill("f_new", D("200"), D("1"), filled_at=now - timedelta(hours=1)),
    )

    async with session_factory() as s:
        r = await risk.check_and_reserve(
            s,
            order_id="r1",
            mode=MODE,
            symbol=SYMBOL,
            notional=D("100"),
            reference_price=D("1"),
        )
        assert r is None
        u = await risk.usage(s, mode=MODE, symbol=SYMBOL, reference_price=D("1"))
        assert u.window_filled == D("200")
        assert u.window_reserved == D("100")
        assert u.window_used == D("300")
        await s.commit()

    async with session_factory() as s:
        r = await risk.check_and_reserve(
            s,
            order_id="r2",
            mode=MODE,
            symbol=SYMBOL,
            notional=D("1"),
            reference_price=D("1"),
        )
        assert r is not None and r.code == "risk_buy_cumulative_cap"
        assert r.current == D("300") and r.excess == D("1")
        assert r.limit == "buy_cumulative_cap"
        await s.rollback()

    clock.now = now + timedelta(hours=23)
    async with session_factory() as s:
        u = await risk.usage(s, mode=MODE, symbol=SYMBOL, reference_price=D("1"))
        assert u.window_filled == D("0")
        assert u.window_used == D("100")
        r = await risk.check_and_reserve(
            s,
            order_id="r3",
            mode=MODE,
            symbol=SYMBOL,
            notional=D("1"),
            reference_price=D("1"),
        )
        assert r is None
        await s.commit()


async def test_unfilled_reservation_counts_regardless_of_age(
    risk, session_factory, seeded, clock
) -> None:
    await add_order(session_factory, "o1")
    async with session_factory() as s:
        s.add(
            ReservationRow(
                order_id="o1",
                mode=MODE.value,
                amount=D("25"),
                consumed_amount=D("0"),
                state="active",
                created_at=clock.now - timedelta(hours=30),
            )
        )
        await s.commit()

    async with session_factory() as s:
        u = await risk.usage(s, mode=MODE, symbol=SYMBOL, reference_price=D("1"))
        assert u.active_buy_reserved == D("25")
        assert u.window_reserved == D("25")
        assert u.window_used == D("25")
        assert u.exposure_used == D("25")


async def test_concurrent_reserve_respects_exposure_cap(risk, session_factory, seeded) -> None:
    await set_limits(
        session_factory,
        per_order_cap=D("100"),
        exposure_cap=D("100"),
        buy_cumulative_cap=D("300"),
    )
    await add_order(session_factory, "o1")
    await add_order(session_factory, "o2")

    results = await asyncio.gather(
        reserve(risk, session_factory, "o1", D("60"), D("1")),
        reserve(risk, session_factory, "o2", D("60"), D("1")),
    )
    rejections = [r for r in results if r is not None]
    assert len(rejections) == 1
    assert rejections[0].code == "risk_exposure_cap"  # type: ignore[union-attr]
    assert results.count(None) == 1

    async with session_factory() as s:
        u = await risk.usage(s, mode=MODE, symbol=SYMBOL, reference_price=D("1"))
        assert u.active_buy_reserved == D("60")


# ---------------------------------------------------------------------------
# adjust_reservation
# ---------------------------------------------------------------------------


async def test_adjust_reservation_increase_checks_limits_and_decrease_releases(
    risk, session_factory, seeded
) -> None:
    await add_order(session_factory, "o1")
    assert await reserve(risk, session_factory, "o1", D("25")) is None

    async with session_factory() as s:
        r = await risk.adjust_reservation(
            s,
            order_id="o1",
            new_amount=D("40"),
            mode=MODE,
            symbol=SYMBOL,
            reference_price=D("1.0008"),
        )
        assert r is not None and r.code == "risk_per_order_cap"
        assert r.current == D("30") and r.excess == D("10")
        await s.rollback()

    async with session_factory() as s:
        r = await risk.adjust_reservation(
            s,
            order_id="o1",
            new_amount=D("20"),
            mode=MODE,
            symbol=SYMBOL,
            reference_price=D("1.0008"),
        )
        assert r is None
        await s.commit()
    reservation = await get_reservation(session_factory, "o1")
    assert reservation.amount == D("20")
    assert reservation.state == "active"

    async with session_factory() as s:
        row = (
            await s.execute(select(ReservationRow).where(ReservationRow.order_id == "o1"))
        ).scalar_one()
        row.consumed_amount = D("10")
        await s.commit()

    async with session_factory() as s:
        r = await risk.adjust_reservation(
            s,
            order_id="o1",
            new_amount=D("15"),
            mode=MODE,
            symbol=SYMBOL,
            reference_price=D("1.0008"),
        )
        assert r is None
        await s.commit()

    reservation = await get_reservation(session_factory, "o1")
    assert reservation.amount == D("15")
    assert reservation.consumed_amount == D("10")
    assert reservation.state == "active"
    async with session_factory() as s:
        u = await risk.usage(s, mode=MODE, symbol=SYMBOL, reference_price=D("1.0008"))
        assert u.active_buy_reserved == D("5")


async def test_adjust_reservation_increase_checks_delta_against_caps(
    risk, session_factory, seeded
) -> None:
    await set_limits(
        session_factory,
        per_order_cap=D("100"),
        exposure_cap=D("30"),
        buy_cumulative_cap=D("300"),
    )
    await add_order(session_factory, "o1")
    assert await reserve(risk, session_factory, "o1", D("25")) is None

    async with session_factory() as s:
        r = await risk.adjust_reservation(
            s,
            order_id="o1",
            new_amount=D("31"),
            mode=MODE,
            symbol=SYMBOL,
            reference_price=D("1"),
        )
        assert r is not None and r.code == "risk_exposure_cap"
        assert r.current == D("25") and r.requested == D("6") and r.excess == D("1")
        await s.rollback()

    await set_limits(
        session_factory,
        per_order_cap=D("100"),
        exposure_cap=D("100"),
        buy_cumulative_cap=D("100"),
    )
    async with session_factory() as s:
        r = await risk.adjust_reservation(
            s,
            order_id="o1",
            new_amount=D("31"),
            mode=MODE,
            symbol=SYMBOL,
            reference_price=D("1"),
        )
        assert r is None
        await s.commit()

    reservation = await get_reservation(session_factory, "o1")
    assert reservation.amount == D("31")


async def test_adjust_reservation_rejects_below_consumed_and_closes_at_consumed(
    risk, session_factory, seeded
) -> None:
    await add_order(session_factory, "o1")
    async with session_factory() as s:
        s.add(
            ReservationRow(
                order_id="o1",
                mode=MODE.value,
                amount=D("25"),
                consumed_amount=D("10"),
                state="active",
            )
        )
        await s.commit()

    async with session_factory() as s:
        r = await risk.adjust_reservation(
            s,
            order_id="o1",
            new_amount=D("5"),
            mode=MODE,
            symbol=SYMBOL,
            reference_price=D("1"),
        )
        assert r is not None and r.code == "invalid_limits"
        await s.rollback()

    async with session_factory() as s:
        r = await risk.adjust_reservation(
            s,
            order_id="o1",
            new_amount=D("10"),
            mode=MODE,
            symbol=SYMBOL,
            reference_price=D("1"),
        )
        assert r is None
        await s.commit()

    reservation = await get_reservation(session_factory, "o1")
    assert reservation.amount == D("10")
    assert reservation.consumed_amount == D("10")
    assert reservation.state == "consumed"


async def test_adjust_reservation_missing_active_rejects(risk, session_factory, seeded) -> None:
    await add_order(session_factory, "o1")
    async with session_factory() as s:
        r = await risk.adjust_reservation(
            s,
            order_id="o1",
            new_amount=D("20"),
            mode=MODE,
            symbol=SYMBOL,
            reference_price=D("1"),
        )
        assert r is not None and r.code == "invalid_limits"
        await s.rollback()


# ---------------------------------------------------------------------------
# update_limits
# ---------------------------------------------------------------------------


async def test_update_limits_rejects_below_usage_and_audits(risk, session_factory, seeded) -> None:
    await set_balance(session_factory, BASE, D("80"))

    rejected = await risk.update_limits(
        RiskLimits(
            per_order_cap=D("30"),
            exposure_cap=D("70"),
            buy_cumulative_cap=D("300"),
            window_hours=24,
        ),
        symbol=SYMBOL,
        reference_price=D("1"),
    )
    assert rejected.ok is False
    assert rejected.rejection is not None
    assert rejected.rejection.code == "limit_below_usage"
    assert rejected.rejection.limit == "exposure_cap"
    assert rejected.rejection.current == D("80")
    assert rejected.rejection.requested == D("70")
    assert rejected.rejection.excess == D("10")
    assert rejected.limits == DEFAULT_LIMITS

    async with session_factory() as s:
        row = await s.get(RiskLimitsRow, "USDGO/USDT")
        assert row is not None
        assert row.exposure_cap == D("100")
        logs = (await s.execute(select(SystemLog))).scalars().all()
        assert logs == []

    new_limits = RiskLimits(
        per_order_cap=D("35"),
        exposure_cap=D("150"),
        buy_cumulative_cap=D("400"),
        window_hours=48,
    )
    updated = await risk.update_limits(
        new_limits, symbol=SYMBOL, reference_price=D("1"), actor="tester"
    )
    assert updated.ok is True
    assert updated.rejection is None
    assert updated.limits == new_limits

    async with session_factory() as s:
        row = await s.get(RiskLimitsRow, "USDGO/USDT")
        assert row is not None
        assert (
            row.per_order_cap,
            row.exposure_cap,
            row.buy_cumulative_cap,
            row.window_hours,
        ) == (D("35"), D("150"), D("400"), 48)
        logs = (
            (await s.execute(select(SystemLog).where(SystemLog.source == "audit"))).scalars().all()
        )
        assert len(logs) == 1
        log = logs[0]
        assert log.level == "INFO"
        assert log.message == "risk_limits_updated"
        assert log.detail_json is not None
        assert log.detail_json["actor"] == "tester"
        assert log.detail_json["symbol"] == SYMBOL
        assert log.detail_json["old"]["exposure_cap"] == "100"
        assert log.detail_json["new"]["exposure_cap"] == "150"
        assert log.detail_json["old"]["window_hours"] == 24
        assert log.detail_json["new"]["window_hours"] == 48


async def test_update_limits_checks_cumulative_window(risk, session_factory, seeded, clock) -> None:
    await set_balance(session_factory, BASE, D("0"))
    await add_order(session_factory, "o1")
    # An active buy reservation of 25 counts toward the rolling window.
    assert await reserve(risk, session_factory, "o1", D("25")) is None

    rejected = await risk.update_limits(
        RiskLimits(
            per_order_cap=D("30"),
            exposure_cap=D("100"),
            buy_cumulative_cap=D("20"),
            window_hours=24,
        ),
        symbol=SYMBOL,
        reference_price=D("1"),
    )
    assert rejected.ok is False
    assert rejected.rejection is not None
    assert rejected.rejection.code == "limit_below_usage"
    assert rejected.rejection.limit == "buy_cumulative_cap"
    assert rejected.rejection.current == D("25")
    assert rejected.rejection.requested == D("20")
    assert rejected.rejection.excess == D("5")


async def test_update_limits_without_reference_price_ignores_external_holdings(
    risk, session_factory, seeded
) -> None:
    await set_balance(session_factory, BASE, D("80"))
    result = await risk.update_limits(
        RiskLimits(
            per_order_cap=D("30"),
            exposure_cap=D("70"),
            buy_cumulative_cap=D("300"),
            window_hours=24,
        ),
        symbol=SYMBOL,
        reference_price=None,
    )
    assert result.ok is True
    assert result.limits.exposure_cap == D("70")


async def test_update_limits_rejects_invalid_values(risk, session_factory, seeded) -> None:
    for bad in (
        RiskLimits(
            per_order_cap=D("0"),
            exposure_cap=D("100"),
            buy_cumulative_cap=D("300"),
            window_hours=24,
        ),
        RiskLimits(
            per_order_cap=D("30"),
            exposure_cap=D("-1"),
            buy_cumulative_cap=D("300"),
            window_hours=24,
        ),
        RiskLimits(
            per_order_cap=D("30"),
            exposure_cap=D("100"),
            buy_cumulative_cap=D("300"),
            window_hours=0,
        ),
        RiskLimits(
            per_order_cap=D("30"),
            exposure_cap=D("100"),
            buy_cumulative_cap=D("300"),
            window_hours=169,
        ),
    ):
        result = await risk.update_limits(bad, symbol=SYMBOL, reference_price=D("1"))
        assert result.ok is False
        assert result.rejection is not None
        assert result.rejection.code == "invalid_limits"
        assert result.limits == DEFAULT_LIMITS

    async with session_factory() as s:
        row = await s.get(RiskLimitsRow, "USDGO/USDT")
        assert row is not None
        assert row.per_order_cap == D("30")
        assert row.window_hours == 24
