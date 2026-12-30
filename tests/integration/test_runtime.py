"""Integration tests for StrategyRuntime: intent pipeline, guard, guard ack, restart."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from uuid import uuid4

import pytest
from sqlalchemy import select

from gridbot.db.defaults import ensure_defaults
from gridbot.db.models import (
    IntentRow,
    Order,
    PositionState,
    Reservation,
    RiskLimitsRow,
    StrategyRun,
    SystemLog,
)
from gridbot.domain.money import quote_to_quantity
from gridbot.domain.types import (
    CancelAction,
    IntentStatus,
    Mode,
    OrderRef,
    OrderStatus,
    OrderType,
    RunStatus,
    Side,
    SymbolRules,
    Ticker,
)
from gridbot.engine.runtime import StrategyRuntime
from gridbot.execution.orders import OrderManager
from gridbot.resolver import IntentResolver
from gridbot.risk import RiskManager
from gridbot.strategy.grid import GridLevel, GridParams, GridStrategy
from tests.support.fake_adapter import FakeAdapter

D = Decimal
MODE = Mode.PAPER
SYMBOL = "USDGO/USDT"

RULES = SymbolRules(
    symbol=SYMBOL,
    base_asset="USDGO",
    quote_asset="USDT",
    price_tick=D("0.0001"),
    price_precision=4,
    quantity_precision=4,
    min_trade_usdt=D("1"),
    min_trade_amount=D("0"),
    max_limit_amount=D("20000000"),
    max_market_amount=D("1000000"),
)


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
async def seeded(session_factory):
    async with session_factory() as session:
        await ensure_defaults(session)
        await session.commit()


def make_runtime(adapter: FakeAdapter, session_factory, clock: MutableClock) -> StrategyRuntime:
    risk = RiskManager(session_factory, clock=clock)
    orders = OrderManager(adapter, risk, session_factory, clock=clock)
    resolver = IntentResolver(clock=clock)
    grid = GridStrategy(SYMBOL, RULES.price_tick, RULES.quantity_precision, clock=clock)
    return StrategyRuntime(
        session_factory,
        adapter,
        resolver,
        orders,
        risk,
        grid,
        RULES,
        clock=clock,
    )


def ticker_for(clock: MutableClock, last: str, bid: str, ask: str) -> Ticker:
    return Ticker(
        symbol=SYMBOL,
        last=D(last),
        bid=D(bid),
        ask=D(ask),
        high_24h=D("0"),
        low_24h=D("0"),
        ts=clock(),
    )


async def set_ticker(
    runtime: StrategyRuntime,
    last: str,
    bid: str,
    ask: str,
    *,
    clock: MutableClock,
) -> None:
    await runtime.on_market(ticker_for(clock, last, bid, ask))


async def set_limits(session_factory, **values: str) -> None:
    async with session_factory() as session:
        row = await session.get(RiskLimitsRow, "USDGO/USDT")
        for key, value in values.items():
            setattr(row, key, D(value))
        await session.commit()


async def _orders_of(session_factory, run_id: str) -> list[Order]:
    async with session_factory() as session:
        return list((await session.execute(select(Order).where(Order.run_id == run_id))).scalars())


async def _intents_of(session_factory, run_id: str) -> list[IntentRow]:
    async with session_factory() as session:
        return list(
            (await session.execute(select(IntentRow).where(IntentRow.run_id == run_id))).scalars()
        )


async def test_start_places_grid_buys_and_persists_intents(
    adapter, session_factory, clock, seeded
) -> None:
    runtime = make_runtime(adapter, session_factory, clock)
    await runtime.refresh_balances(MODE)
    await set_ticker(runtime, "1.0008", "1.0008", "1.0009", clock=clock)

    run_id = await runtime.start(GridParams.default(), MODE, SYMBOL)

    async with session_factory() as session:
        run = await session.get(StrategyRun, run_id)
        assert run is not None
        assert run.status == RunStatus.RUNNING.value
        assert run.started_at is not None
        orders = await _orders_of(session_factory, run_id)
        assert len(orders) == 4
        assert all(o.status == OrderStatus.OPEN.value for o in orders)
        assert all(o.side == Side.BUY.value for o in orders)
        for order in orders:
            expected_qty = quote_to_quantity(D("25"), order.price, RULES.quantity_precision)
            assert order.quantity == expected_qty
            assert D("24.99") < D(order.quote_amount) <= D("25")
        assert {o.purpose for o in orders} == {
            "grid_buy:1.0007",
            "grid_buy:1.0006",
            "grid_buy:1.0005",
            "grid_buy:1.0004",
        }
        intents = await _intents_of(session_factory, run_id)
        assert len(intents) == 4
        assert all(i.status == IntentStatus.SUBMITTED.value for i in intents)
        reservations = list((await session.execute(select(Reservation))).scalars())
        assert len(reservations) == 4
        assert all(r.state == "active" for r in reservations)


async def test_buy_fill_places_sell_at_profit_ticks(
    adapter, session_factory, clock, seeded
) -> None:
    runtime = make_runtime(adapter, session_factory, clock)
    await runtime.refresh_balances(MODE)
    await set_ticker(runtime, "1.0008", "1.0008", "1.0009", clock=clock)
    run_id = await runtime.start(GridParams.default(), MODE, SYMBOL)
    orders = await _orders_of(session_factory, run_id)
    buy = next(o for o in orders if o.purpose == "grid_buy:1.0007")

    fill = await adapter.fill_order(buy.client_oid, update_balance=True)
    await runtime.on_fill_event(fill, MODE)

    async with session_factory() as session:
        sells = list(
            (
                await session.execute(
                    select(Order).where(
                        Order.run_id == run_id,
                        Order.purpose == "grid_sell:1.0007",
                    )
                )
            ).scalars()
        )
        assert len(sells) == 1
        sell = sells[0]
        assert sell.side == Side.SELL.value
        assert sell.status == OrderStatus.OPEN.value
        assert sell.price == D("1.0009")
        assert sell.quantity == D("24.9825")
        assert sell.grid_level_price == D("1.0007")


async def test_risk_rejection_backoff_and_retry(adapter, session_factory, clock, seeded) -> None:
    await set_limits(session_factory, exposure_cap="50")
    runtime = make_runtime(adapter, session_factory, clock)
    await runtime.refresh_balances(MODE)
    await set_ticker(runtime, "1.0008", "1.0008", "1.0009", clock=clock)
    run_id = await runtime.start(GridParams.default(), MODE, SYMBOL)

    orders = await _orders_of(session_factory, run_id)
    assert len([o for o in orders if o.status == OrderStatus.OPEN.value]) == 2
    intents = await _intents_of(session_factory, run_id)
    assert len(intents) == 4
    rejected = [i for i in intents if i.status == IntentStatus.REJECTED.value]
    assert len(rejected) == 2
    assert all(i.reject_code == "risk_exposure_cap" for i in rejected)

    # Additional ticks inside the backoff window are throttled and do not re-attempt.
    for _ in range(5):
        clock.advance(seconds=1)
        await set_ticker(runtime, "1.0008", "1.0008", "1.0009", clock=clock)
    assert len(await _intents_of(session_factory, run_id)) == 4

    # After the 60s backoff, force evaluation re-attempts the rejected levels.
    clock.advance(seconds=61)
    await runtime.evaluate(force=True)
    intents = await _intents_of(session_factory, run_id)
    assert len(intents) == 6
    assert len(await _orders_of(session_factory, run_id)) == 2


async def test_invalid_params_rejected_at_start(adapter, session_factory, clock, seeded) -> None:
    runtime = make_runtime(adapter, session_factory, clock)
    await runtime.refresh_balances(MODE)
    await set_ticker(runtime, "1.0008", "1.0008", "1.0009", clock=clock)

    params = GridParams(buy_levels=(GridLevel(price=D("1.00075"), quote_amount=D("25")),))
    run_id = await runtime.start(params, MODE, SYMBOL)

    async with session_factory() as session:
        run = await session.get(StrategyRun, run_id)
        assert run.status == RunStatus.NEEDS_ATTENTION.value
        assert "price_not_on_tick" in run.status_reason
        assert await _orders_of(session_factory, run_id) == []
        intents = await _intents_of(session_factory, run_id)
        assert len(intents) == 1
        assert intents[0].status == IntentStatus.REJECTED.value
        assert intents[0].reject_code == "price_not_on_tick"


async def test_guard_breach_cancels_orders_and_stops_new_intents(
    adapter, session_factory, clock, seeded
) -> None:
    runtime = make_runtime(adapter, session_factory, clock)
    await runtime.refresh_balances(MODE)
    await set_ticker(runtime, "1.0008", "1.0008", "1.0009", clock=clock)
    run_id = await runtime.start(GridParams.default(), MODE, SYMBOL)

    clock.advance(seconds=1)
    await set_ticker(runtime, "0.9989", "0.9988", "0.9990", clock=clock)

    async with session_factory() as session:
        run = await session.get(StrategyRun, run_id)
        assert run.status == RunStatus.GUARD_TRIGGERED.value
        orders = await _orders_of(session_factory, run_id)
        assert len(orders) == 4
        assert all(o.status == OrderStatus.CANCELED.value for o in orders)
        assert not any(o.side == Side.SELL.value for o in orders)
        intent_count = len(await _intents_of(session_factory, run_id))

    clock.advance(seconds=1)
    await set_ticker(runtime, "0.9989", "0.9988", "0.9990", clock=clock)
    assert len(await _intents_of(session_factory, run_id)) == intent_count


async def test_stop_after_partial_fill_has_no_sell(adapter, session_factory, clock, seeded) -> None:
    runtime = make_runtime(adapter, session_factory, clock)
    await runtime.refresh_balances(MODE)
    await set_ticker(runtime, "1.0008", "1.0008", "1.0009", clock=clock)
    run_id = await runtime.start(GridParams.default(), MODE, SYMBOL)
    buy = next(
        o for o in await _orders_of(session_factory, run_id) if o.purpose == "grid_buy:1.0007"
    )

    fill = await adapter.fill_order(buy.client_oid, quantity=D("10"), update_balance=True)
    await runtime.on_fill_event(fill, MODE)
    await runtime.stop()

    orders = await _orders_of(session_factory, run_id)
    async with session_factory() as session:
        run = await session.get(StrategyRun, run_id)
        assert run.status == RunStatus.STOPPED.value
        assert run.stopped_at is not None
        assert all(o.status == OrderStatus.CANCELED.value for o in orders)
        assert not any(o.side == Side.SELL.value for o in orders)
        pos = await session.get(PositionState, (MODE.value, SYMBOL))
        assert pos is not None
        assert D(pos.robot_qty) == D("10")
        log = (
            (
                await session.execute(
                    select(SystemLog).where(
                        SystemLog.source == "strategy", SystemLog.message == "strategy_stopped"
                    )
                )
            )
            .scalars()
            .first()
        )
        assert log is not None


async def test_pause_keeps_orders_and_resume_replaces_canceled_sell(
    adapter, session_factory, clock, seeded
) -> None:
    runtime = make_runtime(adapter, session_factory, clock)
    await runtime.refresh_balances(MODE)
    await set_ticker(runtime, "1.0008", "1.0008", "1.0009", clock=clock)
    run_id = await runtime.start(GridParams.default(), MODE, SYMBOL)
    buy = next(
        o for o in await _orders_of(session_factory, run_id) if o.purpose == "grid_buy:1.0007"
    )
    fill = await adapter.fill_order(buy.client_oid, update_balance=True)
    await runtime.on_fill_event(fill, MODE)

    await runtime.pause()
    open_orders = [
        o for o in await _orders_of(session_factory, run_id) if o.status == OrderStatus.OPEN.value
    ]
    assert len(open_orders) == 4
    intent_count = len(await _intents_of(session_factory, run_id))
    clock.advance(seconds=1)
    await set_ticker(runtime, "1.0008", "1.0008", "1.0009", clock=clock)
    assert len(await _intents_of(session_factory, run_id)) == intent_count

    sell = next(o for o in open_orders if o.purpose == "grid_sell:1.0007")
    state = adapter.set_order_state(sell.client_oid, OrderStatus.CANCELED, push_event=False)
    await runtime.on_order_event(state, MODE)
    async with session_factory() as session:
        assert (await session.get(Order, sell.id)).status == OrderStatus.CANCELED.value

    await runtime.resume()
    async with session_factory() as session:
        run = await session.get(StrategyRun, run_id)
        assert run.status == RunStatus.RUNNING.value
        sells = list(
            (
                await session.execute(
                    select(Order).where(
                        Order.run_id == run_id,
                        Order.purpose == "grid_sell:1.0007",
                    )
                )
            ).scalars()
        )
        assert len(sells) == 2
        assert any(s.status == OrderStatus.OPEN.value for s in sells)
        assert not any(s.side == Side.BUY.value for s in sells)


async def test_exchange_rejections_backoff_and_needs_attention(
    adapter, session_factory, clock, seeded
) -> None:
    runtime = make_runtime(adapter, session_factory, clock)
    await runtime.refresh_balances(MODE)
    await set_ticker(runtime, "1.0008", "1.0008", "1.0009", clock=clock)
    for _ in range(4):
        adapter.reject_next_place("40008", "insufficient balance")
    run_id = await runtime.start(GridParams.default(), MODE, SYMBOL)
    assert len(await _intents_of(session_factory, run_id)) == 4

    clock.advance(seconds=5)
    for _ in range(4):
        adapter.reject_next_place("40008", "insufficient balance")
    await runtime.evaluate(force=True)
    assert len(await _intents_of(session_factory, run_id)) == 8

    clock.advance(seconds=9)
    adapter.reject_next_place("40008", "insufficient balance")
    await runtime.evaluate(force=True)
    async with session_factory() as session:
        run = await session.get(StrategyRun, run_id)
        assert run.status == RunStatus.NEEDS_ATTENTION.value
        assert "40008" in run.status_reason


async def test_external_holdings_do_not_inflate_sell_quantity(
    adapter, session_factory, clock, seeded
) -> None:
    adapter.set_balance("USDGO", D("100"))
    await set_limits(session_factory, exposure_cap="200")
    runtime = make_runtime(adapter, session_factory, clock)
    await runtime.refresh_balances(MODE)
    await set_ticker(runtime, "1.0008", "1.0008", "1.0009", clock=clock)
    params = GridParams(buy_levels=(GridLevel(price=D("1.0007"), quote_amount=D("25")),))
    run_id = await runtime.start(params, MODE, SYMBOL)
    buy = next(
        o for o in await _orders_of(session_factory, run_id) if o.purpose == "grid_buy:1.0007"
    )

    fill = await adapter.fill_order(buy.client_oid, update_balance=True)
    await runtime.on_fill_event(fill, MODE)

    sell = next(
        o for o in await _orders_of(session_factory, run_id) if o.purpose == "grid_sell:1.0007"
    )
    assert sell.quantity == D("24.9825")
    assert sell.status == OrderStatus.OPEN.value


async def test_emergency_stop_cancels_all_orders_and_audits(
    adapter, session_factory, clock, seeded
) -> None:
    runtime = make_runtime(adapter, session_factory, clock)
    await runtime.refresh_balances(MODE)
    await set_ticker(runtime, "1.0008", "1.0008", "1.0009", clock=clock)
    run_id = await runtime.start(GridParams.default(), MODE, SYMBOL)

    # A second paused run with its own order in the same mode.
    second_run_id = str(uuid4())
    async with session_factory() as session:
        session.add(
            StrategyRun(
                id=second_run_id,
                strategy_type="usdgo_anchor_grid",
                symbol=SYMBOL,
                mode=MODE.value,
                params_json=GridParams.default().to_dict(),
                status=RunStatus.PAUSED.value,
                created_at=clock(),
                started_at=clock(),
                updated_at=clock(),
            )
        )
        await session.commit()
    async with session_factory() as session:
        session.add(
            Order(
                id=str(uuid4()),
                intent_id=None,
                run_id=second_run_id,
                mode=MODE.value,
                client_oid=f"gbot{uuid4().hex}",
                exchange_order_id=None,
                symbol=SYMBOL,
                side=Side.BUY.value,
                order_type=OrderType.LIMIT.value,
                price=D("1.0006"),
                quantity=D("24.985"),
                quote_amount=D("25"),
                filled_qty=D("0"),
                status=OrderStatus.OPEN.value,
                purpose="grid_buy:1.0006",
                created_at=clock(),
                updated_at=clock(),
            )
        )
        await session.commit()

    outcomes = await runtime.emergency_stop(MODE)
    assert len(outcomes) == 5

    async with session_factory() as session:
        runs = list((await session.execute(select(StrategyRun))).scalars())
        assert {r.id for r in runs} == {run_id, second_run_id}
        assert all(r.status == RunStatus.STOPPED.value for r in runs)
        assert all(r.status_reason == "emergency_stop" for r in runs)
        orders = list((await session.execute(select(Order))).scalars())
        assert len(orders) == 5
        assert all(o.status == OrderStatus.CANCELED.value for o in orders)
        assert not any(o.side == Side.SELL.value for o in orders)
        audit = list(
            (
                await session.execute(
                    select(SystemLog).where(
                        SystemLog.source == "audit", SystemLog.message == "emergency_stop"
                    )
                )
            ).scalars()
        )
        assert len(audit) == 1
        assert audit[0].level == "WARNING"


async def test_resume_after_restart_replaces_missing_orders(
    adapter, session_factory, clock, seeded
) -> None:
    runtime = make_runtime(adapter, session_factory, clock)
    await runtime.refresh_balances(MODE)
    await set_ticker(runtime, "1.0008", "1.0008", "1.0009", clock=clock)
    run_id = await runtime.start(GridParams.default(), MODE, SYMBOL)
    order = next(
        o for o in await _orders_of(session_factory, run_id) if o.purpose == "grid_buy:1.0007"
    )

    risk = RiskManager(session_factory, clock=clock)
    orders_mgr = OrderManager(adapter, risk, session_factory, clock=clock)
    action = CancelAction(
        intent_id=str(uuid4()),
        symbol=SYMBOL,
        ref=OrderRef(
            order_id=order.id,
            client_oid=order.client_oid,
            exchange_order_id=order.exchange_order_id,
        ),
    )
    outcome = await orders_mgr.cancel(action, mode=MODE)
    assert outcome.ok

    restarted = make_runtime(adapter, session_factory, clock)
    restarted.set_degraded(True)
    await set_ticker(restarted, "1.0008", "1.0008", "1.0009", clock=clock)
    restarted.set_degraded(False)
    await restarted.resume_after_restart(mode=MODE, reconcile_ok=True)

    async with session_factory() as session:
        run = await session.get(StrategyRun, run_id)
        assert run.status == RunStatus.RUNNING.value
        open_buys = [
            o
            for o in await _orders_of(session_factory, run_id)
            if o.side == Side.BUY.value and o.status == OrderStatus.OPEN.value
        ]
        assert len(open_buys) == 4
        assert {o.purpose for o in open_buys} == {
            "grid_buy:1.0007",
            "grid_buy:1.0006",
            "grid_buy:1.0005",
            "grid_buy:1.0004",
        }
        # No duplicate sells or extra orders.
        assert len(await _orders_of(session_factory, run_id)) == 5
        new_reservations = list(
            (
                await session.execute(select(Reservation).where(Reservation.state == "active"))
            ).scalars()
        )
        assert len(new_reservations) == 4


async def test_resume_after_restart_reconcile_failed_needs_attention(
    adapter, session_factory, clock, seeded
) -> None:
    runtime = make_runtime(adapter, session_factory, clock)
    await runtime.refresh_balances(MODE)
    await set_ticker(runtime, "1.0008", "1.0008", "1.0009", clock=clock)
    run_id = await runtime.start(GridParams.default(), MODE, SYMBOL)

    restarted = make_runtime(adapter, session_factory, clock)
    await restarted.resume_after_restart(mode=MODE, reconcile_ok=False)

    async with session_factory() as session:
        run = await session.get(StrategyRun, run_id)
        assert run.status == RunStatus.NEEDS_ATTENTION.value
        assert run.status_reason


async def test_ack_guard_stops_run_and_cancels_orders(
    adapter, session_factory, clock, seeded
) -> None:
    runtime = make_runtime(adapter, session_factory, clock)
    await runtime.refresh_balances(MODE)
    await set_ticker(runtime, "1.0008", "1.0008", "1.0009", clock=clock)
    run_id = await runtime.start(GridParams.default(), MODE, SYMBOL)
    clock.advance(seconds=1)
    await set_ticker(runtime, "0.9989", "0.9988", "0.9990", clock=clock)

    await runtime.ack_guard()
    async with session_factory() as session:
        run = await session.get(StrategyRun, run_id)
        assert run.status == RunStatus.STOPPED.value
        assert run.status_reason == "acknowledged"
        orders = await _orders_of(session_factory, run_id)
        assert all(o.status == OrderStatus.CANCELED.value for o in orders)
