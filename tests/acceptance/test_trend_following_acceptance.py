"""Independent acceptance scenarios for the trend-following plan.

These tests are owned by QA and deliberately go beyond the implementer's
suite: daily-rollover cancellation with a partially filled remainder, pause /
resume / restart without duplicate orders, missing quote fields, candle
failure backoff and logs, the web candle badges, and risk-limit backoff.
"""

from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

from sqlalchemy import select

from gridbot.db.defaults import ensure_defaults
from gridbot.db.models import (
    IntentRow,
    Order,
    PairStatus,
    Reservation,
    StrategyConfig,
    SystemLog,
)
from gridbot.domain.types import OrderStatus, RunStatus, Side
from gridbot.engine.app import Engine
from gridbot.strategy.protocol import FillView, StrategyView
from gridbot.strategy.trend import TrendFollowingStrategy, TrendParams
from tests.integration import test_multi_pair_engine as support
from tests.integration.test_multi_pair_web import TREND
from tests.integration.test_multi_pair_web import TREND_PARAMS as WEB_TREND_PARAMS
from tests.support.fake_adapter import FakeAdapter

D = support.D
ETH = support.ETHUSDT
ZERO = Decimal("0")


async def _seed_defaults(session_factory) -> None:
    async with session_factory() as session:
        await ensure_defaults(session)
        await session.commit()


async def _order_by_id(session_factory, order_id: str) -> Order:
    async with session_factory() as session:
        row = await session.get(Order, order_id)
    assert row is not None
    return row


async def _intents(session_factory, run_id: str) -> list[IntentRow]:
    async with session_factory() as session:
        rows = (
            await session.scalars(
                select(IntentRow)
                .where(IntentRow.run_id == run_id)
                .order_by(IntentRow.created_at, IntentRow.id)
            )
        ).all()
    return list(rows)


async def _reservation(session_factory, order_id: str) -> Reservation:
    async with session_factory() as session:
        row = (
            await session.scalars(select(Reservation).where(Reservation.order_id == order_id))
        ).one()
    return row


async def _market_logs(session_factory, *, source: str = "market") -> list[SystemLog]:
    async with session_factory() as session:
        rows = (
            await session.scalars(
                select(SystemLog).where(SystemLog.source == source).order_by(SystemLog.id)
            )
        ).all()
    return list(rows)


async def _add_configure_start_trend(
    engine: Engine,
    session_factory,
    *,
    params: dict[str, Any] | None = None,
    push_ticker: bool = True,
) -> str:
    support._command_payload(
        await support._run_command(
            session_factory,
            engine.consumer,
            "add_pair",
            {"symbol": "eth/usdt", "strategy_type": "trend_following"},
        )
    )
    support._command_payload(
        await support._run_command(
            session_factory,
            engine.consumer,
            "update_strategy_config",
            {"symbol": ETH, "params": params or support.TREND_PARAMS},
        )
    )
    if push_ticker:
        engine.adapter.push_market(support._eth_event())
        await support._wait_until(lambda: engine.latest_price(ETH) == D("2050.00"))
        await support._wait_until(lambda: support._runtime_has_ticker(engine, ETH))
    started = support._command_payload(
        await support._run_command(
            session_factory, engine.consumer, "start_strategy", {"symbol": ETH}
        )
    )
    return started["run_id"]


async def test_stale_daily_order_rollover_cancels_partial_fill_and_next_day_sells_net(
    session_factory, tmp_path: Path
) -> None:
    await _seed_defaults(session_factory)
    now = [datetime(2026, 12, 29, 16, 0, 7, tzinfo=UTC)]

    def clock() -> datetime:
        return now[0]

    adapter = FakeAdapter(clock=clock)
    await adapter.add_symbol(ETH, support.RULES_ETHUSDT)
    adapter.set_candles(
        ETH,
        support._daily_candles(
            ["2000", "2000", "2000", "2050"],
            last_open=datetime(2026, 12, 28, 16, 0, tzinfo=UTC),
        ),
    )
    # The periodic loop calls evaluate(force=True) every strategy_eval_s, and
    # force=True bypasses the risk backoff (existing baseline semantics). Use
    # a large strategy_eval_s so only ticker-driven, non-forced evaluations
    # run while the 60 s risk-backoff window is being asserted.
    settings = support._settings(tmp_path).model_copy(update={"strategy_eval_s": 3600.0})
    engine = Engine(settings, adapter=adapter, session_factory=session_factory, clock=clock)
    await engine.start()
    assert engine.consumer is not None
    await engine.consumer.stop()
    adapter.push_market(support._usdgo_event())
    try:
        run_id = await _add_configure_start_trend(engine, session_factory)
        runtime = engine.pair_runtime(ETH)
        assert runtime is not None

        async def has_buy() -> bool:
            orders = await support._orders(session_factory, run_id)
            return len(orders) == 1 and orders[0].status == OrderStatus.OPEN.value

        await support._wait_until(has_buy)
        (buy,) = await support._orders(session_factory, run_id)
        assert (buy.purpose, buy.side, buy.price, buy.quantity) == (
            "trend_buy",
            "buy",
            D("2050.01"),
            D("0.0121"),
        )
        assert (await _reservation(session_factory, buy.id)).state == "active"

        # Partially fill the buy; the remainder must be canceled on the next close.
        await adapter.fill_order(buy.client_oid, quantity=D("0.005"), update_balance=True)

        async def partially_filled() -> bool:
            return (await _order_by_id(session_factory, buy.id)).status == (
                OrderStatus.PARTIALLY_FILLED.value
            )

        await support._wait_until(partially_filled)
        # Re-evaluating the same close while the order is still current never re-places.
        await asyncio.sleep(0.35)
        assert len(await support._orders(session_factory, run_id)) == 1
        assert [row.payload_json["purpose"] for row in await _intents(session_factory, run_id)] == [
            "trend_buy"
        ]

        # Next UTC+8 daily close: the stale remainder is canceled and nothing is placed
        # even though the fresh close (2060) is still above the exit window.
        now[0] = datetime(2026, 12, 30, 16, 0, 7, tzinfo=UTC)
        adapter.set_candles(
            ETH,
            support._daily_candles(
                ["2000", "2000", "2000", "2050", "2060"],
                last_open=datetime(2026, 12, 29, 16, 0, tzinfo=UTC),
            ),
        )
        adapter.push_market(support._eth_event())
        await support._wait_until(lambda: runtime._last_eval == now[0])

        async def canceled() -> bool:
            return (await _order_by_id(session_factory, buy.id)).status == (
                OrderStatus.CANCELED.value
            )

        await support._wait_until(canceled)
        assert (await _order_by_id(session_factory, buy.id)).filled_qty == D("0.005")
        assert (await _reservation(session_factory, buy.id)).state == "released"
        await asyncio.sleep(0.35)
        assert len(await support._orders(session_factory, run_id)) == 1
        intents = await _intents(session_factory, run_id)
        assert [row.payload_json["purpose"] for row in intents] == ["trend_buy", "trend_rollover"]
        assert intents[1].kind == "cancel_orders"

        # The following close breaks below the exit window: sell the net 0.005 position.
        now[0] = datetime(2026, 12, 31, 16, 0, 7, tzinfo=UTC)
        adapter.set_candles(
            ETH,
            support._daily_candles(
                ["2000", "2000", "2050", "2060", "1950"],
                last_open=datetime(2026, 12, 30, 16, 0, tzinfo=UTC),
            ),
        )
        adapter.push_market(support._eth_event())
        await support._wait_until(lambda: runtime._last_eval == now[0])

        async def has_sell() -> bool:
            orders = await support._orders(session_factory, run_id)
            return len(orders) == 2 and any(
                order.purpose == "trend_sell" and order.status == OrderStatus.OPEN.value
                for order in orders
            )

        await support._wait_until(has_sell)
        sell = next(
            order
            for order in await support._orders(session_factory, run_id)
            if order.purpose == "trend_sell"
        )
        assert (sell.side, sell.price, sell.quantity, sell.status) == (
            "sell",
            D("2049.99"),
            D("0.005"),
            OrderStatus.OPEN.value,
        )
        assert (await _order_by_id(session_factory, buy.id)).status == OrderStatus.CANCELED.value
    finally:
        await engine.shutdown()


async def test_pause_resume_and_engine_restart_do_not_duplicate_the_open_trend_order(
    session_factory, tmp_path: Path
) -> None:
    await _seed_defaults(session_factory)
    now = datetime(2026, 12, 29, 16, 0, 7, tzinfo=UTC)
    adapter = FakeAdapter(clock=lambda: now)
    await adapter.add_symbol(ETH, support.RULES_ETHUSDT)
    adapter.set_candles(
        ETH,
        support._daily_candles(
            ["2000", "2000", "2000", "2050"],
            last_open=datetime(2026, 12, 28, 16, 0, tzinfo=UTC),
        ),
    )
    engine = await support._start_engine(
        adapter,
        session_factory,
        tmp_path,
        tickers=[support._usdgo_event()],
        clock=lambda: now,
    )
    try:
        run_id = await _add_configure_start_trend(engine, session_factory)
        runtime = engine.pair_runtime(ETH)
        assert runtime is not None

        async def has_buy() -> bool:
            orders = await support._orders(session_factory, run_id)
            return len(orders) == 1 and orders[0].status == OrderStatus.OPEN.value

        await support._wait_until(has_buy)
        (buy,) = await support._orders(session_factory, run_id)

        # Pause: the order is not withdrawn, and no evaluation happens while paused.
        await support._run_command(
            session_factory, engine.consumer, "pause_strategy", {"symbol": ETH}
        )
        assert (await support._run_row(session_factory, run_id)).status == "paused"
        assert runtime.candles_state == "unknown"
        await asyncio.sleep(0.35)
        orders = await support._orders(session_factory, run_id)
        assert [(order.id, order.status) for order in orders] == [(buy.id, OrderStatus.OPEN.value)]

        # Resume re-evaluates the still-current order and must not re-place it.
        await support._run_command(
            session_factory, engine.consumer, "resume_strategy", {"symbol": ETH}
        )
        assert (await support._run_row(session_factory, run_id)).status == "running"
        await support._wait_until(lambda: runtime._last_eval == now)
        await asyncio.sleep(0.35)
        orders = await support._orders(session_factory, run_id)
        assert [(order.id, order.status) for order in orders] == [(buy.id, OrderStatus.OPEN.value)]
        assert [row.payload_json["purpose"] for row in await _intents(session_factory, run_id)] == [
            "trend_buy"
        ]

        # Restart a new Engine on the same database: the running run is resumed from
        # storage, the still-open order is found and no duplicate buy is placed.
        await engine.shutdown()
        engine = await support._start_engine(
            adapter, session_factory, tmp_path / "restart", clock=lambda: now
        )
        runtime2 = engine.pair_runtime(ETH)
        assert runtime2 is not None
        await support._wait_until(lambda: runtime2._last_eval == now)
        adapter.push_market(support._eth_event())
        await support._wait_until(lambda: engine.latest_price(ETH) == D("2050.00"))
        await support._wait_until(lambda: support._runtime_has_ticker(engine, ETH))
        await asyncio.sleep(0.35)
        orders = await support._orders(session_factory, run_id)
        assert [(order.id, order.status) for order in orders] == [(buy.id, OrderStatus.OPEN.value)]
        assert [row.payload_json["purpose"] for row in await _intents(session_factory, run_id)] == [
            "trend_buy"
        ]
        assert (await _run_row_status(session_factory, run_id)) == "running"
    finally:
        await engine.shutdown()


async def _run_row_status(session_factory, run_id: str) -> str:
    return (await support._run_row(session_factory, run_id)).status


def _trend_view(
    *,
    last_price: Decimal | None,
    best_bid: Decimal | None,
    best_ask: Decimal | None,
    closes: list[str],
    fills: tuple[FillView, ...] = (),
) -> StrategyView:
    candles = support._daily_candles(closes, last_open=datetime(2026, 12, 28, 16, 0, tzinfo=UTC))
    return StrategyView(
        run_id="run",
        symbol=ETH,
        status=RunStatus.RUNNING,
        params=TrendParams.from_dict(support.TREND_PARAMS),
        tick_size=D("0.01"),
        quantity_precision=4,
        last_price=last_price,
        best_bid=best_bid,
        best_ask=best_ask,
        orders=(),
        fills=fills,
        candles=candles,
    )


def test_missing_quote_side_uses_last_but_missing_last_blocks_the_signal() -> None:
    strategy = TrendFollowingStrategy(ETH, D("0.01"), 4)
    params = TrendParams.from_dict(support.TREND_PARAMS)

    # Breakout with neither best_ask nor last: the plan stays silent.
    no_market = strategy.plan(
        _trend_view(
            last_price=None,
            best_bid=None,
            best_ask=None,
            closes=["2000", "2000", "2000", "2050"],
        )
    )
    assert no_market.intents == ()

    # Breakout with only last available: buy at the last price rounded up to the tick.
    last_only = strategy.plan(
        _trend_view(
            last_price=D("2049.991"),
            best_bid=None,
            best_ask=None,
            closes=["2000", "2000", "2000", "2050"],
        )
    )
    (buy,) = last_only.intents
    assert buy.price == D("2050.00")

    # Breakdown with a position but no best_bid and no last: no sell intent.
    position = (
        FillView(
            order_id="o1",
            side=Side.BUY,
            price=D("2000"),
            quantity=D("1"),
            fee=ZERO,
            fee_currency="ETH",
        ),
    )
    no_quote_for_sell = strategy.plan(
        _trend_view(
            last_price=None,
            best_bid=None,
            best_ask=None,
            closes=["2000", "2000", "2000", "1950"],
            fills=position,
        )
    )
    assert no_quote_for_sell.intents == ()

    # Breakdown with only last available: sell at last rounded down to the tick.
    last_only_sell = strategy.plan(
        _trend_view(
            last_price=D("1949.999"),
            best_bid=None,
            best_ask=None,
            closes=["2000", "2000", "2000", "1950"],
            fills=position,
        )
    )
    (sell,) = last_only_sell.intents
    assert (sell.side, sell.price, sell.quantity) == (Side.SELL, D("1949.99"), D("1"))
    assert params.entry_window == 3


async def test_candle_failure_backs_off_ten_seconds_logs_once_and_recovers(
    session_factory, tmp_path: Path
) -> None:
    await _seed_defaults(session_factory)
    now = [datetime(2026, 12, 29, 16, 0, 20, tzinfo=UTC)]

    def clock() -> datetime:
        return now[0]

    adapter = FakeAdapter(clock=clock)
    await adapter.add_symbol(ETH, support.RULES_ETHUSDT)
    candles = support._daily_candles(
        ["2000", "2000", "2000", "2050"],
        last_open=datetime(2026, 12, 28, 16, 0, tzinfo=UTC),
    )
    state = {"fail": True, "calls": 0}

    async def flaky_candles(symbol: str, granularity: str, limit: int = 200):
        state["calls"] += 1
        if state["fail"]:
            raise RuntimeError("provider down")
        return list(candles)

    adapter.candles = flaky_candles  # type: ignore[method-assign]
    engine = await support._start_engine(
        adapter, session_factory, tmp_path, tickers=[support._usdgo_event()], clock=clock
    )
    try:
        run_id = await _add_configure_start_trend(engine, session_factory)
        runtime = engine.pair_runtime(ETH)
        assert runtime is not None
        await support._wait_until(lambda: runtime.candles_state == "error")
        assert state["calls"] == 1
        assert await support._orders(session_factory, run_id) == []

        async def error_logged() -> bool:
            return any(
                row.message == "日线数据不可用" for row in await _market_logs(session_factory)
            )

        await support._wait_until(error_logged)
        logs = await _market_logs(session_factory)
        assert [(row.level, row.message) for row in logs] == [("warning", "日线数据不可用")]
        assert logs[0].detail_json is not None
        detail = logs[0].detail_json
        assert (detail["symbol"], detail["granularity"], detail["state"]) == (
            ETH,
            "1day",
            "error",
        )
        assert "provider down" in detail["error"]

        # Heartbeat copies the state to pair_status for the page badge.
        async def status_error() -> bool:
            return (await support._pair_status(session_factory, ETH)).candles_state == "error"

        await support._wait_until(status_error)

        # Within the 10 s backoff no new provider call is made and the state/log stay put.
        now[0] = datetime(2026, 12, 29, 16, 0, 24, tzinfo=UTC)
        adapter.push_market(support._eth_event())
        await support._wait_until(lambda: runtime._last_eval == now[0])
        await asyncio.sleep(0.25)
        assert state["calls"] == 1
        assert runtime.candles_state == "error"
        assert await support._orders(session_factory, run_id) == []
        assert [row.message for row in await _market_logs(session_factory)] == ["日线数据不可用"]

        # After the backoff the provider is retried, the signal fires and recovery is logged.
        state["fail"] = False
        now[0] = datetime(2026, 12, 29, 16, 0, 31, tzinfo=UTC)
        adapter.push_market(support._eth_event())
        await support._wait_until(lambda: runtime._last_eval == now[0])

        async def recovered() -> bool:
            return (
                runtime.candles_state == "ok"
                and len(await support._orders(session_factory, run_id)) == 1
            )

        await support._wait_until(recovered)
        assert state["calls"] == 2
        logs = await _market_logs(session_factory)
        assert [(row.level, row.message) for row in logs] == [
            ("warning", "日线数据不可用"),
            ("info", "日线数据恢复正常"),
        ]
        assert logs[1].detail_json is not None
        assert logs[1].detail_json["state"] == "ok"
        assert logs[1].detail_json["error"] is None
        assert (await support._orders(session_factory, run_id))[0].purpose == "trend_buy"
    finally:
        await engine.shutdown()


async def test_web_candle_badges_and_pending_trend_configuration(
    authed_client, session_factory
) -> None:
    await _seed_defaults(session_factory)
    now = datetime(2026, 12, 29, 16, 0, 7, tzinfo=UTC)

    async def set_eth(*, params: dict[str, Any] | None, candles_state: str | None) -> None:
        async with session_factory() as session:
            config = await session.get(StrategyConfig, TREND)
            if config is None:
                session.add(
                    StrategyConfig(
                        symbol=TREND,
                        strategy_type="trend_following",
                        params_json=params,
                        created_at=now,
                        updated_at=now,
                    )
                )
            else:
                config.params_json = params
            status_row = await session.get(PairStatus, TREND)
            if status_row is None:
                status_row = PairStatus(symbol=TREND, mode="paper")
                session.add(status_row)
            if candles_state is not None:
                status_row.candles_state = candles_state
            await session.commit()

    # Unconfigured trend pair: pending hint and a disabled start button.
    await set_eth(params=None, candles_state="unknown")
    pending = await authed_client.get("/strategy?pair=ETH-USDT")
    assert pending.status_code == 200
    assert "待配置" in pending.text
    assert "去配置参数" in pending.text
    assert 'disabled title="请先保存策略参数"' in pending.text
    assert "启动（需先配置）" in pending.text

    await set_eth(params=WEB_TREND_PARAMS, candles_state="ok")
    ok = await authed_client.get("/strategy?pair=ETH-USDT")
    assert ok.status_code == 200
    assert "K 线：正常" in ok.text
    assert "日线（UTC+8 收盘）" in ok.text
    assert 'name="entry_window"' in ok.text
    assert 'name="exit_window"' in ok.text
    assert 'name="quote_amount"' in ok.text
    assert 'name="fast_window"' not in ok.text
    assert 'name="slow_window"' not in ok.text

    await set_eth(params=WEB_TREND_PARAMS, candles_state="error")
    error = await authed_client.get("/strategy?pair=ETH-USDT")
    assert error.status_code == 200
    assert "K 线：不可用（暂停决策）" in error.text

    await set_eth(params=WEB_TREND_PARAMS, candles_state="unknown")
    unknown = await authed_client.get("/strategy?pair=ETH-USDT")
    assert unknown.status_code == 200
    assert "K 线：尚未获取" in unknown.text

    # The grid pair keeps its existing page and shows no candle badge.
    grid = await authed_client.get("/strategy?pair=USDGO-USDT")
    assert grid.status_code == 200
    assert "K 线：" not in grid.text
    assert 'name="entry_window"' not in grid.text


async def test_trend_buy_rejected_by_risk_limit_backs_off_sixty_seconds_then_places(
    session_factory, tmp_path: Path
) -> None:
    await _seed_defaults(session_factory)
    now = [datetime(2026, 12, 29, 16, 0, 20, tzinfo=UTC)]

    def clock() -> datetime:
        return now[0]

    adapter = FakeAdapter(clock=clock)
    await adapter.add_symbol(ETH, support.RULES_ETHUSDT)
    adapter.set_candles(
        ETH,
        support._daily_candles(
            ["2000", "2000", "2000", "2050"],
            last_open=datetime(2026, 12, 28, 16, 0, tzinfo=UTC),
        ),
    )
    # The periodic loop calls evaluate(force=True) every strategy_eval_s, and
    # force=True bypasses the risk backoff (existing baseline semantics). Use
    # a large strategy_eval_s so only ticker-driven, non-forced evaluations
    # run while the 60 s risk-backoff window is being asserted.
    settings = support._settings(tmp_path).model_copy(update={"strategy_eval_s": 3600.0})
    engine = Engine(settings, adapter=adapter, session_factory=session_factory, clock=clock)
    await engine.start()
    assert engine.consumer is not None
    await engine.consumer.stop()
    adapter.push_market(support._usdgo_event())
    try:
        await support._run_command(
            session_factory,
            engine.consumer,
            "add_pair",
            {"symbol": "eth/usdt", "strategy_type": "trend_following"},
        )
        await support._run_command(
            session_factory,
            engine.consumer,
            "update_strategy_config",
            {"symbol": ETH, "params": support.TREND_PARAMS},
        )
        await support._run_command(
            session_factory,
            engine.consumer,
            "update_limits",
            {
                "symbol": ETH,
                "per_order_cap": "10",
                "exposure_cap": "100",
                "buy_cumulative_cap": "300",
                "window_hours": 24,
            },
        )
        adapter.push_market(support._eth_event())
        await support._wait_until(lambda: engine.latest_price(ETH) == D("2050.00"))
        await support._wait_until(lambda: support._runtime_has_ticker(engine, ETH))
        started = support._command_payload(
            await support._run_command(
                session_factory, engine.consumer, "start_strategy", {"symbol": ETH}
            )
        )
        run_id = started["run_id"]
        runtime = engine.pair_runtime(ETH)
        assert runtime is not None

        async def rejected() -> bool:
            rows = await _intents(session_factory, run_id)
            return len(rows) == 1 and rows[0].reject_code == "risk_per_order_cap"

        await support._wait_until(rejected)
        assert await support._orders(session_factory, run_id) == []

        # Still inside the 60 s risk backoff: even a fresh ticker places nothing.
        await support._run_command(
            session_factory,
            engine.consumer,
            "update_limits",
            {
                "symbol": ETH,
                "per_order_cap": "30",
                "exposure_cap": "100",
                "buy_cumulative_cap": "300",
                "window_hours": 24,
            },
        )
        now[0] = datetime(2026, 12, 29, 16, 1, 10, tzinfo=UTC)
        adapter.push_market(support._eth_event())
        await support._wait_until(lambda: runtime._last_eval == now[0])
        # Barrier: evaluate() takes the per-pair evaluation lock, so this
        # returns only after any in-flight ticker evaluation has finished.
        await runtime.evaluate()
        assert await support._orders(session_factory, run_id) == []
        assert len(await _intents(session_factory, run_id)) == 1

        # After the 60 s backoff the same signal is evaluated again and the order goes out.
        now[0] = datetime(2026, 12, 29, 16, 1, 25, tzinfo=UTC)
        adapter.push_market(support._eth_event())
        await support._wait_until(lambda: runtime._last_eval == now[0])

        async def placed() -> bool:
            orders = await support._orders(session_factory, run_id)
            return len(orders) == 1 and orders[0].purpose == "trend_buy"

        await support._wait_until(placed)
        (order,) = await support._orders(session_factory, run_id)
        assert (order.side, order.price, order.quantity) == ("buy", D("2050.01"), D("0.0121"))
    finally:
        await engine.shutdown()
