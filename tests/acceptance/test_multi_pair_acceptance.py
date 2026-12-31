"""Independent, paper-only acceptance scenarios for the multi-pair workflow."""

from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime, timedelta

from sqlalchemy import select

from gridbot.db.defaults import ensure_defaults
from gridbot.db.models import StrategyConfig, StrategyRun
from tests.integration import test_multi_pair_engine as support
from tests.integration.test_multi_pair_web import csrf


async def _seed_defaults(session_factory):
    async with session_factory() as session:
        await ensure_defaults(session)
        await session.commit()


async def test_web_configures_two_strategy_types_and_one_can_stop_independently(
    authed_client, session_factory, tmp_path
):
    await _seed_defaults(session_factory)
    adapter = support.FakeAdapter()
    await adapter.add_symbol(support.ETHUSDT, support.RULES_ETHUSDT)
    adapter.set_candles(support.ETHUSDT, support._candles_from_closes(["2000"] * 4))
    engine = await support._start_engine(
        adapter, session_factory, tmp_path, tickers=[support._usdgo_event()]
    )
    token = csrf(authed_client)

    async def post(path, **data):
        response = await authed_client.post(path, data={"csrf_token": token, **data})
        assert response.status_code == 200
        assert "待执行" in response.text
        assert await support._drain(engine.consumer) == 1

    try:
        await support._wait_until(lambda: support._runtime_has_ticker(engine, support.SYMBOL))
        add_page = await authed_client.get("/pairs")
        assert 'value="grid"' in add_page.text
        assert 'value="trend_following"' in add_page.text
        await post("/pairs/add", symbol=" eth/usdt ", strategy_type="trend_following")
        await post(
            "/strategy/config", pair="ETH-USDT", params_json=json.dumps(support.TREND_PARAMS)
        )
        async with session_factory() as session:
            grid = await session.get(StrategyConfig, support.SYMBOL)
            trend = await session.get(StrategyConfig, support.ETHUSDT)
        assert grid.strategy_type == "grid"
        assert trend.strategy_type == "trend_following"
        assert trend.params_json == support.TREND_PARAMS
        grid_page = await authed_client.get("/strategy?pair=USDGO-USDT")
        trend_page = await authed_client.get("/strategy?pair=ETH-USDT")
        assert grid_page.status_code == trend_page.status_code == 200
        assert 'name="fast_window"' not in grid_page.text
        assert 'name="entry_window"' not in grid_page.text
        assert 'name="entry_window"' in trend_page.text
        assert 'name="granularity" value="1day"' in trend_page.text

        adapter.push_market(support._eth_event())
        await support._wait_until(lambda: support._runtime_has_ticker(engine, support.ETHUSDT))
        await post("/strategy/start", pair="USDGO-USDT")
        await post("/strategy/start", pair="ETH-USDT")
        async with session_factory() as session:
            running = (await session.scalars(select(StrategyRun))).all()
        by_symbol = {run.symbol: run.id for run in running if run.status == "running"}
        grid_id = by_symbol[support.SYMBOL]
        trend_id = by_symbol[support.ETHUSDT]
        assert grid_id != trend_id
        grid_orders = await support._orders(session_factory, grid_id)
        assert len(grid_orders) == 4
        assert all(o.purpose.startswith("grid_buy:") for o in grid_orders)
        assert await support._orders(session_factory, trend_id) == []

        trend_runtime = engine.pair_runtime(support.ETHUSDT)
        assert trend_runtime is not None
        adapter.set_candles(
            support.ETHUSDT, support._candles_from_closes(["2000", "2000", "2000", "2050"])
        )
        trend_runtime._candle_cache.clear()

        async def trend_has_order():
            return bool(await support._orders(session_factory, trend_id))

        await support._wait_until(trend_has_order)
        (buy,) = await support._orders(session_factory, trend_id)
        assert (buy.purpose, buy.price, buy.quantity) == (
            "trend_buy",
            support.D("2050.01"),
            support.D("0.0121"),
        )
        await post("/strategy/pause", pair="USDGO-USDT")
        assert (await support._run_row(session_factory, grid_id)).status == "paused"
        await post("/strategy/stop", pair="USDGO-USDT")
        assert (await support._run_row(session_factory, grid_id)).status == "stopped"
        assert (await support._run_row(session_factory, trend_id)).status == "running"
        assert (await support._orders(session_factory, trend_id))[0].status == "open"
        await adapter.fill_order(buy.client_oid, update_balance=True)
        adapter.set_candles(
            support.ETHUSDT, support._candles_from_closes(["2000", "2000", "2000", "1900"])
        )
        trend_runtime._candle_cache.clear()

        async def trend_has_sell():
            orders = await support._orders(session_factory, trend_id)
            return any(o.purpose == "trend_sell" and o.quantity == buy.quantity for o in orders)

        await support._wait_until(trend_has_sell)
        scoped = await authed_client.get("/orders?pair=ETH-USDT")
        assert "trend_sell" in scoped.text
        assert "grid_buy:" not in scoped.text
    finally:
        await engine.shutdown()


async def test_no_trade_on_preclose_candle_response_delivered_after_close(
    session_factory, tmp_path
):
    await _seed_defaults(session_factory)
    boundary = datetime(2026, 12, 30, 16, 0, tzinfo=UTC)
    now = [boundary - timedelta(milliseconds=100)]
    samples = []

    def clock():
        return now[0]

    def rows(last):
        return support._daily_candles(
            ["2000", "2000", "2000", last], last_open=boundary - timedelta(days=1)
        )

    class DelayedCandleAdapter(support.FakeAdapter):
        async def candles(self, symbol, granularity, limit=200):
            if clock() < boundary:
                samples.append("partial")
                snapshot = rows("2050")
                # Delivered after the close but fetched before it (and beyond
                # the 5s settle window at the next evaluation).
                now[0] = boundary + timedelta(seconds=6)
                return snapshot
            samples.append("final")
            return rows("1990")

    adapter = DelayedCandleAdapter(clock=clock)
    await adapter.add_symbol(support.ETHUSDT, support.RULES_ETHUSDT)
    engine = await support._start_engine(
        adapter, session_factory, tmp_path, tickers=[support._usdgo_event()], clock=clock
    )

    async def command(name, **data):
        row = await support._run_command(session_factory, engine.consumer, name, data)
        return support._command_payload(row)

    try:
        await command("add_pair", symbol=support.ETHUSDT, strategy_type="trend_following")
        await command("update_strategy_config", symbol=support.ETHUSDT, params=support.TREND_PARAMS)
        adapter.push_market(support._eth_event())
        await support._wait_until(lambda: support._runtime_has_ticker(engine, support.ETHUSDT))
        result = await command("start_strategy", symbol=support.ETHUSDT)
        assert samples[0] == "partial"
        orders = await support._orders(session_factory, result["run_id"])
        assert [o.purpose for o in orders] == []
        await support._wait_until(lambda: "final" in samples)
        assert await support._orders(session_factory, result["run_id"]) == []
    finally:
        await engine.shutdown()


async def test_emergency_stop_leaves_no_open_order_from_pending_evaluation(
    session_factory, tmp_path, monkeypatch
):
    await _seed_defaults(session_factory)
    adapter = support.FakeAdapter()
    await adapter.add_symbol(support.ETHUSDT, support.RULES_ETHUSDT)
    adapter.set_candles(support.ETHUSDT, support._candles_from_closes(["2000"] * 4))
    engine = await support._start_engine(
        adapter, session_factory, tmp_path, tickers=[support._usdgo_event()]
    )
    entered, release, finished = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def command(name, **data):
        row = await support._run_command(session_factory, engine.consumer, name, data)
        return support._command_payload(row)

    try:
        await command("add_pair", symbol=support.ETHUSDT, strategy_type="trend_following")
        await command("update_strategy_config", symbol=support.ETHUSDT, params=support.TREND_PARAMS)
        adapter.push_market(support._eth_event())
        await support._wait_until(lambda: support._runtime_has_ticker(engine, support.ETHUSDT))
        run_id = (await command("start_strategy", symbol=support.ETHUSDT))["run_id"]
        assert await support._orders(session_factory, run_id) == []

        original_place = engine.orders.place

        async def delayed_place(*args, **kwargs):
            entered.set()
            try:
                await release.wait()
                return await original_place(*args, **kwargs)
            finally:
                finished.set()

        monkeypatch.setattr(engine.orders, "place", delayed_place)
        trend_runtime = engine.pair_runtime(support.ETHUSDT)
        assert trend_runtime is not None
        trend_runtime._candle_cache.clear()
        adapter.set_candles(
            support.ETHUSDT, support._candles_from_closes(["2000", "2000", "2000", "2050"])
        )
        await asyncio.wait_for(entered.wait(), timeout=5)
        async with asyncio.TaskGroup() as tasks:
            stop = tasks.create_task(asyncio.wait_for(command("emergency_stop"), timeout=8))
            try:
                # Give the stop a chance to finish first, but allow a correct stop to
                # wait until the pending order is settled and then cancel it.
                await asyncio.wait({stop}, timeout=1)
            finally:
                release.set()
            await asyncio.wait_for(finished.wait(), timeout=5)

        assert (await support._run_row(session_factory, run_id)).status == "stopped"
        statuses = [o.status for o in await support._orders(session_factory, run_id)]
        assert set(statuses).isdisjoint({"open", "submitting", "partially_filled", "unknown"})
    finally:
        release.set()
        await engine.shutdown()
