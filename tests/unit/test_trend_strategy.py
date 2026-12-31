from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from gridbot.domain.types import (
    Candle,
    IntentKind,
    OrderStatus,
    OrderType,
    RunStatus,
    Side,
    TimeInForce,
)
from gridbot.strategy.protocol import FillView, OrderView, StrategyView
from gridbot.strategy.trend import (
    TREND_BUY_PURPOSE,
    TREND_ROLLOVER_PURPOSE,
    TREND_SELL_PURPOSE,
    TrendFollowingStrategy,
    TrendParams,
)

D = Decimal
NOW = datetime(2026, 12, 28, 12, 0, tzinfo=UTC)
SYMBOL = "ETH/USDT"
PARAMS = TrendParams(entry_window=3, exit_window=2, granularity="1day", quote_amount=D("25"))


def clock() -> datetime:
    return NOW


strategy = TrendFollowingStrategy(SYMBOL, D("0.01"), 4, clock=clock)


def daily_candles(
    closes: list[Decimal],
    *,
    highs: list[Decimal] | None = None,
    lows: list[Decimal] | None = None,
) -> tuple[Candle, ...]:
    """Build daily candles whose last candle closes exactly at NOW."""
    count = len(closes)
    start = NOW - timedelta(days=count)
    high_values = highs if highs is not None else closes
    low_values = lows if lows is not None else closes
    result = []
    for index, close in enumerate(closes):
        ts = start + timedelta(days=index)
        result.append(
            Candle(
                symbol=SYMBOL,
                ts=ts,
                open=close,
                high=high_values[index],
                low=low_values[index],
                close=close,
                volume=D("1"),
            )
        )
    return tuple(result)


def view(**overrides) -> StrategyView:
    fields = {
        "run_id": "run-1",
        "symbol": SYMBOL,
        "status": RunStatus.RUNNING,
        "params": PARAMS,
        "tick_size": D("0.01"),
        "quantity_precision": 4,
        "last_price": D("10.00"),
        "best_bid": D("9.99"),
        "best_ask": D("10.01"),
        "orders": (),
        "fills": (),
        "candles": daily_candles([D("10"), D("10"), D("10"), D("12")]),
    }
    fields.update(overrides)
    return StrategyView(**fields)


def order(**overrides) -> OrderView:
    fields = {
        "id": "order-1",
        "client_oid": "gbot" + "0" * 32,
        "purpose": TREND_BUY_PURPOSE,
        "side": Side.BUY,
        "price": D("10.01"),
        "quantity": D("2.4975"),
        "filled_qty": D("0"),
        "avg_fill_price": D("0"),
        "status": OrderStatus.OPEN,
        "grid_level_price": None,
        "is_plan": False,
        "created_at": NOW,
    }
    fields.update(overrides)
    return OrderView(**fields)


def fill(**overrides) -> FillView:
    fields = {
        "order_id": "order-1",
        "side": Side.BUY,
        "price": D("10.00"),
        "quantity": D("2.5"),
        "fee": D("0"),
        "fee_currency": "USDT",
        "grid_level_price": None,
        "filled_at": NOW,
    }
    fields.update(overrides)
    return FillView(**fields)


# ---- params ---------------------------------------------------------------


def test_default_params_and_roundtrip() -> None:
    params = TrendParams.default()
    assert params.entry_window == 20
    assert params.exit_window == 10
    assert params.granularity == "1day"
    assert params.quote_amount == D("25")
    assert params.candle_limit == 22
    assert TrendParams.from_dict(params.to_dict()) == params


def test_from_dict_accepts_partial_and_string_numbers() -> None:
    params = TrendParams.from_dict({"entry_window": "3", "exit_window": 10, "quote_amount": 50})
    assert params.entry_window == 3
    assert params.exit_window == 10
    assert params.quote_amount == D("50")
    assert params.granularity == "1day"


def test_entry_and_exit_windows_are_independent() -> None:
    params = TrendParams(entry_window=2, exit_window=5)
    assert params.candle_limit == 7


def test_legacy_windows_are_rejected_with_reason() -> None:
    with pytest.raises(ValueError, match="fast_window"):
        TrendParams.from_dict({"fast_window": 5, "slow_window": 20})
    with pytest.raises(ValueError, match="slow_window"):
        TrendParams.from_dict({"slow_window": 20})


@pytest.mark.parametrize(
    "payload",
    [
        {"entry_window": 1},
        {"entry_window": 501},
        {"exit_window": 1},
        {"exit_window": 501},
        {"granularity": "5min"},
        {"granularity": "1M"},
        {"granularity": "1month"},
        {"quote_amount": "0"},
        {"quote_amount": "-1"},
        {"quote_amount": "0.000000001"},
        {"entry_window": 1.5},
        {"entry_window": "abc"},
        {"exit_window": True},
    ],
)
def test_invalid_params_are_rejected(payload: dict) -> None:
    with pytest.raises(ValueError):
        TrendParams.from_dict(payload)


# ---- planning -------------------------------------------------------------


def test_breakout_buys_quote_amount_at_ask() -> None:
    decision = strategy.plan(view())
    assert len(decision.intents) == 1
    intent = decision.intents[0]
    assert intent.kind == IntentKind.PLACE_ORDER
    assert intent.side == Side.BUY
    assert intent.order_type == OrderType.LIMIT
    assert intent.quote_amount == D("25")
    assert intent.price == D("10.01")
    assert intent.quantity is None
    assert intent.time_in_force == TimeInForce.GTC
    assert intent.purpose == TREND_BUY_PURPOSE


def test_breakout_rounds_price_up_to_tick() -> None:
    decision = strategy.plan(view(best_ask=D("10.013"), last_price=D("10.00")))
    assert decision.intents[0].price == D("10.02")


def test_breakout_falls_back_to_last_price_when_ask_missing() -> None:
    decision = strategy.plan(view(best_ask=None, last_price=D("10.007")))
    assert decision.intents[0].price == D("10.01")


def test_breakout_uses_prior_window_high_not_current_high() -> None:
    candles = daily_candles(
        [D("10"), D("10"), D("10"), D("12")],
        highs=[D("10"), D("10"), D("10"), D("99")],
        lows=[D("9"), D("9"), D("9"), D("9")],
    )
    decision = strategy.plan(view(candles=candles))
    assert decision.intents[0].side == Side.BUY


def test_equal_to_upper_does_not_buy() -> None:
    candles = daily_candles([D("10"), D("10"), D("10"), D("10")])
    assert strategy.plan(view(candles=candles)).intents == ()


def test_breakdown_sells_net_position_at_bid() -> None:
    fills = (
        fill(quantity=D("3"), fee=D("0.01"), fee_currency="ETH"),
        fill(side=Side.SELL, quantity=D("0.5"), fee_currency="USDT"),
    )
    decision = strategy.plan(
        view(candles=daily_candles([D("10"), D("10"), D("10"), D("8")]), fills=fills)
    )
    assert len(decision.intents) == 1
    intent = decision.intents[0]
    assert intent.side == Side.SELL
    assert intent.quantity == D("2.49")
    assert intent.quote_amount is None
    assert intent.price == D("9.99")
    assert intent.purpose == TREND_SELL_PURPOSE


def test_breakdown_rounds_price_down_to_tick() -> None:
    decision = strategy.plan(
        view(
            candles=daily_candles([D("10"), D("10"), D("10"), D("8")]),
            fills=(fill(),),
            best_bid=D("9.996"),
        )
    )
    assert decision.intents[0].price == D("9.99")


def test_breakdown_without_position_does_not_short() -> None:
    decision = strategy.plan(view(candles=daily_candles([D("10"), D("10"), D("10"), D("8")])))
    assert decision.intents == ()


def test_breakout_with_existing_position_does_not_add() -> None:
    decision = strategy.plan(view(fills=(fill(),)))
    assert decision.intents == ()


def test_insufficient_candles_produce_nothing() -> None:
    # max(entry=3, exit=2) + 1 = 4 closed candles are required.
    assert strategy.plan(view(candles=daily_candles([D("10"), D("10"), D("10")]))).intents == ()


def test_candles_are_sorted_by_timestamp() -> None:
    ordered = list(daily_candles([D("10"), D("10"), D("10"), D("12")]))
    shuffled = (ordered[2], ordered[0], ordered[3], ordered[1])
    assert strategy.plan(view(candles=tuple(shuffled))).intents[0].side == Side.BUY


def test_forming_candle_is_ignored_until_its_daily_interval_closes() -> None:
    now = [datetime(2026, 12, 30, 3, 34, 51, tzinfo=UTC)]

    def clock() -> datetime:
        return now[0]

    strat = TrendFollowingStrategy(SYMBOL, D("0.01"), 4, clock=clock)
    params = TrendParams(entry_window=2, exit_window=2, quote_amount=D("25"))
    timestamps = [
        datetime(2026, 12, 27, 0, 0, tzinfo=UTC),
        datetime(2026, 12, 28, 0, 0, tzinfo=UTC),
        datetime(2026, 12, 29, 0, 0, tzinfo=UTC),
        datetime(2026, 12, 30, 0, 0, tzinfo=UTC),
    ]
    closes = [D("10"), D("10"), D("10"), D("12")]
    candles = tuple(
        Candle(
            symbol=SYMBOL,
            ts=ts,
            open=close,
            high=close,
            low=close,
            close=close,
            volume=D("1"),
        )
        for ts, close in zip(timestamps, closes, strict=True)
    )
    forming = view(params=params, candles=candles, best_ask=D("12.01"))
    # The 2026-12-30 candle is still forming at 2026-12-30 03:34 UTC; the
    # last closed candle (2026-12-29, close 10) has not broken out.
    assert strat.plan(forming).intents == ()

    # At the exact close boundary the 2026-12-30 candle becomes usable.
    now[0] = datetime(2026, 12, 31, 0, 0, tzinfo=UTC)
    decision = strat.plan(forming)
    assert len(decision.intents) == 1
    assert decision.intents[0].side == Side.BUY
    assert decision.intents[0].price == D("12.01")


def test_active_trend_order_blocks_new_entries() -> None:
    assert strategy.plan(view(orders=(order(),))).intents == ()
    sell = order(side=Side.SELL, purpose=TREND_SELL_PURPOSE, price=D("9.99"))
    assert (
        strategy.plan(
            view(
                candles=daily_candles([D("10"), D("10"), D("10"), D("8")]),
                fills=(fill(),),
                orders=(sell,),
            )
        ).intents
        == ()
    )


def test_stale_trend_order_is_canceled_and_no_new_order_is_placed() -> None:
    stale = order(created_at=NOW - timedelta(days=2))
    decision = strategy.plan(view(orders=(stale,)))
    assert len(decision.intents) == 1
    intent = decision.intents[0]
    assert intent.kind == IntentKind.CANCEL_ORDERS
    assert intent.purpose == TREND_ROLLOVER_PURPOSE
    assert intent.symbol == SYMBOL


def test_partially_filled_stale_order_is_canceled() -> None:
    stale = order(status=OrderStatus.PARTIALLY_FILLED, created_at=NOW - timedelta(days=2))
    decision = strategy.plan(view(orders=(stale,)))
    assert decision.intents[0].kind == IntentKind.CANCEL_ORDERS


def test_terminal_or_non_trend_order_does_not_block() -> None:
    terminal = order(status=OrderStatus.CANCELED)
    decision = strategy.plan(view(orders=(terminal,)))
    assert len(decision.intents) == 1
    other = order(purpose="grid_buy:10.00")
    assert len(strategy.plan(view(orders=(other,))).intents) == 1


def test_only_running_runs_plan() -> None:
    assert strategy.plan(view(status=RunStatus.PAUSED)).intents == ()
    assert strategy.plan(view(status=RunStatus.STOPPED)).intents == ()
