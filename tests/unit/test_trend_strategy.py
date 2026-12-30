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
    TREND_SELL_PURPOSE,
    TrendFollowingStrategy,
    TrendParams,
)

D = Decimal
NOW = datetime(2026, 12, 28, 12, 0, tzinfo=UTC)
SYMBOL = "ETH/USDT"
PARAMS = TrendParams(fast_window=2, slow_window=3, granularity="5min", quote_amount=D("25"))


def clock() -> datetime:
    return NOW


strategy = TrendFollowingStrategy(SYMBOL, D("0.01"), 4, clock=clock)


def candles(closes: list[Decimal]) -> tuple[Candle, ...]:
    start = NOW - timedelta(minutes=5 * len(closes))
    result = []
    for index, close in enumerate(closes):
        ts = start + timedelta(minutes=5 * index)
        result.append(
            Candle(
                symbol=SYMBOL,
                ts=ts,
                open=close,
                high=close,
                low=close,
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
        "candles": candles([D("10"), D("10"), D("10"), D("12")]),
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
    assert params.fast_window == 5
    assert params.slow_window == 20
    assert params.granularity == "5min"
    assert params.quote_amount == D("25")
    assert params.candle_limit == 22
    assert TrendParams.from_dict(params.to_dict()) == params


def test_from_dict_accepts_partial_and_string_numbers() -> None:
    params = TrendParams.from_dict({"fast_window": "3", "slow_window": 10, "quote_amount": 50})
    assert params.fast_window == 3
    assert params.slow_window == 10
    assert params.quote_amount == D("50")
    assert params.granularity == "5min"


def test_legacy_1month_granularity_is_normalized_to_bitget_1M() -> None:
    params = TrendParams.from_dict({"granularity": "1month"})
    assert params.granularity == "1M"
    assert params.to_dict()["granularity"] == "1M"


@pytest.mark.parametrize(
    "payload",
    [
        {"fast_window": 0},
        {"slow_window": 5},
        {"slow_window": 501},
        {"granularity": "2min"},
        {"quote_amount": "0"},
        {"quote_amount": "-1"},
        {"fast_window": 1.5},
        {"fast_window": "abc"},
        {"slow_window": True},
    ],
)
def test_invalid_params_are_rejected(payload: dict) -> None:
    with pytest.raises(ValueError):
        TrendParams.from_dict(payload)


# ---- planning -------------------------------------------------------------


def test_golden_cross_buys_quote_amount_at_ask() -> None:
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


def test_golden_cross_rounds_price_up_to_tick() -> None:
    decision = strategy.plan(view(best_ask=D("10.013"), last_price=D("10.00")))
    assert decision.intents[0].price == D("10.02")


def test_golden_cross_falls_back_to_last_price_when_ask_missing() -> None:
    decision = strategy.plan(view(best_ask=None, last_price=D("10.007")))
    assert decision.intents[0].price == D("10.01")


def test_death_cross_sells_net_position_at_bid() -> None:
    fills = (
        fill(quantity=D("3"), fee=D("0.01"), fee_currency="ETH"),
        fill(side=Side.SELL, quantity=D("0.5"), fee_currency="USDT"),
    )
    decision = strategy.plan(
        view(candles=candles([D("10"), D("10"), D("10"), D("8")]), fills=fills)
    )
    assert len(decision.intents) == 1
    intent = decision.intents[0]
    assert intent.side == Side.SELL
    assert intent.quantity == D("2.49")
    assert intent.quote_amount is None
    assert intent.price == D("9.99")
    assert intent.purpose == TREND_SELL_PURPOSE


def test_death_cross_rounds_price_down_to_tick() -> None:
    decision = strategy.plan(
        view(
            candles=candles([D("10"), D("10"), D("10"), D("8")]),
            fills=(fill(),),
            best_bid=D("9.996"),
        )
    )
    assert decision.intents[0].price == D("9.99")


def test_death_cross_without_position_does_nothing() -> None:
    decision = strategy.plan(view(candles=candles([D("10"), D("10"), D("10"), D("8")])))
    assert decision.intents == ()


def test_golden_cross_with_existing_position_does_not_add() -> None:
    decision = strategy.plan(view(fills=(fill(),)))
    assert decision.intents == ()


def test_flat_or_insufficient_candles_produce_nothing() -> None:
    assert strategy.plan(view(candles=candles([D("10"), D("10"), D("10")]))).intents == ()
    assert strategy.plan(view(candles=candles([D("10"), D("10"), D("10"), D("10")]))).intents == ()


def test_candles_are_sorted_by_timestamp() -> None:
    ordered = list(candles([D("10"), D("10"), D("10"), D("12")]))
    shuffled = (ordered[2], ordered[0], ordered[3], ordered[1])
    assert strategy.plan(view(candles=tuple(shuffled))).intents[0].side == Side.BUY


def test_forming_candle_is_ignored_until_its_interval_closes() -> None:
    now = [datetime(2026, 12, 30, 3, 34, 51, tzinfo=UTC)]

    def clock() -> datetime:
        return now[0]

    strat = TrendFollowingStrategy(SYMBOL, D("0.01"), 4, clock=clock)
    params = TrendParams(fast_window=2, slow_window=3, granularity="5min", quote_amount=D("25"))
    timestamps = [
        datetime(2026, 12, 30, 3, 15, tzinfo=UTC),
        datetime(2026, 12, 30, 3, 20, tzinfo=UTC),
        datetime(2026, 12, 30, 3, 25, tzinfo=UTC),
        datetime(2026, 12, 30, 3, 30, tzinfo=UTC),
    ]
    closes = [D("2000"), D("2000"), D("2000"), D("2050")]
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
    forming = view(params=params, candles=candles, best_ask=D("2050.01"))
    assert strat.plan(forming).intents == ()

    # At the exact close boundary the fourth candle becomes usable.
    now[0] = datetime(2026, 12, 30, 3, 35, tzinfo=UTC)
    decision = strat.plan(forming)
    assert len(decision.intents) == 1
    assert decision.intents[0].side == Side.BUY
    assert decision.intents[0].price == D("2050.01")


def test_active_trend_order_blocks_new_entries() -> None:
    assert strategy.plan(view(orders=(order(),))).intents == ()
    sell = order(side=Side.SELL, purpose=TREND_SELL_PURPOSE, price=D("9.99"))
    assert (
        strategy.plan(
            view(
                candles=candles([D("10"), D("10"), D("10"), D("8")]),
                fills=(fill(),),
                orders=(sell,),
            )
        ).intents
        == ()
    )


def test_terminal_or_non_trend_order_does_not_block() -> None:
    terminal = order(status=OrderStatus.CANCELED)
    decision = strategy.plan(view(orders=(terminal,)))
    assert len(decision.intents) == 1
    other = order(purpose="grid_buy:10.00")
    assert len(strategy.plan(view(orders=(other,))).intents) == 1


def test_only_running_runs_plan() -> None:
    assert strategy.plan(view(status=RunStatus.PAUSED)).intents == ()
    assert strategy.plan(view(status=RunStatus.STOPPED)).intents == ()
