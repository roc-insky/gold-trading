from dataclasses import replace
from datetime import UTC, datetime
from decimal import Decimal

import pytest

from gridbot.domain.types import (
    IntentKind,
    OrderStatus,
    OrderType,
    RunStatus,
    Side,
    TimeInForce,
)
from gridbot.strategy.grid import GridLevel, GridParams, GridStrategy
from gridbot.strategy.protocol import FillView, OrderView, StrategyView

D = Decimal
NOW = datetime(2026, 12, 28, 12, 0, tzinfo=UTC)


def clock() -> datetime:
    return NOW


grid = GridStrategy("USDGO/USDT", D("0.0001"), 4, clock=clock)


def view(**overrides) -> StrategyView:
    fields = {
        "run_id": "run-1",
        "symbol": "USDGO/USDT",
        "status": RunStatus.RUNNING,
        "params": GridParams.default(),
        "tick_size": D("0.0001"),
        "quantity_precision": 4,
        "last_price": D("1.0008"),
        "best_bid": D("1.0008"),
        "best_ask": D("1.0009"),
        "orders": (),
        "fills": (),
    }
    fields.update(overrides)
    return StrategyView(**fields)


def order(**overrides) -> OrderView:
    fields = {
        "id": "order-1",
        "client_oid": "gbot" + "0" * 32,
        "purpose": "grid_buy:1.0007",
        "side": Side.BUY,
        "price": D("1.0007"),
        "quantity": D("24.9825"),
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
        "price": D("1.0007"),
        "quantity": D("24.9825"),
        "fee": D("0"),
        "fee_currency": "USDT",
        "grid_level_price": D("1.0007"),
        "filled_at": NOW,
    }
    fields.update(overrides)
    return FillView(**fields)


def params_with(**overrides) -> dict:
    data = GridParams.default().to_dict()
    data.update(overrides)
    return data


def test_default_params_and_dict_roundtrip():
    p = GridParams.default()
    assert [str(level.price) for level in p.buy_levels] == [
        "1.0007",
        "1.0006",
        "1.0005",
        "1.0004",
    ]
    assert all(level.quote_amount == D("25") for level in p.buy_levels)
    assert p.profit_ticks == 2
    assert p.guard_low == D("0.9990") and p.guard_high == D("1.0020")
    assert p.rearm is True
    assert GridParams.from_dict(p.to_dict()) == p
    assert GridStrategy.default_params() == p
    assert GridStrategy.strategy_type == "usdgo_anchor_grid"


@pytest.mark.parametrize(
    "data",
    [
        params_with(buy_levels=[]),
        params_with(buy_levels=[{"price": "1.0007", "quote_amount": "25"}] * 2),
        params_with(buy_levels=[{"price": "0", "quote_amount": "25"}]),
        params_with(buy_levels=[{"price": "-1", "quote_amount": "25"}]),
        params_with(buy_levels=[{"price": "1.0007", "quote_amount": "0"}]),
        params_with(buy_levels=[{"price": "1.0007", "quote_amount": "-25"}]),
        params_with(buy_levels=[{"price": 1.0007, "quote_amount": "25"}]),
        params_with(guard_low="1.0020", guard_high="0.9990"),
        params_with(guard_low="1.0", guard_high="1.0"),
        params_with(profit_ticks=-1),
        params_with(profit_ticks=1.5),
        params_with(rearm="yes"),
    ],
)
def test_from_dict_rejects_invalid_params(data):
    with pytest.raises(ValueError):
        GridParams.from_dict(data)


def test_price_key_formats_on_tick():
    assert grid.price_key(D("1.0007")) == "1.0007"
    assert grid.price_key(D("1.0")) == "1.0000"
    assert grid.price_key(D("1.00070")) == "1.0007"


def test_start_places_buy_below_best_ask():
    d = grid.plan(view())
    assert [i.purpose for i in d.intents] == [
        "grid_buy:1.0007",
        "grid_buy:1.0006",
        "grid_buy:1.0005",
        "grid_buy:1.0004",
    ]
    assert all(
        i.kind == IntentKind.PLACE_ORDER
        and i.side == Side.BUY
        and i.order_type == OrderType.LIMIT
        and i.quote_amount == D("25")
        and i.time_in_force == TimeInForce.GTC
        for i in d.intents
    )
    assert [i.price for i in d.intents] == [D("1.0007"), D("1.0006"), D("1.0005"), D("1.0004")]
    assert d.guard_triggered is False
    assert all(i.strategy_run_id == "run-1" and i.created_at == NOW for i in d.intents)
    assert len({i.id for i in d.intents}) == 4


def test_level_not_below_best_ask_is_skipped():
    d = grid.plan(view(best_ask=D("1.0006")))
    assert [i.purpose for i in d.intents] == ["grid_buy:1.0005", "grid_buy:1.0004"]


def test_no_buy_without_best_ask():
    assert grid.plan(view(best_ask=None)).intents == ()


def test_filled_buy_creates_sell_at_profit_ticks():
    v = view(
        orders=(
            order(
                purpose="grid_buy:1.0007",
                status=OrderStatus.FILLED,
                filled_qty=D("24.9825"),
                avg_fill_price=D("1.0007"),
                grid_level_price=D("1.0007"),
            ),
        ),
        fills=(
            fill(
                side=Side.BUY,
                price=D("1.0007"),
                quantity=D("24.9825"),
                grid_level_price=D("1.0007"),
            ),
        ),
    )
    d = grid.plan(v)
    sells = [i for i in d.intents if i.purpose == "grid_sell:1.0007"]
    assert len(sells) == 1
    sell = sells[0]
    assert sell.side == Side.SELL and sell.price == D("1.0009") and sell.quantity == D("24.9825")
    assert sell.kind == IntentKind.PLACE_ORDER and sell.order_type == OrderType.LIMIT
    assert not any(i.purpose == "grid_buy:1.0007" for i in d.intents)


def test_partial_fill_waits_for_terminal():
    partial = view(
        orders=(
            order(
                purpose="grid_buy:1.0007",
                status=OrderStatus.PARTIALLY_FILLED,
                filled_qty=D("10"),
                avg_fill_price=D("1.0007"),
                grid_level_price=D("1.0007"),
            ),
        ),
        fills=(fill(quantity=D("10"), grid_level_price=D("1.0007")),),
    )
    purposes = [i.purpose for i in grid.plan(partial).intents]
    assert "grid_sell:1.0007" not in purposes
    assert "grid_buy:1.0007" not in purposes

    canceled = view(
        orders=(
            order(
                purpose="grid_buy:1.0007",
                status=OrderStatus.CANCELED,
                filled_qty=D("10"),
                avg_fill_price=D("1.0007"),
                grid_level_price=D("1.0007"),
            ),
        ),
        fills=(fill(quantity=D("10"), grid_level_price=D("1.0007")),),
    )
    d = grid.plan(canceled)
    sells = [i for i in d.intents if i.purpose == "grid_sell:1.0007"]
    assert len(sells) == 1
    assert sells[0].side == Side.SELL
    assert sells[0].quantity == D("10")
    assert sells[0].price == D("1.0009")
    assert not any(i.purpose == "grid_buy:1.0007" for i in d.intents)


@pytest.mark.parametrize(
    "status",
    [OrderStatus.SUBMITTING, OrderStatus.OPEN, OrderStatus.PARTIALLY_FILLED, OrderStatus.UNKNOWN],
)
def test_active_buy_blocks_duplicate_buy(status):
    v = view(
        orders=(
            order(
                purpose="grid_buy:1.0007",
                status=status,
                grid_level_price=D("1.0007"),
            ),
        ),
    )
    assert "grid_buy:1.0007" not in [i.purpose for i in grid.plan(v).intents]


def test_sell_filled_rearms_buy_when_rearm_true():
    fills = (
        fill(
            side=Side.BUY,
            price=D("1.0007"),
            quantity=D("24.9825"),
            grid_level_price=D("1.0007"),
        ),
        fill(
            order_id="order-2",
            side=Side.SELL,
            price=D("1.0009"),
            quantity=D("24.9825"),
            grid_level_price=D("1.0007"),
        ),
    )
    d = grid.plan(view(fills=fills))
    assert "grid_buy:1.0007" in [i.purpose for i in d.intents]

    params = replace(GridParams.default(), rearm=False)
    d2 = grid.plan(view(params=params, fills=fills))
    assert "grid_buy:1.0007" not in [i.purpose for i in d2.intents]


def test_rearm_after_manual_cancel():
    v = view(
        orders=(
            order(
                purpose="grid_buy:1.0007",
                status=OrderStatus.CANCELED,
                filled_qty=D("0"),
                avg_fill_price=D("0"),
                grid_level_price=D("1.0007"),
            ),
        ),
    )
    d = grid.plan(v)
    assert "grid_buy:1.0007" in [i.purpose for i in d.intents]
    assert all(i.kind == IntentKind.PLACE_ORDER for i in d.intents)


def test_active_sell_is_not_duplicated():
    v = view(
        orders=(
            order(
                id="order-2",
                purpose="grid_sell:1.0007",
                side=Side.SELL,
                price=D("1.0009"),
                quantity=D("24.9825"),
                status=OrderStatus.OPEN,
                grid_level_price=D("1.0007"),
            ),
        ),
        fills=(
            fill(
                side=Side.BUY,
                price=D("1.0007"),
                quantity=D("24.9825"),
                grid_level_price=D("1.0007"),
            ),
        ),
    )
    purposes = [i.purpose for i in grid.plan(v).intents]
    assert "grid_sell:1.0007" not in purposes
    assert "grid_buy:1.0007" not in purposes


def test_guard_breach_cancels_and_flags():
    for price in (D("0.9989"), D("1.0021")):
        d = grid.plan(view(last_price=price))
        assert d.guard_triggered
        assert len(d.intents) == 1
        intent = d.intents[0]
        assert intent.kind == IntentKind.CANCEL_ORDERS
        assert intent.purpose == "guard"
        assert intent.symbol == "USDGO/USDT"
        assert intent.strategy_run_id == "run-1"
        assert intent.created_at == NOW


def test_guard_boundaries_are_inclusive():
    for price in (D("0.9990"), D("1.0020")):
        assert grid.plan(view(last_price=price)).guard_triggered is False


def test_non_running_status_produces_no_intents():
    for st in (
        RunStatus.PAUSED,
        RunStatus.STOPPED,
        RunStatus.GUARD_TRIGGERED,
        RunStatus.NEEDS_ATTENTION,
    ):
        assert grid.plan(view(status=st)).intents == ()


def test_base_fee_reduces_net_sell_quantity():
    params = GridParams(
        buy_levels=(GridLevel(price=D("1.0"), quote_amount=D("10")),),
        profit_ticks=2,
        guard_low=D("0.9"),
        guard_high=D("1.1"),
    )
    v = view(
        params=params,
        last_price=D("1.0"),
        best_bid=D("1.0"),
        best_ask=D("1.0001"),
        fills=(
            fill(
                price=D("1.0"),
                quantity=D("10"),
                fee=D("0.01"),
                fee_currency="USDGO",
                grid_level_price=D("1.0"),
            ),
        ),
    )
    d = grid.plan(v)
    sell = next(i for i in d.intents if i.purpose == "grid_sell:1.0000")
    assert sell.quantity == D("9.99")
    # average cost = quote cost 10 / net bought 9.99; + 2 ticks, rounded up
    assert sell.price == D("1.0013")


def test_quote_fee_is_added_to_cost_basis():
    params = GridParams(
        buy_levels=(GridLevel(price=D("1.0"), quote_amount=D("10")),),
        profit_ticks=2,
        guard_low=D("0.9"),
        guard_high=D("1.1"),
    )
    v = view(
        params=params,
        last_price=D("1.0"),
        best_ask=D("1.0001"),
        fills=(
            fill(
                price=D("1.0"),
                quantity=D("10"),
                fee=D("0.01"),
                fee_currency="USDT",
                grid_level_price=D("1.0"),
            ),
        ),
    )
    sell = next(i for i in grid.plan(v).intents if i.purpose == "grid_sell:1.0000")
    assert sell.quantity == D("10")
    # average cost = (10 * 1.0 + 0.01) / 10 = 1.001; + 2 ticks -> 1.0012
    assert sell.price == D("1.0012")


def test_dust_below_precision_is_treated_as_flat():
    fills = (
        fill(
            side=Side.BUY,
            price=D("1.0007"),
            quantity=D("10.00004"),
            grid_level_price=D("1.0007"),
        ),
        fill(
            order_id="order-2",
            side=Side.SELL,
            price=D("1.0009"),
            quantity=D("10"),
            grid_level_price=D("1.0007"),
        ),
    )
    purposes = [i.purpose for i in grid.plan(view(fills=fills)).intents]
    assert "grid_buy:1.0007" in purposes
    assert "grid_sell:1.0007" not in purposes
