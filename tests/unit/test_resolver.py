import dataclasses
from datetime import UTC, datetime
from decimal import Decimal

from gridbot.domain.types import (
    AccountSnapshot,
    Balance,
    CancelAction,
    CancelOrdersAction,
    CancelPlanAction,
    Capabilities,
    Intent,
    IntentKind,
    Mode,
    ModifyPlanAction,
    OrderRef,
    OrderType,
    PlaceAction,
    PlacePlanAction,
    ReplaceAction,
    Resolution,
    Side,
    SymbolRules,
    Target,
    TimeInForce,
    Trigger,
)
from gridbot.resolver import IntentResolver, ResolveContext

D = Decimal
r = IntentResolver()

DEFAULT_RULES = SymbolRules(
    symbol="USDGO/USDT",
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

ALL_CAPABILITIES = Capabilities(
    plan_orders=True,
    cancel_replace=True,
    batch_orders=True,
    ws_private=True,
    ws_public=True,
    plan_sub_orders=True,
)

NOW = datetime(2026, 12, 28, tzinfo=UTC)
DEFAULT_USDT = D("100")
DEFAULT_USDGO = D("0")
DEFAULT_LAST_PRICE = D("1.0008")
CLIENT_OID = "gbot" + "a" * 32
PLAN_REF = OrderRef(order_id="order-1", client_oid=CLIENT_OID, exchange_order_id="ex-1")


def ctx(
    *,
    rules: SymbolRules = DEFAULT_RULES,
    capabilities: Capabilities = ALL_CAPABILITIES,
    usdt: Decimal = DEFAULT_USDT,
    usdgo: Decimal = DEFAULT_USDGO,
    refs: dict[str, OrderRef] | None = None,
    last_price: Decimal | None = DEFAULT_LAST_PRICE,
    run_id: str = "run-1",
    mode: Mode = Mode.PAPER,
    quote_usdt_rate: Decimal | None = None,
) -> ResolveContext:
    snapshot = AccountSnapshot(
        balances=(
            Balance(asset="USDT", available=usdt, frozen=D("0")),
            Balance(asset="USDGO", available=usdgo, frozen=D("0")),
        ),
        fetched_at=NOW,
    )
    return ResolveContext(
        run_id=run_id,
        mode=mode,
        rules=rules,
        capabilities=capabilities,
        balances=snapshot,
        refs=refs or {},
        last_price=last_price,
        quote_usdt_rate=quote_usdt_rate,
    )


def ctx_with(**kwargs) -> ResolveContext:
    return ctx(**kwargs)


def intent(**kwargs) -> Intent:
    fields = {
        "id": "intent-1",
        "strategy_run_id": "run-1",
        "created_at": NOW,
        "kind": IntentKind.PLACE_ORDER,
        "symbol": "USDGO/USDT",
    }
    fields.update(kwargs)
    return Intent(**fields)


def test_limit_buy_by_quote_amount_converts_quantity():
    res = r.resolve(
        intent(
            side=Side.BUY,
            order_type=OrderType.LIMIT,
            quote_amount=D("25"),
            price=D("1.0007"),
            purpose="grid_buy:1.0007",
        ),
        ctx(),
    )
    assert res.rejected is None
    assert isinstance(res, Resolution) and res.intent_id == "intent-1"
    a = res.actions[0]
    assert isinstance(a, PlaceAction)
    assert a.intent_id == "intent-1"
    assert a.order.symbol == "USDGO/USDT"
    assert a.order.side is Side.BUY and a.order.order_type is OrderType.LIMIT
    assert a.order.price == D("1.0007")
    assert a.order.quantity == D("24.9825")
    assert a.order.quote_amount == D("24.99998775")
    assert a.order.grid_level_price == D("1.0007")
    assert a.order.time_in_force is TimeInForce.GTC
    assert a.order.is_plan is False and a.order.trigger is None
    assert a.order.purpose == "grid_buy:1.0007"


def test_quantity_buy_uses_given_quantity():
    res = r.resolve(
        intent(side=Side.BUY, order_type=OrderType.LIMIT, quantity=D("10"), price=D("1.0007")),
        ctx(),
    )
    a = res.actions[0]
    assert isinstance(a, PlaceAction)
    assert a.order.quantity == D("10")
    assert a.order.quote_amount == D("10.007")
    # quantity takes precedence when both quantity and quote_amount are supplied
    both = r.resolve(
        intent(
            side=Side.BUY,
            order_type=OrderType.LIMIT,
            quantity=D("10"),
            quote_amount=D("25"),
            price=D("1.0007"),
        ),
        ctx(),
    )
    assert both.actions[0].order.quantity == D("10")


def test_quantity_is_floored_to_precision():
    res = r.resolve(
        intent(
            side=Side.BUY, order_type=OrderType.LIMIT, quantity=D("10.00019"), price=D("1.0007")
        ),
        ctx(),
    )
    assert isinstance(res.actions[0], PlaceAction)
    assert res.actions[0].order.quantity == D("10.0001")


def test_market_buy_rejected_and_market_sell_allowed():
    res = r.resolve(intent(side=Side.BUY, order_type=OrderType.MARKET, quantity=D("1")), ctx())
    assert res.rejected is not None and res.rejected.code == "market_buy_not_allowed"
    assert res.actions == ()
    res = r.resolve(
        intent(side=Side.SELL, order_type=OrderType.MARKET, quantity=D("1")),
        ctx_with(usdgo=D("10")),
    )
    a = res.actions[0]
    assert isinstance(a, PlaceAction)
    assert a.order.side is Side.SELL and a.order.order_type is OrderType.MARKET
    assert a.order.price is None
    assert a.order.quantity == D("1")
    assert a.order.quote_amount == D("1.0008")
    # A market sell with quantity still resolves without a reference price.
    no_ref = r.resolve(
        intent(side=Side.SELL, order_type=OrderType.MARKET, quantity=D("1")),
        ctx(usdgo=D("10"), last_price=None),
    )
    assert isinstance(no_ref.actions[0], PlaceAction)
    assert no_ref.actions[0].order.quote_amount is None


def test_plan_buy_must_be_limit_and_trigger_required():
    res = r.resolve(
        intent(
            kind=IntentKind.PLACE_PLAN_ORDER,
            side=Side.BUY,
            order_type=OrderType.MARKET,
            quantity=D("1"),
            price=D("1.0007"),
        ),
        ctx(),
    )
    assert res.rejected is not None and res.rejected.code == "plan_buy_must_be_limit"
    res = r.resolve(
        intent(
            kind=IntentKind.PLACE_PLAN_ORDER,
            side=Side.BUY,
            order_type=OrderType.LIMIT,
            quote_amount=D("25"),
            price=D("1.0007"),
        ),
        ctx(),
    )
    assert res.rejected is not None and res.rejected.code == "missing_trigger"
    trigger = Trigger(trigger_type="market_price", trigger_price=D("1.0005"))
    res = r.resolve(
        intent(
            kind=IntentKind.PLACE_PLAN_ORDER,
            side=Side.BUY,
            order_type=OrderType.LIMIT,
            quote_amount=D("25"),
            price=D("1.0007"),
            trigger=trigger,
            purpose="grid_buy:1.0007",
        ),
        ctx(),
    )
    a = res.actions[0]
    assert isinstance(a, PlacePlanAction)
    assert a.order.is_plan is True
    assert a.order.trigger == trigger
    assert a.order.price == D("1.0007")
    assert a.order.quantity == D("24.9825")
    assert a.order.quote_amount == D("24.99998775")
    assert a.order.grid_level_price == D("1.0007")


def test_plan_sell_market_is_allowed():
    trigger = Trigger(trigger_type="market_price", trigger_price=D("1.0010"))
    res = r.resolve(
        intent(
            kind=IntentKind.PLACE_PLAN_ORDER,
            side=Side.SELL,
            order_type=OrderType.MARKET,
            quantity=D("2"),
            trigger=trigger,
        ),
        ctx(usdgo=D("10")),
    )
    a = res.actions[0]
    assert isinstance(a, PlacePlanAction)
    assert a.order.price is None
    assert a.order.is_plan is True
    assert a.order.quantity == D("2")
    assert a.order.quote_amount == D("2.0016")


def test_plan_trigger_requires_type_and_tick_alignment():
    res = r.resolve(
        intent(
            kind=IntentKind.PLACE_PLAN_ORDER,
            side=Side.BUY,
            order_type=OrderType.LIMIT,
            quote_amount=D("25"),
            price=D("1.0007"),
            trigger=Trigger(trigger_type="", trigger_price=D("1.0005")),
        ),
        ctx(),
    )
    assert res.rejected is not None and res.rejected.code == "missing_trigger"
    res = r.resolve(
        intent(
            kind=IntentKind.PLACE_PLAN_ORDER,
            side=Side.BUY,
            order_type=OrderType.LIMIT,
            quote_amount=D("25"),
            price=D("1.0007"),
            trigger=Trigger(trigger_type="market_price", trigger_price=D("1.00055")),
        ),
        ctx(),
    )
    assert res.rejected is not None and res.rejected.code == "price_not_on_tick"


def test_price_must_be_on_tick():
    res = r.resolve(
        intent(side=Side.BUY, order_type=OrderType.LIMIT, quote_amount=D("25"), price=D("1.00075")),
        ctx(),
    )
    assert res.rejected is not None and res.rejected.code == "price_not_on_tick"
    res = r.resolve(
        intent(side=Side.BUY, order_type=OrderType.LIMIT, quote_amount=D("25"), price=D("0")),
        ctx(),
    )
    assert res.rejected is not None and res.rejected.code == "price_not_on_tick"
    res = r.resolve(
        intent(side=Side.BUY, order_type=OrderType.LIMIT, quote_amount=D("25")),
        ctx(),
    )
    assert res.rejected is not None and res.rejected.code == "missing_price"


def test_quantity_floored_and_min_checks():
    res = r.resolve(
        intent(side=Side.BUY, order_type=OrderType.LIMIT, quantity=D("0.00001"), price=D("1.0007")),
        ctx(),
    )
    assert res.rejected is not None and res.rejected.code == "invalid_quantity"
    res = r.resolve(
        intent(side=Side.BUY, order_type=OrderType.LIMIT, quote_amount=D("0.9"), price=D("1")),
        ctx(),
    )
    assert res.rejected is not None and res.rejected.code == "below_min_trade_usdt"
    res = r.resolve(
        intent(side=Side.BUY, order_type=OrderType.LIMIT, price=D("1"), quantity=D("20000001")),
        ctx(),
    )
    assert res.rejected is not None and res.rejected.code == "above_max_order_amount"


def test_min_trade_amount_and_market_max_amount():
    rules = dataclasses.replace(DEFAULT_RULES, min_trade_usdt=D("0"), min_trade_amount=D("1"))
    res = r.resolve(
        intent(side=Side.BUY, order_type=OrderType.LIMIT, quantity=D("0.5"), price=D("1")),
        ctx(rules=rules),
    )
    assert res.rejected is not None and res.rejected.code == "below_min_trade_amount"
    rules = dataclasses.replace(DEFAULT_RULES, max_market_amount=D("5"))
    res = r.resolve(
        intent(side=Side.SELL, order_type=OrderType.MARKET, quantity=D("10")),
        ctx(rules=rules, usdgo=D("100")),
    )
    assert res.rejected is not None and res.rejected.code == "above_max_order_amount"


ETHBTC_RULES = dataclasses.replace(
    DEFAULT_RULES,
    symbol="ETH/BTC",
    base_asset="ETH",
    quote_asset="BTC",
    price_tick=D("0.00001"),
    price_precision=5,
    quantity_precision=2,
    min_trade_usdt=D("1"),
    min_trade_amount=D("0"),
    max_limit_amount=D("100"),
    max_market_amount=D("10"),
)


def test_non_usdt_quote_min_notional_converted_to_usdt():
    # 0.01 ETH @ 0.03208 BTC = 0.0003208 BTC; at BTC/USDT=48162.64 that is ~15.45 USDT,
    # so it clears the 1 USDT minimum even though the raw quote amount (0.0003208 BTC) is < 1.
    resolved = r.resolve(
        intent(
            symbol="ETH/BTC",
            side=Side.BUY,
            order_type=OrderType.LIMIT,
            price=D("0.03208"),
            quantity=D("0.01"),
            purpose="grid_buy:0.03208",
        ),
        ctx(rules=ETHBTC_RULES, quote_usdt_rate=D("48162.64")),
    )
    assert resolved.rejected is None
    assert isinstance(resolved.actions[0], PlaceAction)

    # 0.01 ETH @ 0.002 BTC = 0.00002 BTC; at BTC/USDT=48162.64 that is ~0.96 USDT < 1.
    rejected = r.resolve(
        intent(
            symbol="ETH/BTC",
            side=Side.BUY,
            order_type=OrderType.LIMIT,
            price=D("0.002"),
            quantity=D("0.01"),
        ),
        ctx(rules=ETHBTC_RULES, quote_usdt_rate=D("48162.64")),
    )
    assert rejected.rejected is not None
    assert rejected.rejected.code == "below_min_trade_usdt"
    assert "USDT" in rejected.rejected.detail


def test_non_usdt_quote_without_rate_rejects_buy():
    # Without a USDT rate the local minimum-notional check cannot run, so the
    # buy is rejected instead of silently bypassing the check; the sell path
    # (risk-reducing exit) still falls through to the exchange's own minimum.
    rejected = r.resolve(
        intent(
            symbol="ETH/BTC",
            side=Side.BUY,
            order_type=OrderType.LIMIT,
            price=D("0.002"),
            quantity=D("0.01"),
        ),
        ctx(rules=ETHBTC_RULES, quote_usdt_rate=None),
    )
    assert rejected.rejected is not None
    assert rejected.rejected.code == "price_unavailable"

    # USDT-quoted pairs keep comparing directly without any rate.
    rejected = r.resolve(
        intent(side=Side.BUY, order_type=OrderType.LIMIT, quote_amount=D("0.9"), price=D("1")),
        ctx(),
    )
    assert rejected.rejected is not None and rejected.rejected.code == "below_min_trade_usdt"


def test_sell_rejects_insufficient_available_balance():
    res = r.resolve(
        intent(side=Side.SELL, order_type=OrderType.LIMIT, quantity=D("5"), price=D("1.0007")),
        ctx_with(usdgo=D("4.9")),
    )
    assert res.rejected is not None and res.rejected.code == "insufficient_available_balance"
    assert "USDGO" in res.rejected.detail
    ok = r.resolve(
        intent(side=Side.SELL, order_type=OrderType.LIMIT, quantity=D("5"), price=D("1.0007")),
        ctx_with(usdgo=D("5")),
    )
    assert ok.rejected is None and isinstance(ok.actions[0], PlaceAction)
    market = r.resolve(
        intent(side=Side.SELL, order_type=OrderType.MARKET, quantity=D("1")),
        ctx_with(usdgo=D("0.9")),
    )
    assert market.rejected is not None and market.rejected.code == "insufficient_available_balance"


def test_cancel_uses_refs_and_rejects_missing():
    refs = {"grid_buy:1.0007": PLAN_REF}
    res = r.resolve(
        intent(kind=IntentKind.CANCEL_ORDER, target=Target(order_ref="grid_buy:1.0007")),
        ctx(refs=refs),
    )
    a = res.actions[0]
    assert isinstance(a, CancelAction)
    assert a.ref == PLAN_REF
    assert a.symbol == "USDGO/USDT" and a.intent_id == "intent-1"
    # target.intent_id resolves through refs too
    res = r.resolve(
        intent(kind=IntentKind.CANCEL_ORDER, target=Target(intent_id="intent-9")),
        ctx(refs={"intent-9": PLAN_REF}),
    )
    assert isinstance(res.actions[0], CancelAction)
    # order_ref miss falls back to intent_id
    res = r.resolve(
        intent(
            kind=IntentKind.CANCEL_ORDER,
            target=Target(order_ref="missing", intent_id="intent-9"),
        ),
        ctx(refs={"intent-9": PLAN_REF}),
    )
    assert isinstance(res.actions[0], CancelAction)
    res = r.resolve(
        intent(kind=IntentKind.CANCEL_ORDER, target=Target(order_ref="grid_buy:1.0007")),
        ctx(),
    )
    assert res.rejected is not None and res.rejected.code == "order_ref_not_found"
    res = r.resolve(intent(kind=IntentKind.CANCEL_ORDER), ctx())
    assert res.rejected is not None and res.rejected.code == "invalid_cancel"
    res = r.resolve(intent(kind=IntentKind.CANCEL_ORDER, target=Target()), ctx())
    assert res.rejected is not None and res.rejected.code == "invalid_cancel"


def test_cancel_plan_order_maps_action_and_requires_plan_capability():
    res = r.resolve(
        intent(kind=IntentKind.CANCEL_PLAN_ORDER, target=Target(order_ref="grid_buy:1.0007")),
        ctx(refs={"grid_buy:1.0007": PLAN_REF}),
    )
    a = res.actions[0]
    assert isinstance(a, CancelPlanAction)
    assert a.ref == PLAN_REF and a.symbol == "USDGO/USDT"
    res = r.resolve(
        intent(kind=IntentKind.CANCEL_PLAN_ORDER, target=Target(order_ref="grid_buy:1.0007")),
        ctx(capabilities=Capabilities(), refs={"grid_buy:1.0007": PLAN_REF}),
    )
    assert res.rejected is not None and res.rejected.code == "unsupported_capability"
    res = r.resolve(intent(kind=IntentKind.CANCEL_PLAN_ORDER), ctx())
    assert res.rejected is not None and res.rejected.code == "invalid_cancel"


def test_cancel_orders_maps_to_run_scope():
    res = r.resolve(
        intent(kind=IntentKind.CANCEL_ORDERS, strategy_run_id="run-other", purpose="guard"),
        ctx(),
    )
    a = res.actions[0]
    assert isinstance(a, CancelOrdersAction)
    assert a.run_id == "run-other"
    assert a.symbol == "USDGO/USDT"
    assert a.intent_id == "intent-1"
    # Cancel-orders needs no optional adapter capability.
    res = r.resolve(intent(kind=IntentKind.CANCEL_ORDERS), ctx(capabilities=Capabilities()))
    assert res.rejected is None and isinstance(res.actions[0], CancelOrdersAction)


def test_capability_check():
    trigger = Trigger(trigger_type="market_price", trigger_price=D("1.0005"))
    plan = intent(
        kind=IntentKind.PLACE_PLAN_ORDER,
        side=Side.BUY,
        order_type=OrderType.LIMIT,
        quote_amount=D("25"),
        price=D("1.0007"),
        trigger=trigger,
    )
    res = r.resolve(plan, ctx(capabilities=Capabilities(plan_orders=False)))
    assert res.rejected is not None and res.rejected.code == "unsupported_capability"
    no_plan = Capabilities(plan_orders=False, cancel_replace=True)
    refs = {"grid_buy:1.0007": PLAN_REF}
    res = r.resolve(
        intent(kind=IntentKind.CANCEL_PLAN_ORDER, target=Target(order_ref="grid_buy:1.0007")),
        ctx(capabilities=no_plan, refs=refs),
    )
    assert res.rejected is not None and res.rejected.code == "unsupported_capability"
    res = r.resolve(
        intent(
            kind=IntentKind.MODIFY_PLAN_ORDER,
            target=Target(order_ref="grid_buy:1.0007"),
            price=D("1.0006"),
        ),
        ctx(capabilities=no_plan, refs=refs),
    )
    assert res.rejected is not None and res.rejected.code == "unsupported_capability"
    replace = intent(
        kind=IntentKind.REPLACE_ORDER,
        target=Target(order_ref="grid_buy:1.0007"),
        price=D("1.0006"),
        quantity=D("10"),
    )
    res = r.resolve(
        replace,
        ctx(capabilities=Capabilities(plan_orders=True, cancel_replace=False), refs=refs),
    )
    assert res.rejected is not None and res.rejected.code == "unsupported_capability"
    # Plain place/cancel intents need no optional capability.
    ok = r.resolve(
        intent(side=Side.BUY, order_type=OrderType.LIMIT, quote_amount=D("25"), price=D("1.0007")),
        ctx(capabilities=Capabilities()),
    )
    assert ok.rejected is None and isinstance(ok.actions[0], PlaceAction)


def test_replace_and_modify_plan_validate_price_and_quantity():
    refs = {"grid_buy:1.0007": PLAN_REF}
    replace = intent(
        kind=IntentKind.REPLACE_ORDER,
        target=Target(order_ref="grid_buy:1.0007"),
        price=D("1.0006"),
        quantity=D("10.00019"),
    )
    res = r.resolve(replace, ctx(refs=refs))
    a = res.actions[0]
    assert isinstance(a, ReplaceAction)
    assert a.ref == PLAN_REF and a.price == D("1.0006") and a.quantity == D("10.0001")
    bad_price = intent(
        kind=IntentKind.REPLACE_ORDER,
        target=Target(order_ref="grid_buy:1.0007"),
        price=D("1.00065"),
        quantity=D("10"),
    )
    res = r.resolve(bad_price, ctx(refs=refs))
    assert res.rejected is not None and res.rejected.code == "price_not_on_tick"
    bad_qty = intent(
        kind=IntentKind.REPLACE_ORDER,
        target=Target(order_ref="grid_buy:1.0007"),
        price=D("1.0006"),
        quantity=D("0.00001"),
    )
    res = r.resolve(bad_qty, ctx(refs=refs))
    assert res.rejected is not None and res.rejected.code == "invalid_quantity"
    no_target = intent(kind=IntentKind.REPLACE_ORDER, price=D("1.0006"), quantity=D("10"))
    res = r.resolve(no_target, ctx(refs=refs))
    assert res.rejected is not None and res.rejected.code == "invalid_replace"
    missing_ref = intent(
        kind=IntentKind.REPLACE_ORDER,
        target=Target(order_ref="nope"),
        price=D("1.0006"),
        quantity=D("10"),
    )
    res = r.resolve(missing_ref, ctx(refs=refs))
    assert res.rejected is not None and res.rejected.code == "order_ref_not_found"
    missing_price = intent(
        kind=IntentKind.REPLACE_ORDER,
        target=Target(order_ref="grid_buy:1.0007"),
        quantity=D("10"),
    )
    res = r.resolve(missing_price, ctx(refs=refs))
    assert res.rejected is not None and res.rejected.code == "missing_price"
    missing_qty = intent(
        kind=IntentKind.REPLACE_ORDER,
        target=Target(order_ref="grid_buy:1.0007"),
        price=D("1.0006"),
    )
    res = r.resolve(missing_qty, ctx(refs=refs))
    assert res.rejected is not None and res.rejected.code == "invalid_quantity"

    # modify_plan_order needs at least one new value
    no_values = intent(
        kind=IntentKind.MODIFY_PLAN_ORDER, target=Target(order_ref="grid_buy:1.0007")
    )
    res = r.resolve(no_values, ctx(refs=refs))
    assert res.rejected is not None and res.rejected.code == "invalid_intent"
    modify = intent(
        kind=IntentKind.MODIFY_PLAN_ORDER,
        target=Target(order_ref="grid_buy:1.0007"),
        price=D("1.0008"),
        quantity=D("12.34567"),
        trigger=Trigger(trigger_type="market_price", trigger_price=D("1.0009")),
    )
    res = r.resolve(modify, ctx(refs=refs))
    m = res.actions[0]
    assert isinstance(m, ModifyPlanAction)
    assert m.ref == PLAN_REF
    assert m.price == D("1.0008")
    assert m.quantity == D("12.3456")
    assert m.trigger == Trigger(trigger_type="market_price", trigger_price=D("1.0009"))
    only_trigger = intent(
        kind=IntentKind.MODIFY_PLAN_ORDER,
        target=Target(intent_id="intent-9"),
        trigger=Trigger(trigger_type="market_price", trigger_price=D("1.0009")),
    )
    res = r.resolve(only_trigger, ctx(refs={"intent-9": PLAN_REF}))
    m = res.actions[0]
    assert isinstance(m, ModifyPlanAction)
    assert m.price is None and m.quantity is None and m.trigger is not None
    bad_mod_price = intent(
        kind=IntentKind.MODIFY_PLAN_ORDER,
        target=Target(order_ref="grid_buy:1.0007"),
        price=D("1.00065"),
    )
    res = r.resolve(bad_mod_price, ctx(refs=refs))
    assert res.rejected is not None and res.rejected.code == "price_not_on_tick"
    bad_mod_qty = intent(
        kind=IntentKind.MODIFY_PLAN_ORDER,
        target=Target(order_ref="grid_buy:1.0007"),
        quantity=D("0.00001"),
    )
    res = r.resolve(bad_mod_qty, ctx(refs=refs))
    assert res.rejected is not None and res.rejected.code == "invalid_quantity"
    bad_mod_trigger = intent(
        kind=IntentKind.MODIFY_PLAN_ORDER,
        target=Target(order_ref="grid_buy:1.0007"),
        trigger=Trigger(trigger_type="market_price", trigger_price=D("1.00065")),
    )
    res = r.resolve(bad_mod_trigger, ctx(refs=refs))
    assert res.rejected is not None and res.rejected.code == "price_not_on_tick"
    no_mod_target = intent(kind=IntentKind.MODIFY_PLAN_ORDER, price=D("1.0008"))
    res = r.resolve(no_mod_target, ctx(refs=refs))
    assert res.rejected is not None and res.rejected.code == "invalid_intent"
    missing_mod_ref = intent(
        kind=IntentKind.MODIFY_PLAN_ORDER,
        target=Target(order_ref="nope"),
        price=D("1.0008"),
    )
    res = r.resolve(missing_mod_ref, ctx(refs=refs))
    assert res.rejected is not None and res.rejected.code == "order_ref_not_found"


def test_symbol_mismatch():
    res = r.resolve(
        intent(
            symbol="BTC/USDT",
            side=Side.BUY,
            order_type=OrderType.LIMIT,
            quote_amount=D("25"),
            price=D("1.0007"),
        ),
        ctx(),
    )
    assert res.rejected is not None and res.rejected.code == "symbol_mismatch"
    assert res.actions == ()
    res = r.resolve(intent(kind=IntentKind.CANCEL_ORDERS, symbol="BTC/USDT"), ctx())
    assert res.rejected is not None and res.rejected.code == "symbol_mismatch"


def test_missing_side_and_order_type():
    res = r.resolve(
        intent(order_type=OrderType.LIMIT, quote_amount=D("25"), price=D("1.0007")),
        ctx(),
    )
    assert res.rejected is not None and res.rejected.code == "missing_side"
    res = r.resolve(
        intent(side=Side.BUY, quote_amount=D("25"), price=D("1.0007")),
        ctx(),
    )
    assert res.rejected is not None and res.rejected.code == "missing_order_type"


def test_missing_quantity_and_non_positive_quote_amount():
    res = r.resolve(intent(side=Side.BUY, order_type=OrderType.LIMIT, price=D("1.0007")), ctx())
    assert res.rejected is not None and res.rejected.code == "invalid_quantity"
    res = r.resolve(
        intent(
            side=Side.BUY,
            order_type=OrderType.LIMIT,
            quote_amount=D("0"),
            price=D("1.0007"),
        ),
        ctx(),
    )
    assert res.rejected is not None and res.rejected.code == "invalid_quantity"


def test_rejection_shape_and_chinese_detail():
    res = r.resolve(
        intent(side=Side.BUY, order_type=OrderType.LIMIT, quantity=D("0.00001"), price=D("1.0007")),
        ctx(),
    )
    assert res.intent_id == "intent-1"
    assert res.actions == ()
    assert res.rejected is not None and res.rejected.code == "invalid_quantity"
    assert any("\u4e00" <= ch <= "\u9fff" for ch in res.rejected.detail)


def test_unknown_kind_is_invalid_intent():
    res = r.resolve(intent(kind="bogus"), ctx())
    assert res.rejected is not None and res.rejected.code == "invalid_intent"


def test_grid_level_price_parsing():
    guard = r.resolve(
        intent(
            side=Side.BUY,
            order_type=OrderType.LIMIT,
            quote_amount=D("25"),
            price=D("1.0007"),
            purpose="guard",
        ),
        ctx(),
    )
    assert guard.actions[0].order.grid_level_price is None
    bad = r.resolve(
        intent(
            side=Side.BUY,
            order_type=OrderType.LIMIT,
            quote_amount=D("25"),
            price=D("1.0007"),
            purpose="grid_buy:not-a-number",
        ),
        ctx(),
    )
    assert bad.actions[0].order.grid_level_price is None
    empty = r.resolve(
        intent(
            side=Side.BUY,
            order_type=OrderType.LIMIT,
            quote_amount=D("25"),
            price=D("1.0007"),
            purpose="grid_buy:",
        ),
        ctx(),
    )
    assert empty.actions[0].order.grid_level_price is None
    sell = r.resolve(
        intent(
            side=Side.SELL,
            order_type=OrderType.LIMIT,
            quantity=D("10"),
            price=D("1.0009"),
            purpose="grid_sell:1.0007",
        ),
        ctx(usdgo=D("10")),
    )
    assert sell.actions[0].order.grid_level_price == D("1.0007")
