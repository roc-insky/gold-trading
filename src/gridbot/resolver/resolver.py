"""Pure intent resolution: validation, conversion, references and policy.

The resolver only depends on the domain model. It never touches the database,
the network or a concrete exchange adapter; each call maps one structured
``Intent`` plus a ``ResolveContext`` into either resolved actions or a
``Rejected`` result.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation

from gridbot.domain.money import floor_to_precision, notional, quote_to_quantity
from gridbot.domain.types import (
    AccountSnapshot,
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
    Rejected,
    ReplaceAction,
    Resolution,
    ResolvedAction,
    ResolvedOrder,
    Side,
    SymbolRules,
    TimeInForce,
)


def utcnow() -> datetime:
    """Return the current UTC time (injectable for tests)."""
    return datetime.now(UTC)


@dataclass(frozen=True)
class ResolveContext:
    """Pure inputs available while resolving an intent for one strategy run."""

    run_id: str
    mode: Mode
    rules: SymbolRules
    capabilities: Capabilities
    balances: AccountSnapshot
    refs: Mapping[str, OrderRef] = field(default_factory=dict)
    last_price: Decimal | None = None
    # USDT value of one quote-currency unit, used to compare against
    # ``SymbolRules.min_trade_usdt`` (quoted in USDT, not in the pair's quote
    # currency). ``None`` means the rate is unknown: buys are rejected so the
    # local minimum is never silently skipped, while sells fall back to the
    # exchange's own minimum.
    quote_usdt_rate: Decimal | None = None


_PLACE_KINDS = (IntentKind.PLACE_ORDER, IntentKind.PLACE_PLAN_ORDER)
_PLAN_KINDS = (
    IntentKind.PLACE_PLAN_ORDER,
    IntentKind.CANCEL_PLAN_ORDER,
    IntentKind.MODIFY_PLAN_ORDER,
)
_GRID_PURPOSE_PREFIXES = ("grid_buy:", "grid_sell:")


def _reject(intent: Intent, code: str, detail: str) -> Resolution:
    return Resolution(intent_id=intent.id, rejected=Rejected(code=code, detail=detail))


def _grid_level_price(purpose: str) -> Decimal | None:
    """Parse ``grid_buy:<price>`` / ``grid_sell:<price>`` into a level price."""
    for prefix in _GRID_PURPOSE_PREFIXES:
        if not purpose.startswith(prefix):
            continue
        raw = purpose[len(prefix) :]
        if not raw:
            return None
        try:
            value = Decimal(raw)
        except InvalidOperation:
            return None
        return value if value.is_finite() else None
    return None


def _price_problem(price: Decimal, tick: Decimal) -> str | None:
    if not price.is_finite() or price <= 0:
        return "价格必须大于 0"
    if price % tick != 0:
        return f"价格 {price} 未对齐最小变动价位 {tick}"
    return None


def _quote_to_usdt(
    quote_amount: Decimal, quote_asset: str, quote_usdt_rate: Decimal | None
) -> Decimal | None:
    """Convert an order notional into USDT for the minimum-notional check."""
    if quote_asset.upper() == "USDT":
        return quote_amount
    if quote_usdt_rate is None or not quote_usdt_rate.is_finite() or quote_usdt_rate <= 0:
        return None
    return quote_amount * quote_usdt_rate


def _target_keys(intent: Intent) -> list[str]:
    target = intent.target
    if target is None:
        return []
    return [key for key in (target.order_ref, target.intent_id) if key]


def _lookup_target(intent: Intent, ctx: ResolveContext) -> tuple[OrderRef | None, list[str]]:
    keys = _target_keys(intent)
    for key in keys:
        ref = ctx.refs.get(key)
        if ref is not None:
            return ref, keys
    return None, keys


def _missing_target_detail(keys: list[str]) -> str:
    return f"未找到目标订单引用：{'、'.join(keys)}"


class IntentResolver:
    """Validate, convert and map intents to execution actions (pure)."""

    def __init__(self, *, clock: Callable[[], datetime] = utcnow) -> None:
        self._clock = clock

    def resolve(self, intent: Intent, ctx: ResolveContext) -> Resolution:
        rules = ctx.rules
        if intent.symbol != rules.symbol:
            return _reject(
                intent,
                "symbol_mismatch",
                f"交易对不匹配：意图为 {intent.symbol}，当前为 {rules.symbol}",
            )

        kind = intent.kind
        if not isinstance(kind, IntentKind):
            return _reject(intent, "invalid_intent", f"未知的意图类型：{kind}")
        if kind in _PLAN_KINDS and not ctx.capabilities.plan_orders:
            return _reject(intent, "unsupported_capability", "当前适配器不支持计划委托")
        if kind is IntentKind.REPLACE_ORDER and not ctx.capabilities.cancel_replace:
            return _reject(intent, "unsupported_capability", "当前适配器不支持撤单改单")

        if kind in _PLACE_KINDS:
            return self._resolve_place(intent, ctx)
        if kind is IntentKind.CANCEL_ORDER:
            return self._resolve_cancel(intent, ctx, plan=False)
        if kind is IntentKind.CANCEL_PLAN_ORDER:
            return self._resolve_cancel(intent, ctx, plan=True)
        if kind is IntentKind.REPLACE_ORDER:
            return self._resolve_replace(intent, ctx)
        if kind is IntentKind.MODIFY_PLAN_ORDER:
            return self._resolve_modify_plan(intent, ctx)
        if kind is IntentKind.CANCEL_ORDERS:
            return Resolution(
                intent_id=intent.id,
                actions=(
                    CancelOrdersAction(
                        intent_id=intent.id,
                        run_id=intent.strategy_run_id,
                        symbol=intent.symbol,
                    ),
                ),
            )
        return _reject(intent, "invalid_intent", f"未知的意图类型：{kind}")

    # ---- placing new orders ------------------------------------------------
    def _resolve_place(self, intent: Intent, ctx: ResolveContext) -> Resolution:
        rules = ctx.rules
        is_plan = intent.kind is IntentKind.PLACE_PLAN_ORDER

        side = intent.side
        if side is None:
            return _reject(intent, "missing_side", "缺少买卖方向")
        if not isinstance(side, Side):
            return _reject(intent, "invalid_intent", f"无效的买卖方向：{side}")
        order_type = intent.order_type
        if order_type is None:
            return _reject(intent, "missing_order_type", "缺少订单类型")
        if not isinstance(order_type, OrderType):
            return _reject(intent, "invalid_intent", f"无效的订单类型：{order_type}")
        if intent.time_in_force is not None and not isinstance(intent.time_in_force, TimeInForce):
            return _reject(
                intent, "invalid_intent", f"无效的订单有效期类型：{intent.time_in_force}"
            )

        # Policy: market buys and market plan buys are never allowed.
        if is_plan:
            if side is Side.BUY and order_type is not OrderType.LIMIT:
                return _reject(
                    intent,
                    "plan_buy_must_be_limit",
                    "市价计划买单不允许，计划买单必须使用限价单",
                )
            if intent.trigger is None:
                return _reject(intent, "missing_trigger", "计划委托缺少触发条件")
            if not intent.trigger.trigger_type:
                return _reject(intent, "missing_trigger", "计划委托缺少触发类型")
            problem = _price_problem(intent.trigger.trigger_price, rules.price_tick)
            if problem is not None:
                return _reject(intent, "price_not_on_tick", f"触发价无效：{problem}")
        elif side is Side.BUY and order_type is OrderType.MARKET:
            return _reject(intent, "market_buy_not_allowed", "市价买单不允许")

        price: Decimal | None
        reference_price: Decimal | None
        if order_type is OrderType.LIMIT:
            if intent.price is None:
                return _reject(intent, "missing_price", "限价单缺少价格")
            problem = _price_problem(intent.price, rules.price_tick)
            if problem is not None:
                return _reject(intent, "price_not_on_tick", problem)
            price = intent.price
            reference_price = price
        else:
            price = None
            reference_price = ctx.last_price if ctx.last_price is not None else intent.price
            if reference_price is not None and (
                not reference_price.is_finite() or reference_price <= 0
            ):
                return _reject(intent, "price_not_on_tick", "市价参考价无效")

        if intent.quantity is not None:
            if not intent.quantity.is_finite():
                return _reject(intent, "invalid_quantity", "下单数量无效")
            quantity = floor_to_precision(intent.quantity, rules.quantity_precision)
        elif intent.quote_amount is not None:
            if not intent.quote_amount.is_finite() or intent.quote_amount <= 0:
                return _reject(intent, "invalid_quantity", "下单金额必须大于 0")
            if reference_price is None:
                return _reject(intent, "missing_price", "按金额下单缺少参考价格")
            quantity = quote_to_quantity(
                intent.quote_amount, reference_price, rules.quantity_precision
            )
        else:
            return _reject(intent, "invalid_quantity", "缺少下单数量或金额")
        if quantity <= 0:
            return _reject(
                intent,
                "invalid_quantity",
                f"数量按精度 {rules.quantity_precision} 向下取整后必须大于 0",
            )

        quote_amount = notional(reference_price, quantity) if reference_price is not None else None
        if quote_amount is not None and rules.min_trade_usdt > 0:
            usdt_value = _quote_to_usdt(quote_amount, rules.quote_asset, ctx.quote_usdt_rate)
            if usdt_value is None:
                # Without a USDT rate the local minimum-notional check cannot
                # run.  A buy must not silently bypass it; a sell is a
                # risk-reducing exit and still falls to the exchange minimum.
                if side is Side.BUY:
                    return _reject(
                        intent,
                        "price_unavailable",
                        f"无法取得 {rules.quote_asset}/USDT 汇率，无法校验最小下单金额",
                    )
            elif usdt_value < rules.min_trade_usdt:
                return _reject(
                    intent,
                    "below_min_trade_usdt",
                    f"订单金额约 {usdt_value} USDT（{quote_amount} {rules.quote_asset}）"
                    f"低于最小下单金额 {rules.min_trade_usdt} USDT",
                )
        if rules.min_trade_amount > 0 and quantity < rules.min_trade_amount:
            return _reject(
                intent,
                "below_min_trade_amount",
                f"下单数量 {quantity} {rules.base_asset} 低于最小下单数量 "
                f"{rules.min_trade_amount} {rules.base_asset}",
            )
        max_amount = (
            rules.max_market_amount if order_type is OrderType.MARKET else rules.max_limit_amount
        )
        if quote_amount is not None and max_amount > 0 and quote_amount > max_amount:
            return _reject(
                intent,
                "above_max_order_amount",
                f"订单金额 {quote_amount} {rules.quote_asset} 超过单笔最大金额 "
                f"{max_amount} {rules.quote_asset}",
            )

        if side is Side.SELL:
            available = ctx.balances.balance(rules.base_asset).available
            if available < quantity:
                return _reject(
                    intent,
                    "insufficient_available_balance",
                    f"可用 {rules.base_asset} 持仓不足：需要 {quantity}，可用 {available}",
                )

        order = ResolvedOrder(
            intent_id=intent.id,
            symbol=intent.symbol,
            side=side,
            order_type=order_type,
            price=price,
            quantity=quantity,
            quote_amount=quote_amount,
            time_in_force=intent.time_in_force or TimeInForce.GTC,
            purpose=intent.purpose,
            is_plan=is_plan,
            trigger=intent.trigger if is_plan else None,
            grid_level_price=_grid_level_price(intent.purpose),
        )
        action: ResolvedAction
        if is_plan:
            action = PlacePlanAction(intent_id=intent.id, order=order)
        else:
            action = PlaceAction(intent_id=intent.id, order=order)
        return Resolution(intent_id=intent.id, actions=(action,))

    # ---- cancelling and replacing existing orders --------------------------
    def _resolve_cancel(self, intent: Intent, ctx: ResolveContext, *, plan: bool) -> Resolution:
        ref, keys = _lookup_target(intent, ctx)
        if ref is None:
            if not keys:
                return _reject(intent, "invalid_cancel", "撤单缺少目标订单")
            return _reject(intent, "order_ref_not_found", _missing_target_detail(keys))
        action: ResolvedAction
        if plan:
            action = CancelPlanAction(intent_id=intent.id, symbol=intent.symbol, ref=ref)
        else:
            action = CancelAction(intent_id=intent.id, symbol=intent.symbol, ref=ref)
        return Resolution(intent_id=intent.id, actions=(action,))

    def _resolve_replace(self, intent: Intent, ctx: ResolveContext) -> Resolution:
        rules = ctx.rules
        if intent.price is None:
            return _reject(intent, "missing_price", "改单缺少新价格")
        problem = _price_problem(intent.price, rules.price_tick)
        if problem is not None:
            return _reject(intent, "price_not_on_tick", problem)
        if intent.quantity is None or not intent.quantity.is_finite():
            return _reject(intent, "invalid_quantity", "改单缺少有效的新数量")
        quantity = floor_to_precision(intent.quantity, rules.quantity_precision)
        if quantity <= 0:
            return _reject(
                intent,
                "invalid_quantity",
                f"改单数量按精度 {rules.quantity_precision} 向下取整后必须大于 0",
            )
        ref, keys = _lookup_target(intent, ctx)
        if ref is None:
            if not keys:
                return _reject(intent, "invalid_replace", "改单缺少目标订单")
            return _reject(intent, "order_ref_not_found", _missing_target_detail(keys))
        action = ReplaceAction(
            intent_id=intent.id,
            symbol=intent.symbol,
            ref=ref,
            price=intent.price,
            quantity=quantity,
        )
        return Resolution(intent_id=intent.id, actions=(action,))

    def _resolve_modify_plan(self, intent: Intent, ctx: ResolveContext) -> Resolution:
        rules = ctx.rules
        if intent.price is None and intent.quantity is None and intent.trigger is None:
            return _reject(
                intent,
                "invalid_intent",
                "修改计划单至少需要提供新价格、新数量或新触发条件",
            )
        ref, keys = _lookup_target(intent, ctx)
        if ref is None:
            if not keys:
                return _reject(intent, "invalid_intent", "修改计划单缺少目标订单")
            return _reject(intent, "order_ref_not_found", _missing_target_detail(keys))

        new_price: Decimal | None = None
        if intent.price is not None:
            problem = _price_problem(intent.price, rules.price_tick)
            if problem is not None:
                return _reject(intent, "price_not_on_tick", problem)
            new_price = intent.price
        new_quantity: Decimal | None = None
        if intent.quantity is not None:
            if not intent.quantity.is_finite():
                return _reject(intent, "invalid_quantity", "改单数量无效")
            new_quantity = floor_to_precision(intent.quantity, rules.quantity_precision)
            if new_quantity <= 0:
                return _reject(
                    intent,
                    "invalid_quantity",
                    f"改单数量按精度 {rules.quantity_precision} 向下取整后必须大于 0",
                )
        new_trigger = None
        if intent.trigger is not None:
            if not intent.trigger.trigger_type:
                return _reject(intent, "missing_trigger", "计划委托缺少触发类型")
            problem = _price_problem(intent.trigger.trigger_price, rules.price_tick)
            if problem is not None:
                return _reject(intent, "price_not_on_tick", f"触发价无效：{problem}")
            new_trigger = intent.trigger
        action = ModifyPlanAction(
            intent_id=intent.id,
            symbol=intent.symbol,
            ref=ref,
            price=new_price,
            quantity=new_quantity,
            trigger=new_trigger,
        )
        return Resolution(intent_id=intent.id, actions=(action,))
