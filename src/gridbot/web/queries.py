"""Read-only queries that feed the web UI.

The web process never writes here.  Risk usage is recomputed through the same
helper the risk manager uses so the numbers on the pages always match the
numbers actually enforced when an order is placed.
"""

from __future__ import annotations

import copy
import json
from datetime import UTC, datetime
from decimal import ROUND_HALF_UP, Decimal
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from gridbot.db.defaults import DEFAULT_GRID_PARAMS, DEFAULT_SYMBOL
from gridbot.db.models import (
    Balance,
    EngineStatus,
    ExchangeCredential,
    FeeSnapshot,
    Fill,
    IntentRow,
    Order,
    PairStatus,
    RiskLimitsRow,
    StrategyConfig,
    StrategyRun,
    SystemLog,
)
from gridbot.db.models import PositionState as PositionStateRow
from gridbot.domain.money import to_decimal
from gridbot.domain.symbols import symbol_to_token
from gridbot.risk.usage import compute_usage

ACTIVE_ORDER_STATUSES = ("submitting", "open", "partially_filled", "unknown")
ACTIVE_RUN_STATUSES = ("running", "paused")
NON_STOPPED_RUN_STATUSES = ("running", "paused", "guard_triggered", "needs_attention")
WORKING_RUN_STATUSES = ("running", "paused", "guard_triggered")

STATUS_LABELS = {
    "received": "已接收",
    "submitted": "已提交",
    "executed": "已执行",
    "running": "运行中",
    "paused": "已暂停",
    "stopped": "已停止",
    "guard_triggered": "保护触发",
    "needs_attention": "需要处理",
    "pending": "待执行",
    "processing": "执行中",
    "done": "已执行",
    "failed": "失败",
    "submitting": "提交中",
    "open": "挂单中",
    "partially_filled": "部分成交",
    "filled": "已成交",
    "canceled": "已撤单",
    "rejected": "已拒绝",
    "expired": "已过期",
    "unknown": "未知",
}

SIDE_LABELS = {"buy": "买入", "sell": "卖出"}

INTENT_KIND_LABELS = {
    "place_order": "下单",
    "cancel_order": "撤单",
    "replace_order": "改单",
    "place_plan_order": "计划委托",
    "cancel_plan_order": "撤销计划单",
    "modify_plan_order": "修改计划单",
    "cancel_orders": "批量撤单",
}

INTENTS_LIMIT = 200
INTENTS_PAGE_SIZE = 50
LOGS_LIMIT = 200

_ZERO = Decimal("0")
_MONEY_QUANTUM = Decimal("0.0000000001")
_DEFAULT_LIMITS = {
    "per_order_cap": Decimal("30"),
    "exposure_cap": Decimal("100"),
    "buy_cumulative_cap": Decimal("300"),
    "window_hours": 24,
}


def status_label(status: str | None) -> str:
    """Return the Chinese label for a status value."""
    if not status:
        return "—"
    return STATUS_LABELS.get(status, status)


def format_decimal(value: Any) -> str:
    """Format a Decimal without database trailing zeros."""
    if value is None:
        return "—"
    try:
        return format(to_decimal(value).normalize(), "f")
    except (TypeError, ValueError, ArithmeticError):
        return str(value)


def _pct(used: Decimal, cap: Decimal) -> str:
    if cap <= _ZERO:
        return "0.00"
    ratio = (used / cap) * Decimal("100")
    ratio = max(_ZERO, min(ratio, Decimal("100")))
    return format(ratio.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP), "f")


async def get_strategy_config(session: AsyncSession, symbol: str) -> StrategyConfig | None:
    return await session.get(StrategyConfig, symbol)


async def _default_symbol(session: AsyncSession) -> str | None:
    if await session.get(StrategyConfig, DEFAULT_SYMBOL) is not None:
        return DEFAULT_SYMBOL
    row = (
        await session.execute(
            select(StrategyConfig.symbol)
            .order_by(StrategyConfig.created_at.asc(), StrategyConfig.symbol.asc())
            .limit(1)
        )
    ).scalar_one_or_none()
    return row


async def _context(
    session: AsyncSession,
    symbol: str | None = None,
) -> tuple[EngineStatus | None, str, str, str, str, StrategyConfig | None, dict[str, Any]]:
    engine = await session.get(EngineStatus, 1)
    mode = engine.mode if engine is not None and engine.mode else "paper"
    resolved = symbol if symbol is not None else await _default_symbol(session)
    config = await session.get(StrategyConfig, resolved) if resolved else None
    if config is not None:
        canonical = config.symbol
        base, quote = canonical.split("/", 1)
        if isinstance(config.params_json, dict):
            params = copy.deepcopy(config.params_json)
        else:
            params = _default_params_for(config.strategy_type)
        if config.strategy_type == "trend_following" and isinstance(params.get("granularity"), str):
            from gridbot.domain.candles import normalize_granularity

            params["granularity"] = normalize_granularity(params["granularity"])
    else:
        canonical = ""
        base, quote = "", ""
        params = copy.deepcopy(DEFAULT_GRID_PARAMS)
    return engine, mode, canonical, base, quote, config, params


def _default_params_for(strategy_type: str) -> dict[str, Any]:
    """Return the editable default parameters for a strategy type."""
    from gridbot.strategy.registry import StrategyTypeUnavailableError, get_spec

    try:
        spec = get_spec(strategy_type)
    except StrategyTypeUnavailableError:
        return copy.deepcopy(DEFAULT_GRID_PARAMS)
    if spec.default_params is None:
        return copy.deepcopy(DEFAULT_GRID_PARAMS)
    params = spec.default_params()
    serializer = spec.params_to_dict
    return serializer(params) if serializer is not None else copy.deepcopy(DEFAULT_GRID_PARAMS)


async def get_limits(session: AsyncSession, symbol: str) -> dict[str, Any]:
    row = await session.get(RiskLimitsRow, symbol)
    if row is None:
        return dict(_DEFAULT_LIMITS)
    return {
        "per_order_cap": to_decimal(row.per_order_cap),
        "exposure_cap": to_decimal(row.exposure_cap),
        "buy_cumulative_cap": to_decimal(row.buy_cumulative_cap),
        "window_hours": int(row.window_hours),
    }


async def _usage(
    session: AsyncSession,
    *,
    mode: str,
    symbol: str,
    base: str,
    quote: str,
    limits: dict[str, Any],
    last_price: Decimal | None,
    now: datetime,
) -> dict[str, Decimal]:
    computed = await compute_usage(
        session,
        mode=mode,
        symbol=symbol,
        reference_price=last_price,
        now=now,
        window_hours=int(limits["window_hours"]),
    )
    position = await session.get(PositionStateRow, (mode, symbol))
    robot_qty = to_decimal(position.robot_qty) if position is not None else _ZERO
    balance = await session.get(Balance, (mode, base))
    balance_total = (
        to_decimal(balance.available) + to_decimal(balance.frozen) if balance is not None else _ZERO
    )
    robot_total_stmt = select(func.coalesce(func.sum(PositionStateRow.robot_qty), 0)).where(
        PositionStateRow.mode == mode,
        func.split_part(PositionStateRow.symbol, "/", 1) == base,
    )
    robot_total = to_decimal((await session.execute(robot_total_stmt)).scalar_one() or 0)
    external_qty = max(balance_total - robot_total, _ZERO)
    return {
        "robot_qty": robot_qty,
        "robot_cost": computed.robot_cost,
        "external_qty": external_qty,
        "external_value": computed.external_value,
        "active_buy_reserved": computed.active_buy_reserved,
        "window_filled": computed.window_filled,
        "window_reserved": computed.window_reserved,
        "window_used": computed.window_used,
        "exposure_used": computed.exposure_used,
    }


def _percentages(usage: dict[str, Decimal], limits: dict[str, Any]) -> dict[str, str]:
    return {
        "exposure": _pct(usage["exposure_used"], to_decimal(limits["exposure_cap"])),
        "window": _pct(usage["window_used"], to_decimal(limits["buy_cumulative_cap"])),
    }


async def _balances(session: AsyncSession, mode: str) -> list[dict[str, Any]]:
    rows = (
        (await session.execute(select(Balance).where(Balance.mode == mode).order_by(Balance.asset)))
        .scalars()
        .all()
    )
    return [
        {
            "asset": row.asset,
            "available": to_decimal(row.available),
            "frozen": to_decimal(row.frozen),
            "total": to_decimal(row.available) + to_decimal(row.frozen),
        }
        for row in rows
    ]


async def _latest_fee(session: AsyncSession, *, mode: str, symbol: str) -> dict[str, Any] | None:
    row = (
        (
            await session.execute(
                select(FeeSnapshot)
                .where(FeeSnapshot.mode == mode, FeeSnapshot.symbol == symbol)
                .order_by(FeeSnapshot.fetched_at.desc(), FeeSnapshot.id.desc())
                .limit(1)
            )
        )
        .scalars()
        .first()
    )
    if row is None:
        return None
    return {
        "maker": to_decimal(row.maker),
        "taker": to_decimal(row.taker),
        "source": row.source,
        "fetched_at": row.fetched_at,
    }


def _engine_view(engine: EngineStatus | None, now: datetime) -> dict[str, Any]:
    if engine is None:
        return {
            "heartbeat_at": None,
            "heartbeat_age_s": None,
            "heartbeat_stale": True,
            "mode": "paper",
            "ws_public_state": "",
            "ws_private_state": "",
            "reconcile_state": "",
            "reconcile_detail": "",
            "active_run_id": "",
            "version": "",
            "last_price": None,
            "last_bid": None,
            "last_ask": None,
            "last_price_at": None,
            "rate_limit_json": None,
        }
    heartbeat_age = None
    if engine.heartbeat_at is not None:
        heartbeat_age = max(0, int((now - engine.heartbeat_at).total_seconds()))
    return {
        "heartbeat_at": engine.heartbeat_at,
        "heartbeat_age_s": heartbeat_age,
        "heartbeat_stale": heartbeat_age is None or heartbeat_age > 15,
        "mode": engine.mode,
        "ws_public_state": engine.ws_public_state or "",
        "ws_private_state": engine.ws_private_state or "",
        "reconcile_state": engine.reconcile_state or "",
        "reconcile_detail": engine.reconcile_detail or "",
        "active_run_id": engine.active_run_id or "",
        "version": engine.version or "",
        "last_price": to_decimal(engine.last_price) if engine.last_price is not None else None,
        "last_bid": to_decimal(engine.last_bid) if engine.last_bid is not None else None,
        "last_ask": to_decimal(engine.last_ask) if engine.last_ask is not None else None,
        "last_price_at": engine.last_price_at,
        "rate_limit_json": engine.rate_limit_json,
    }


def _pair_quote(
    pair: PairStatus | None,
    engine: EngineStatus | None,
    symbol: str,
) -> dict[str, Any]:
    """Return ticker + connection fields for one pair.

    ``pair_status`` is authoritative.  For the default pair a missing row (or a
    row without a price yet) falls back to the legacy EngineStatus columns so
    upgrades render immediately after the first heartbeat.
    """
    fallback = engine is not None and symbol == DEFAULT_SYMBOL
    ws_public = pair.ws_public_state if pair is not None else None
    if not ws_public or (ws_public == "disconnected" and fallback and engine is not None):
        ws_public = engine.ws_public_state if fallback and engine is not None else ws_public
    reconcile = pair.reconcile_state if pair is not None else None
    if (not reconcile or reconcile == "unknown") and fallback and engine is not None:
        reconcile = engine.reconcile_state
    reconcile_detail = pair.reconcile_detail if pair is not None else ""
    if not reconcile_detail and fallback and engine is not None:
        reconcile_detail = engine.reconcile_detail or ""
    active_run_id = pair.active_run_id if pair is not None else ""
    if not active_run_id and fallback and engine is not None:
        active_run_id = engine.active_run_id or ""
    last_price = (
        to_decimal(pair.last_price) if pair is not None and pair.last_price is not None else None
    )
    last_bid = to_decimal(pair.last_bid) if pair is not None and pair.last_bid is not None else None
    last_ask = to_decimal(pair.last_ask) if pair is not None and pair.last_ask is not None else None
    at = pair.last_price_at if pair is not None else None
    if last_price is None and fallback and engine is not None:
        last_price = to_decimal(engine.last_price) if engine.last_price is not None else None
        last_bid = to_decimal(engine.last_bid) if engine.last_bid is not None else None
        last_ask = to_decimal(engine.last_ask) if engine.last_ask is not None else None
        at = engine.last_price_at
    return {
        "ws_public_state": ws_public or "",
        "reconcile_state": reconcile or "",
        "reconcile_detail": reconcile_detail or "",
        "active_run_id": active_run_id or "",
        "last_price": last_price,
        "last_bid": last_bid,
        "last_ask": last_ask,
        "last_price_at": at,
    }


def _parse_levels(params: dict[str, Any]) -> list[dict[str, Any]]:
    raw = params.get("buy_levels") if isinstance(params, dict) else None
    parsed: list[dict[str, Any]] = []
    if not isinstance(raw, list):
        return parsed
    for item in raw:
        if not isinstance(item, dict):
            continue
        try:
            price = to_decimal(item.get("price"))
            quote_amount = to_decimal(item.get("quote_amount"))
        except (TypeError, ValueError, ArithmeticError):
            continue
        parsed.append({"price": price, "quote_amount": quote_amount})
    parsed.sort(key=lambda level: level["price"], reverse=True)
    return parsed


def _order_level_price(order: Order) -> Decimal | None:
    if order.grid_level_price is not None:
        return to_decimal(order.grid_level_price)
    purpose = order.purpose or ""
    prefix, _, rest = purpose.partition(":")
    if prefix in ("grid_buy", "grid_sell") and rest:
        try:
            return to_decimal(rest)
        except (TypeError, ValueError, ArithmeticError):
            return None
    return None


async def _runs(
    session: AsyncSession, *, mode: str, symbol: str
) -> tuple[StrategyRun | None, StrategyRun | None]:
    rows = (
        (
            await session.execute(
                select(StrategyRun)
                .where(StrategyRun.mode == mode, StrategyRun.symbol == symbol)
                .order_by(StrategyRun.created_at.desc(), StrategyRun.id.desc())
                .limit(50)
            )
        )
        .scalars()
        .all()
    )
    active = next((row for row in rows if row.status != "stopped"), None)
    return active, (rows[0] if rows else None)


async def _open_orders(session: AsyncSession, *, mode: str, symbol: str) -> list[Order]:
    return list(
        (
            await session.execute(
                select(Order)
                .where(
                    Order.mode == mode,
                    Order.symbol == symbol,
                    Order.status.in_(ACTIVE_ORDER_STATUSES),
                )
                .order_by(Order.created_at.desc(), Order.id.desc())
            )
        )
        .scalars()
        .all()
    )


async def _fills(
    session: AsyncSession,
    *,
    mode: str,
    symbol: str,
    run_id: str | None,
    limit: int | None = None,
) -> list[tuple[Fill, Order]]:
    stmt = (
        select(Fill, Order)
        .join(Order, Order.id == Fill.order_id)
        .where(Fill.mode == mode, Order.symbol == symbol)
        .order_by(Fill.filled_at.desc(), Fill.created_at.desc(), Fill.id.desc())
    )
    if run_id is not None:
        stmt = stmt.where(Order.run_id == run_id)
    if limit is not None:
        stmt = stmt.limit(limit)
    return list((await session.execute(stmt)).all())


def _fill_view(fill: Fill, order: Order) -> dict[str, Any]:
    return {
        "id": fill.id,
        "order_id": fill.order_id,
        "side": fill.side,
        "price": to_decimal(fill.price),
        "quantity": to_decimal(fill.quantity),
        "quote_amount": to_decimal(fill.quote_amount),
        "fee": to_decimal(fill.fee),
        "fee_currency": fill.fee_currency or "",
        "filled_at": fill.filled_at,
        "level_price": _order_level_price(order),
        "purpose": order.purpose or "",
    }


def _level_positions(
    fills: list[dict[str, Any]], *, base: str, quote: str
) -> dict[Decimal, dict[str, Decimal]]:
    positions: dict[Decimal, dict[str, Decimal]] = {}
    for fill in reversed(fills):
        level = fill["level_price"]
        if level is None:
            continue
        state = positions.setdefault(level, {"qty": _ZERO, "cost": _ZERO})
        quantity = to_decimal(fill["quantity"])
        if fill["side"] == "buy":
            fee = to_decimal(fill["fee"])
            qty_net = quantity - (fee if fill["fee_currency"] == base else _ZERO)
            cost = to_decimal(fill["quote_amount"]) + (
                fee if fill["fee_currency"] == quote else _ZERO
            )
            state["qty"] += qty_net
            state["cost"] += cost
        elif fill["side"] == "sell":
            qty = state["qty"]
            if qty <= _ZERO or quantity <= _ZERO:
                continue
            if quantity >= qty:
                state["qty"] = _ZERO
                state["cost"] = _ZERO
                continue
            average = state["cost"] / qty
            reduction = (average * quantity).quantize(_MONEY_QUANTUM, rounding=ROUND_HALF_UP)
            state["qty"] = qty - quantity
            state["cost"] = max(state["cost"] - reduction, _ZERO).quantize(
                _MONEY_QUANTUM, rounding=ROUND_HALF_UP
            )
    return positions


async def _strategy_section(
    session: AsyncSession,
    *,
    mode: str,
    symbol: str,
    base: str,
    quote: str,
    config_params: dict[str, Any],
    last_price: Decimal | None,
    configured: bool = True,
    strategy_type: str = "grid",
) -> dict[str, Any]:
    active_run, latest_run = await _runs(session, mode=mode, symbol=symbol)
    display_run = active_run or latest_run
    locked = active_run is not None
    if active_run is not None and isinstance(active_run.params_json, dict):
        params = copy.deepcopy(active_run.params_json)
    else:
        params = copy.deepcopy(config_params)
    levels = _parse_levels(params) if strategy_type == "grid" else []

    display_run_id = display_run.id if display_run is not None else None
    all_fills = [
        _fill_view(fill, order)
        for fill, order in await _fills(session, mode=mode, symbol=symbol, run_id=display_run_id)
    ]
    level_positions = _level_positions(all_fills, base=base, quote=quote)
    open_orders = await _open_orders(session, mode=mode, symbol=symbol)
    run_orders = (
        [order for order in open_orders if order.run_id == display_run_id]
        if display_run_id is not None
        else []
    )
    for level in levels:
        price = level["price"]
        level["active_buys"] = [
            order
            for order in run_orders
            if order.side == "buy" and _order_level_price(order) == price
        ]
        level["active_sells"] = [
            order
            for order in run_orders
            if order.side == "sell" and _order_level_price(order) == price
        ]
        state = level_positions.get(price, {"qty": _ZERO, "cost": _ZERO})
        qty = state["qty"]
        cost = state["cost"]
        avg_cost = cost / qty if qty > _ZERO else _ZERO
        pnl = qty * (last_price - avg_cost) if qty > _ZERO and last_price is not None else _ZERO
        level["position"] = {
            "qty": qty,
            "cost": cost,
            "avg_cost": avg_cost,
            "unrealized_pnl": pnl,
        }
        level["last_fill"] = next(
            (fill for fill in all_fills if fill["level_price"] == price), None
        )

    position_row = await session.get(PositionStateRow, (mode, symbol))
    robot_qty = to_decimal(position_row.robot_qty) if position_row is not None else _ZERO
    robot_cost = to_decimal(position_row.robot_cost) if position_row is not None else _ZERO
    avg_cost = robot_cost / robot_qty if robot_qty > _ZERO else _ZERO
    unrealized = (
        robot_qty * (last_price - avg_cost)
        if robot_qty > _ZERO and last_price is not None
        else _ZERO
    )
    run_status = active_run.status if active_run is not None else "stopped"
    pair_row = await session.get(PairStatus, symbol) if symbol else None
    candles_state = (
        pair_row.candles_state if pair_row is not None and pair_row.candles_state else "unknown"
    )
    type_spec = None
    try:
        from gridbot.strategy.registry import get_spec

        type_spec = get_spec(strategy_type)
    except ValueError:
        type_spec = None
    return {
        "strategy_type": strategy_type,
        "strategy_type_label": type_spec.display_name if type_spec is not None else strategy_type,
        "granularity_options": _granularity_options(),
        "active_run": active_run,
        "latest_run": latest_run,
        "display_run": display_run,
        "run_status": run_status,
        "candles_state": candles_state,
        "status": display_run.status if display_run is not None else "",
        "status_label": status_label(display_run.status if display_run is not None else None),
        "run_status_label": status_label(run_status),
        "locked": locked,
        "configured": configured,
        "config_state_label": "已配置" if configured else "待配置",
        "params": params,
        "params_json": json.dumps(params, ensure_ascii=False, indent=2, default=str),
        "config_params": config_params,
        "config_params_json": json.dumps(config_params, ensure_ascii=False, indent=2, default=str),
        "levels": levels,
        "open_orders": open_orders,
        "recent_fills": all_fills[:20],
        "position": {
            "robot_qty": robot_qty,
            "robot_cost": robot_cost,
            "avg_cost": avg_cost,
            "unrealized_pnl": unrealized,
        },
    }


def _granularity_options() -> tuple[str, ...]:
    from gridbot.domain.candles import BITGET_GRANULARITIES

    return BITGET_GRANULARITIES


async def _pair_summary(
    session: AsyncSession,
    *,
    config: StrategyConfig,
    engine: EngineStatus | None,
    mode: str,
    now: datetime,
) -> dict[str, Any]:
    symbol = config.symbol
    base, quote = symbol.split("/", 1)
    pair = await session.get(PairStatus, symbol)
    quote_view = _pair_quote(pair, engine, symbol)
    last_price = quote_view["last_price"]
    limits = await get_limits(session, symbol)
    usage = await _usage(
        session,
        mode=mode,
        symbol=symbol,
        base=base,
        quote=quote,
        limits=limits,
        last_price=last_price,
        now=now,
    )
    active_run, latest_run = await _runs(session, mode=mode, symbol=symbol)
    active_order_count = int(
        (
            await session.execute(
                select(func.count())
                .select_from(Order)
                .where(
                    Order.mode == mode,
                    Order.symbol == symbol,
                    Order.status.in_(ACTIVE_ORDER_STATUSES),
                )
            )
        ).scalar_one()
        or 0
    )
    configured = config.params_json is not None
    run_status = active_run.status if active_run is not None else "stopped"
    heartbeat_age = None
    if engine is not None and engine.heartbeat_at is not None:
        heartbeat_age = max(0, int((now - engine.heartbeat_at).total_seconds()))
    heartbeat_stale = heartbeat_age is None or heartbeat_age > 15
    position_row = await session.get(PositionStateRow, (mode, symbol))
    robot_qty = to_decimal(position_row.robot_qty) if position_row is not None else _ZERO
    robot_cost = to_decimal(position_row.robot_cost) if position_row is not None else _ZERO
    avg_cost = robot_cost / robot_qty if robot_qty > _ZERO else _ZERO
    unrealized = (
        robot_qty * (last_price - avg_cost)
        if robot_qty > _ZERO and last_price is not None
        else _ZERO
    )
    return {
        "symbol": symbol,
        "token": symbol_to_token(symbol),
        "base_asset": base,
        "quote_asset": quote,
        "display_name": symbol,
        "strategy_type": config.strategy_type,
        "configured": configured,
        "config_state_label": "已配置" if configured else "待配置",
        "run_status": run_status,
        "run_status_label": status_label(run_status),
        "run_id": active_run.id if active_run is not None else "",
        "latest_run_id": latest_run.id if latest_run is not None else "",
        "last_price": last_price,
        "last_bid": quote_view["last_bid"],
        "last_ask": quote_view["last_ask"],
        "last_price_at": quote_view["last_price_at"],
        "ws_public_state": quote_view["ws_public_state"],
        "reconcile_state": quote_view["reconcile_state"],
        "reconcile_detail": quote_view["reconcile_detail"],
        "limits": limits,
        "usage": usage,
        "percentages": _percentages(usage, limits),
        "active_order_count": active_order_count,
        "has_working_state": (run_status in WORKING_RUN_STATUSES or active_order_count > 0),
        "heartbeat_stale": heartbeat_stale,
        "position": {
            "robot_qty": robot_qty,
            "robot_cost": robot_cost,
            "avg_cost": avg_cost,
            "unrealized_pnl": unrealized,
        },
    }


async def list_pairs(session: AsyncSession, *, now: datetime | None = None) -> list[dict[str, Any]]:
    """Return one summary row per configured pair ordered by creation time."""
    current = now or datetime.now(UTC)
    engine = await session.get(EngineStatus, 1)
    mode = engine.mode if engine is not None and engine.mode else "paper"
    configs = (
        (
            await session.execute(
                select(StrategyConfig).order_by(
                    StrategyConfig.created_at.asc(), StrategyConfig.symbol.asc()
                )
            )
        )
        .scalars()
        .all()
    )
    return [
        await _pair_summary(session, config=config, engine=engine, mode=mode, now=current)
        for config in configs
    ]


async def working_pairs(session: AsyncSession) -> list[dict[str, Any]]:
    """Return pairs that currently block a mode switch.

    A pair blocks when it has a running, paused or guard-triggered run, or any
    active robot order (needs_attention alone does not block).
    """
    engine = await session.get(EngineStatus, 1)
    mode = engine.mode if engine is not None and engine.mode else "paper"
    configs = (
        (
            await session.execute(
                select(StrategyConfig.symbol).order_by(
                    StrategyConfig.created_at.asc(), StrategyConfig.symbol.asc()
                )
            )
        )
        .scalars()
        .all()
    )
    result: list[dict[str, Any]] = []
    for symbol in configs:
        run = (
            await session.execute(
                select(StrategyRun)
                .where(
                    StrategyRun.mode == mode,
                    StrategyRun.symbol == symbol,
                    StrategyRun.status.in_(WORKING_RUN_STATUSES),
                )
                .order_by(StrategyRun.created_at.desc(), StrategyRun.id.desc())
                .limit(1)
            )
        ).scalar_one_or_none()
        open_orders = int(
            (
                await session.execute(
                    select(func.count())
                    .select_from(Order)
                    .where(
                        Order.mode == mode,
                        Order.symbol == symbol,
                        Order.status.in_(ACTIVE_ORDER_STATUSES),
                    )
                )
            ).scalar_one()
            or 0
        )
        if run is not None or open_orders > 0:
            result.append(
                {
                    "symbol": symbol,
                    "run_id": run.id if run is not None else "",
                    "run_status": run.status if run is not None else "",
                    "open_orders": open_orders,
                }
            )
    return result


async def overview(session: AsyncSession) -> dict[str, Any]:
    """Return all data rendered by the overview page."""
    now = datetime.now(UTC)
    engine_row = await session.get(EngineStatus, 1)
    mode = engine_row.mode if engine_row is not None and engine_row.mode else "paper"
    engine = _engine_view(engine_row, now)
    pairs = await list_pairs(session, now=now)
    fees = [
        {
            "symbol": pair["symbol"],
            "token": pair["token"],
            "fee": await _latest_fee(session, mode=mode, symbol=pair["symbol"]),
        }
        for pair in pairs
    ]
    return {
        "mode": mode,
        "engine": engine,
        "balances": await _balances(session, mode),
        "pairs": pairs,
        "fees": fees,
        "running_count": sum(1 for pair in pairs if pair["run_status"] != "stopped"),
        "working_count": sum(1 for pair in pairs if pair["has_working_state"]),
        "configured_count": sum(1 for pair in pairs if pair["configured"]),
    }


async def strategy_state(session: AsyncSession, *, symbol: str | None = None) -> dict[str, Any]:
    """Return all data rendered by the strategy page."""
    now = datetime.now(UTC)
    engine_row, mode, resolved, base, quote, config, config_params = await _context(session, symbol)
    engine = _engine_view(engine_row, now)
    pair = (
        await _pair_summary(session, config=config, engine=engine_row, mode=mode, now=now)
        if config is not None
        else None
    )
    last_price = pair["last_price"] if pair is not None else None
    strategy = await _strategy_section(
        session,
        mode=mode,
        symbol=resolved,
        base=base,
        quote=quote,
        config_params=config_params,
        last_price=last_price,
        configured=config is not None and config.params_json is not None,
        strategy_type=config.strategy_type if config is not None else "grid",
    )
    from gridbot.strategy.registry import available_strategy_types

    return {
        "mode": mode,
        "symbol": resolved,
        "base_asset": base,
        "quote_asset": quote,
        "engine": engine,
        "pair": pair,
        "strategy": strategy,
        "strategy_types": available_strategy_types(),
    }


async def risk_state(session: AsyncSession, *, symbol: str | None = None) -> dict[str, Any]:
    """Return all data rendered by the risk page."""
    now = datetime.now(UTC)
    engine_row, mode, resolved, base, quote, config, _config_params = await _context(
        session, symbol
    )
    engine = _engine_view(engine_row, now)
    pair = (
        await _pair_summary(session, config=config, engine=engine_row, mode=mode, now=now)
        if config is not None
        else None
    )
    limits = await get_limits(session, resolved) if resolved else dict(_DEFAULT_LIMITS)
    last_price = pair["last_price"] if pair is not None else None
    usage = (
        await _usage(
            session,
            mode=mode,
            symbol=resolved,
            base=base,
            quote=quote,
            limits=limits,
            last_price=last_price,
            now=now,
        )
        if resolved
        else {
            key: _ZERO if key != "window_hours" else 0
            for key in (
                "robot_qty",
                "robot_cost",
                "external_qty",
                "external_value",
                "active_buy_reserved",
                "window_filled",
                "window_reserved",
                "window_used",
                "exposure_used",
            )
        }
    )
    rejected_rows = (
        (
            await session.execute(
                select(IntentRow)
                .join(StrategyRun, StrategyRun.id == IntentRow.run_id)
                .where(
                    IntentRow.status == "rejected",
                    StrategyRun.mode == mode,
                    StrategyRun.symbol == resolved,
                )
                .order_by(IntentRow.created_at.desc(), IntentRow.id.desc())
                .limit(20)
            )
        )
        .scalars()
        .all()
    )
    audit_rows = (
        (
            await session.execute(
                select(SystemLog)
                .where(SystemLog.source == "audit")
                .order_by(SystemLog.ts.desc(), SystemLog.id.desc())
                .limit(20)
            )
        )
        .scalars()
        .all()
    )
    return {
        "mode": mode,
        "symbol": resolved,
        "base_asset": base,
        "quote_asset": quote,
        "engine": engine,
        "pair": pair,
        "limits": limits,
        "usage": usage,
        "percent": _percentages(usage, limits),
        "rejected_intents": [
            {
                "id": row.id,
                "created_at": row.created_at,
                "kind": row.kind,
                "symbol": row.symbol,
                "side": row.side or "",
                "order_type": row.order_type or "",
                "quote_amount": to_decimal(row.quote_amount)
                if row.quote_amount is not None
                else None,
                "quantity": to_decimal(row.quantity) if row.quantity is not None else None,
                "price": to_decimal(row.price) if row.price is not None else None,
                "reject_code": row.reject_code or "",
                "reject_detail": row.reject_detail or "",
            }
            for row in rejected_rows
        ],
        "audit_logs": [
            {
                "ts": row.ts,
                "level": row.level,
                "source": row.source,
                "message": row.message,
                "detail_json": row.detail_json,
            }
            for row in audit_rows
        ],
    }


def _side_label(side: str | None) -> str:
    return SIDE_LABELS.get(side or "", side or "—")


def _intent_kind_label(kind: str | None) -> str:
    if not kind:
        return "—"
    return INTENT_KIND_LABELS.get(kind, kind)


def _order_view(order: Order, intent: IntentRow | None = None) -> dict[str, Any]:
    return {
        "id": order.id,
        "intent_id": order.intent_id or "",
        "intent_kind": intent.kind if intent is not None else "",
        "client_oid": order.client_oid,
        "exchange_order_id": order.exchange_order_id or "",
        "mode": order.mode,
        "symbol": order.symbol,
        "side": order.side,
        "side_label": _side_label(order.side),
        "order_type": order.order_type,
        "price": to_decimal(order.price) if order.price is not None else None,
        "quantity": to_decimal(order.quantity),
        "quote_amount": to_decimal(order.quote_amount) if order.quote_amount is not None else None,
        "filled_qty": to_decimal(order.filled_qty),
        "avg_fill_price": to_decimal(order.avg_fill_price)
        if order.avg_fill_price is not None
        else None,
        "fee": to_decimal(order.fee),
        "fee_currency": order.fee_currency or "",
        "status": order.status,
        "status_label": status_label(order.status),
        "purpose": order.purpose or "",
        "level_price": _order_level_price(order),
        "is_plan": bool(order.is_plan),
        "parent_order_id": order.parent_order_id or "",
        "trigger_json": order.trigger_json,
        "created_at": order.created_at,
        "updated_at": order.updated_at,
        "terminal_at": order.terminal_at,
    }


def _intent_view(row: IntentRow) -> dict[str, Any]:
    return {
        "id": row.id,
        "created_at": row.created_at,
        "kind": row.kind,
        "kind_label": _intent_kind_label(row.kind),
        "symbol": row.symbol,
        "side": row.side or "",
        "side_label": _side_label(row.side),
        "order_type": row.order_type or "",
        "quote_amount": to_decimal(row.quote_amount) if row.quote_amount is not None else None,
        "quantity": to_decimal(row.quantity) if row.quantity is not None else None,
        "price": to_decimal(row.price) if row.price is not None else None,
        "status": row.status,
        "status_label": status_label(row.status),
        "reject_code": row.reject_code or "",
        "reject_detail": row.reject_detail or "",
    }


def _log_view(row: SystemLog) -> dict[str, Any]:
    return {
        "id": row.id,
        "ts": row.ts,
        "level": row.level,
        "source": row.source,
        "message": row.message,
        "detail_json": row.detail_json,
    }


async def orders_history(
    session: AsyncSession, *, mode: str, symbol: str, limit: int = 100
) -> list[dict[str, Any]]:
    """Return terminal orders for the current mode and symbol."""
    rows = (
        await session.execute(
            select(Order, IntentRow)
            .outerjoin(IntentRow, IntentRow.id == Order.intent_id)
            .where(
                Order.mode == mode,
                Order.symbol == symbol,
                Order.status.notin_(ACTIVE_ORDER_STATUSES),
            )
            .order_by(Order.created_at.desc(), Order.id.desc())
            .limit(limit)
        )
    ).all()
    return [_order_view(order, intent) for order, intent in rows]


async def fills_view(
    session: AsyncSession, *, mode: str, symbol: str, limit: int = 100
) -> list[dict[str, Any]]:
    """Return fills with their order, grid level and intent metadata."""
    rows = (
        await session.execute(
            select(Fill, Order, IntentRow)
            .join(Order, Order.id == Fill.order_id)
            .outerjoin(IntentRow, IntentRow.id == Order.intent_id)
            .where(Fill.mode == mode, Order.symbol == symbol)
            .order_by(Fill.filled_at.desc(), Fill.id.desc())
            .limit(limit)
        )
    ).all()
    views: list[dict[str, Any]] = []
    for fill, order, intent in rows:
        view = _fill_view(fill, order)
        view.update(
            {
                "side_label": _side_label(fill.side),
                "intent_id": order.intent_id or "",
                "intent_kind": intent.kind if intent is not None else "",
                "status": order.status,
                "status_label": status_label(order.status),
            }
        )
        views.append(view)
    return views


async def orders_view(session: AsyncSession, *, symbol: str | None = None) -> dict[str, Any]:
    """Return all data rendered by the orders page."""
    now = datetime.now(UTC)
    engine_row, mode, resolved, base, quote, config, _ = await _context(session, symbol)
    engine = _engine_view(engine_row, now)
    pair = (
        await _pair_summary(session, config=config, engine=engine_row, mode=mode, now=now)
        if config is not None
        else None
    )
    rows = (
        await session.execute(
            select(Order, IntentRow)
            .outerjoin(IntentRow, IntentRow.id == Order.intent_id)
            .where(
                Order.mode == mode,
                Order.symbol == resolved,
                Order.status.in_(ACTIVE_ORDER_STATUSES),
            )
            .order_by(Order.created_at.desc(), Order.id.desc())
        )
    ).all()
    open_orders = [_order_view(order, intent) for order, intent in rows]
    return {
        "mode": mode,
        "symbol": resolved,
        "base_asset": base,
        "quote_asset": quote,
        "engine": engine,
        "pair": pair,
        "open_orders": open_orders,
        "plan_orders": [order for order in open_orders if order["is_plan"]],
        "history_orders": await orders_history(session, mode=mode, symbol=resolved),
        "fills": await fills_view(session, mode=mode, symbol=resolved),
    }


async def intents_view(
    session: AsyncSession,
    *,
    page: int = 1,
    page_size: int = INTENTS_PAGE_SIZE,
    symbol: str | None = None,
) -> dict[str, Any]:
    """Return the latest intents for the current mode and pair, paginated."""
    _, mode, resolved, *_ = await _context(session, symbol)
    rows = (
        (
            await session.execute(
                select(IntentRow)
                .join(StrategyRun, StrategyRun.id == IntentRow.run_id)
                .where(StrategyRun.mode == mode, StrategyRun.symbol == resolved)
                .order_by(IntentRow.created_at.desc(), IntentRow.id.desc())
                .limit(INTENTS_LIMIT)
            )
        )
        .scalars()
        .all()
    )
    total = len(rows)
    pages = max(1, (total + page_size - 1) // page_size)
    current = max(1, min(page, pages))
    start = (current - 1) * page_size
    return {
        "mode": mode,
        "symbol": resolved,
        "intents": [_intent_view(row) for row in rows[start : start + page_size]],
        "page": current,
        "pages": pages,
        "page_size": page_size,
        "total": total,
        "has_prev": current > 1,
        "has_next": current < pages,
    }


async def logs_view(
    session: AsyncSession,
    *,
    source: str = "",
    level: str = "",
    limit: int = LOGS_LIMIT,
) -> dict[str, Any]:
    """Return filtered system logs plus the available filter options."""
    source_value = source.strip().lower()
    level_value = level.strip().upper()
    stmt = select(SystemLog)
    if source_value:
        stmt = stmt.where(SystemLog.source == source_value)
    if level_value:
        stmt = stmt.where(func.upper(SystemLog.level) == level_value)
    rows = (
        (
            await session.execute(
                stmt.order_by(SystemLog.ts.desc(), SystemLog.id.desc()).limit(limit)
            )
        )
        .scalars()
        .all()
    )
    source_rows = (await session.execute(select(SystemLog.source).distinct())).scalars().all()
    level_rows = (await session.execute(select(SystemLog.level).distinct())).scalars().all()
    sources = sorted({value for value in source_rows if value})
    levels = sorted({(value or "").upper() for value in level_rows if value})
    if source_value and source_value not in sources:
        sources.append(source_value)
        sources.sort()
    if level_value and level_value not in levels:
        levels.append(level_value)
        levels.sort()
    return {
        "source": source_value,
        "level": level_value,
        "sources": sources,
        "levels": levels,
        "logs": [_log_view(row) for row in rows],
    }


async def system_view(session: AsyncSession) -> dict[str, Any]:
    """Return engine status, recent errors and service logs for the system page."""
    now = datetime.now(UTC)
    engine_row, mode, resolved, *_ = await _context(session)
    engine = _engine_view(engine_row, now)
    errors = (
        (
            await session.execute(
                select(SystemLog)
                .where(func.upper(SystemLog.level).in_(("ERROR", "CRITICAL")))
                .order_by(SystemLog.ts.desc(), SystemLog.id.desc())
                .limit(20)
            )
        )
        .scalars()
        .all()
    )
    service_logs = (
        (
            await session.execute(
                select(SystemLog)
                .where(SystemLog.source.in_(("engine", "ws", "reconcile")))
                .order_by(SystemLog.ts.desc(), SystemLog.id.desc())
                .limit(50)
            )
        )
        .scalars()
        .all()
    )
    rate_limit = engine["rate_limit_json"] if isinstance(engine["rate_limit_json"], dict) else {}
    from gridbot.strategy.registry import available_strategy_types

    pairs = await list_pairs(session, now=now)
    return {
        "mode": mode,
        "symbol": resolved,
        "engine": engine,
        "rate_limit": rate_limit,
        "errors": [_log_view(row) for row in errors],
        "service_logs": [_log_view(row) for row in service_logs],
        "running_count": sum(1 for pair in pairs if pair["run_status"] != "stopped"),
        "pair_count": len(pairs),
        "strategy_types": available_strategy_types(),
    }


async def settings_view(session: AsyncSession) -> dict[str, Any]:
    """Return masked credential status and per-pair fee info."""
    now = datetime.now(UTC)
    _engine_row, mode, resolved, *_ = await _context(session)
    credential = await session.get(ExchangeCredential, 1)
    pairs = await list_pairs(session, now=now)
    fees = [
        {
            "symbol": pair["symbol"],
            "token": pair["token"],
            "fee": await _latest_fee(session, mode=mode, symbol=pair["symbol"]),
        }
        for pair in pairs
    ]
    default_fee = await _latest_fee(session, mode=mode, symbol=resolved) if resolved else None
    return {
        "mode": mode,
        "symbol": resolved,
        "credential_configured": credential is not None,
        "api_key_masked": credential.api_key_masked if credential is not None else "",
        "credential_updated_at": credential.updated_at if credential is not None else None,
        "fee": default_fee,
        "fees": fees,
    }


async def pair_detail(session: AsyncSession, symbol: str) -> dict[str, Any] | None:
    """Return the full detail payload for one pair page."""
    now = datetime.now(UTC)
    engine_row, mode, resolved, base, quote, config, config_params = await _context(session, symbol)
    if config is None:
        return None
    engine = _engine_view(engine_row, now)
    pair = await _pair_summary(session, config=config, engine=engine_row, mode=mode, now=now)
    last_price = pair["last_price"]
    strategy = await _strategy_section(
        session,
        mode=mode,
        symbol=resolved,
        base=base,
        quote=quote,
        config_params=config_params,
        last_price=last_price,
        configured=config.params_json is not None,
        strategy_type=config.strategy_type,
    )
    limits = pair["limits"]
    usage = pair["usage"]
    return {
        "mode": mode,
        "symbol": resolved,
        "base_asset": base,
        "quote_asset": quote,
        "engine": engine,
        "pair": pair,
        "ticker": {
            "symbol": resolved,
            "last": last_price,
            "bid": pair["last_bid"],
            "ask": pair["last_ask"],
            "at": pair["last_price_at"],
        },
        "strategy": strategy,
        "risk": {
            "limits": limits,
            "usage": usage,
            "percent": _percentages(usage, limits),
        },
        "fee": await _latest_fee(session, mode=mode, symbol=resolved),
        "open_orders": strategy["open_orders"],
        "recent_fills": strategy["recent_fills"],
    }


async def pairs_state(session: AsyncSession) -> dict[str, Any]:
    """Return the pair list page payload."""
    from gridbot.strategy.registry import available_strategy_types

    now = datetime.now(UTC)
    engine_row = await session.get(EngineStatus, 1)
    mode = engine_row.mode if engine_row is not None and engine_row.mode else "paper"
    pairs = await list_pairs(session, now=now)
    return {
        "mode": mode,
        "engine": _engine_view(engine_row, now),
        "pairs": pairs,
        "strategy_types": [
            {"name": spec.name, "display_name": spec.display_name}
            for spec in available_strategy_types()
        ],
        "working_count": sum(1 for pair in pairs if pair["has_working_state"]),
    }
