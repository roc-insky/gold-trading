"""Read-only queries that feed the web UI.

The web process never writes here and never imports the execution or risk
packages.  Risk usage is recomputed from the same tables the risk manager
uses so the pages stay lightweight and read-only.
"""

from __future__ import annotations

import copy
import json
from datetime import UTC, datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from gridbot.db.defaults import DEFAULT_GRID_PARAMS, DEFAULT_SYMBOL
from gridbot.db.models import (
    Balance,
    EngineStatus,
    FeeSnapshot,
    Fill,
    IntentRow,
    Order,
    Reservation,
    RiskLimitsRow,
    StrategyConfig,
    StrategyRun,
    SystemLog,
)
from gridbot.db.models import PositionState as PositionStateRow
from gridbot.domain.money import to_decimal

ACTIVE_ORDER_STATUSES = ("submitting", "open", "partially_filled", "unknown")
ACTIVE_RUN_STATUSES = ("running", "paused")

STATUS_LABELS = {
    "running": "运行中",
    "paused": "已暂停",
    "stopped": "已停止",
    "guard_triggered": "保护触发",
    "needs_attention": "需人工检查",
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


async def _context(
    session: AsyncSession,
) -> tuple[EngineStatus | None, str, str, str, str, StrategyConfig | None, dict[str, Any]]:
    engine = await session.get(EngineStatus, 1)
    mode = engine.mode if engine is not None and engine.mode else "paper"
    config = await session.get(StrategyConfig, 1)
    symbol = config.symbol if config is not None and config.symbol else DEFAULT_SYMBOL
    if "/" in symbol:
        base, quote = symbol.split("/", 1)
    else:
        base, quote = symbol, "USDT"
    if config is not None and isinstance(config.params_json, dict):
        params = copy.deepcopy(config.params_json)
    else:
        params = copy.deepcopy(DEFAULT_GRID_PARAMS)
    return engine, mode, symbol, base, quote, config, params


async def _limits(session: AsyncSession) -> dict[str, Any]:
    row = await session.get(RiskLimitsRow, 1)
    if row is None:
        return dict(_DEFAULT_LIMITS)
    return {
        "per_order_cap": to_decimal(row.per_order_cap),
        "exposure_cap": to_decimal(row.exposure_cap),
        "buy_cumulative_cap": to_decimal(row.buy_cumulative_cap),
        "window_hours": int(row.window_hours),
    }


def _scalar_decimal(result: Any) -> Decimal:
    return to_decimal(result if result is not None else 0)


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
    position = await session.get(PositionStateRow, (mode, symbol))
    robot_qty = to_decimal(position.robot_qty) if position is not None else _ZERO
    robot_cost = to_decimal(position.robot_cost) if position is not None else _ZERO

    balance = await session.get(Balance, (mode, base))
    balance_total = (
        to_decimal(balance.available) + to_decimal(balance.frozen) if balance is not None else _ZERO
    )
    external_qty = max(balance_total - robot_qty, _ZERO)
    external_value = external_qty * last_price if last_price is not None else _ZERO

    reserved_stmt = (
        select(
            func.coalesce(
                func.sum(Reservation.amount - Reservation.consumed_amount),
                0,
            )
        )
        .join(Order, Order.id == Reservation.order_id)
        .where(
            Reservation.state == "active",
            Reservation.mode == mode,
            Order.side == "buy",
        )
    )
    active_buy_reserved = _scalar_decimal((await session.execute(reserved_stmt)).scalar())

    cutoff = now - timedelta(hours=int(limits["window_hours"]))
    window_stmt = select(func.coalesce(func.sum(Fill.quote_amount), 0)).where(
        Fill.mode == mode,
        Fill.side == "buy",
        Fill.filled_at > cutoff,
    )
    window_filled = _scalar_decimal((await session.execute(window_stmt)).scalar())
    window_reserved = active_buy_reserved
    window_used = window_filled + window_reserved
    exposure_used = robot_cost + external_value + active_buy_reserved
    return {
        "robot_qty": robot_qty,
        "robot_cost": robot_cost,
        "external_qty": external_qty,
        "external_value": external_value,
        "active_buy_reserved": active_buy_reserved,
        "window_filled": window_filled,
        "window_reserved": window_reserved,
        "window_used": window_used,
        "exposure_used": exposure_used,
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
) -> dict[str, Any]:
    active_run, latest_run = await _runs(session, mode=mode, symbol=symbol)
    display_run = active_run or latest_run
    locked = active_run is not None and active_run.status in ACTIVE_RUN_STATUSES
    if active_run is not None and isinstance(active_run.params_json, dict):
        params = copy.deepcopy(active_run.params_json)
    else:
        params = copy.deepcopy(config_params)
    levels = _parse_levels(params)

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
    return {
        "active_run": active_run,
        "latest_run": latest_run,
        "display_run": display_run,
        "status": display_run.status if display_run is not None else "",
        "status_label": status_label(display_run.status if display_run is not None else None),
        "locked": locked,
        "params": params,
        "params_json": json.dumps(params, ensure_ascii=False, indent=2, default=str),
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


async def overview(session: AsyncSession) -> dict[str, Any]:
    """Return all data rendered by the overview page."""
    now = datetime.now(UTC)
    engine_row, mode, symbol, base, quote, _config, config_params = await _context(session)
    engine = _engine_view(engine_row, now)
    last_price = engine["last_price"]
    strategy = await _strategy_section(
        session,
        mode=mode,
        symbol=symbol,
        base=base,
        quote=quote,
        config_params=config_params,
        last_price=last_price,
    )
    limits = await _limits(session)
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
    fee = await _latest_fee(session, mode=mode, symbol=symbol)
    return {
        "mode": mode,
        "symbol": symbol,
        "base_asset": base,
        "quote_asset": quote,
        "engine": engine,
        "ticker": {
            "symbol": symbol,
            "last": last_price,
            "bid": engine["last_bid"],
            "ask": engine["last_ask"],
            "at": engine["last_price_at"],
        },
        "balances": await _balances(session, mode),
        "strategy": strategy,
        "risk": {
            "limits": limits,
            "usage": usage,
            "percent": _percentages(usage, limits),
        },
        "fee": fee,
        "fees": fee,
    }


async def strategy_state(session: AsyncSession) -> dict[str, Any]:
    """Return all data rendered by the strategy page."""
    now = datetime.now(UTC)
    engine_row, mode, symbol, base, quote, _config, config_params = await _context(session)
    engine = _engine_view(engine_row, now)
    last_price = engine["last_price"]
    strategy = await _strategy_section(
        session,
        mode=mode,
        symbol=symbol,
        base=base,
        quote=quote,
        config_params=config_params,
        last_price=last_price,
    )
    return {
        "mode": mode,
        "symbol": symbol,
        "engine": engine,
        "strategy": strategy,
    }


async def risk_state(session: AsyncSession) -> dict[str, Any]:
    """Return all data rendered by the risk page."""
    now = datetime.now(UTC)
    engine_row, mode, symbol, base, quote, _config, _config_params = await _context(session)
    engine = _engine_view(engine_row, now)
    limits = await _limits(session)
    usage = await _usage(
        session,
        mode=mode,
        symbol=symbol,
        base=base,
        quote=quote,
        limits=limits,
        last_price=engine["last_price"],
        now=now,
    )
    rejected_rows = (
        (
            await session.execute(
                select(IntentRow)
                .join(StrategyRun, StrategyRun.id == IntentRow.run_id)
                .where(
                    IntentRow.status == "rejected",
                    StrategyRun.mode == mode,
                    StrategyRun.symbol == symbol,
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
        "symbol": symbol,
        "engine": engine,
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
