"""Periodic reconciliation between local state and exchange truth."""

from __future__ import annotations

from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert

from gridbot.db.logs import log_system
from gridbot.db.models import Balance, Fill, Order, StrategyConfig
from gridbot.domain.types import (
    FillState,
    Mode,
    OrderRef,
    OrderState,
    OrderStatus,
    OrderType,
    Side,
)
from gridbot.execution.orders import OrderManager
from gridbot.execution.protocol import (
    CLIENT_OID_PREFIX,
    ExchangeAdapter,
    ExchangeRejected,
)

_ZERO = Decimal("0")
_TERMINAL_ORDER_STATUSES = frozenset(
    {
        OrderStatus.FILLED.value,
        OrderStatus.CANCELED.value,
        OrderStatus.REJECTED.value,
        OrderStatus.EXPIRED.value,
    }
)
_DEFAULT_SYMBOL = "USDGO/USDT"
_RECENT_WINDOW = timedelta(hours=24)
_ORDER_NOT_FOUND = "order_not_found"


def utcnow() -> datetime:
    return datetime.now(UTC)


@dataclass(frozen=True)
class ReconcileResult:
    ok: bool
    warnings: tuple[str, ...]
    orders_updated: int
    fills_added: int
    orphans: tuple[str, ...]


@dataclass
class _SymbolOutcome:
    touched: set[str]
    fills_added: int
    warnings: list[str]
    orphans: list[str]


class Reconciler:
    def __init__(
        self,
        adapter: ExchangeAdapter,
        orders: OrderManager,
        session_factory,
        *,
        clock=utcnow,
        period_s: float = 60,
    ) -> None:
        self._adapter = adapter
        self._orders = orders
        self._session_factory = session_factory
        self._clock = clock
        self.period_s = period_s

    async def reconcile(
        self,
        *,
        mode: Mode,
        symbol: str | None = None,
        trigger: str = "periodic",
    ) -> ReconcileResult:
        mode_value = mode.value
        try:
            now = self._clock()
            symbols = await self._resolve_symbols(mode_value, symbol)
            touched: set[str] = set()
            fills_added = 0
            warnings: list[str] = []
            orphans: list[str] = []
            for symbol_value in symbols:
                outcome = await self._reconcile_symbol(mode_value, symbol_value, now)
                touched.update(outcome.touched)
                fills_added += outcome.fills_added
                warnings.extend(outcome.warnings)
                orphans.extend(outcome.orphans)
            await self._update_balances(mode_value, now)
            orphan_tuple = tuple(orphans)
            if orphan_tuple:
                await self._log(
                    level="warning",
                    message="reconcile_warning",
                    detail={
                        "mode": mode_value,
                        "symbols": symbols,
                        "trigger": trigger,
                        "orphans": list(orphan_tuple),
                        "warnings": warnings,
                    },
                )
            return ReconcileResult(
                ok=True,
                warnings=tuple(warnings),
                orders_updated=len(touched),
                fills_added=fills_added,
                orphans=orphan_tuple,
            )
        except Exception as exc:  # noqa: BLE001 - any reconcile failure is reported
            message = str(exc) or type(exc).__name__
            detail: dict[str, Any] = {
                "mode": mode_value,
                "symbol": symbol,
                "trigger": trigger,
                "error_type": type(exc).__name__,
                "error": message,
            }
            code = getattr(exc, "code", None)
            if code is not None:
                detail["error_code"] = code
            await self._log(level="error", message="reconcile_failed", detail=detail)
            return ReconcileResult(
                ok=False,
                warnings=(message,),
                orders_updated=0,
                fills_added=0,
                orphans=(),
            )

    async def _resolve_symbols(self, mode_value: str, symbol: str | None) -> list[str]:
        if symbol is not None:
            return [symbol]
        async with self._session_factory() as session:
            rows = list(
                (
                    await session.execute(
                        select(StrategyConfig.symbol).order_by(
                            StrategyConfig.created_at, StrategyConfig.symbol
                        )
                    )
                ).scalars()
            )
            if rows:
                return rows
        return [_DEFAULT_SYMBOL]

    async def _reconcile_symbol(
        self, mode_value: str, symbol: str, now: datetime
    ) -> _SymbolOutcome:
        since = now - _RECENT_WINDOW
        open_orders = await self._adapter.open_orders(symbol)
        recent_orders = await self._adapter.recent_orders(symbol, start_time=since, end_time=now)
        local_open = await self._load_open_orders(mode_value, symbol)
        touched: set[str] = set()

        discovered_children = await self._discover_plan_children(local_open, mode_value, touched)
        fills_added = await self._backfill_fills(symbol, since, mode_value)

        open_by_client_oid = {state.client_oid: state for state in open_orders}
        for row in local_open:
            state = open_by_client_oid.get(row.client_oid)
            if state is not None:
                changed = await self._orders.apply_order_state(state, mode=mode_value)
                if changed is not None:
                    touched.add(changed)
                continue
            ref = OrderRef(
                order_id=row.id,
                client_oid=row.client_oid,
                exchange_order_id=row.exchange_order_id,
            )
            try:
                state = await self._adapter.order_info(ref, is_plan=row.is_plan)
            except ExchangeRejected as exc:
                if exc.code != _ORDER_NOT_FOUND:
                    raise
                target = OrderStatus.CANCELED if row.exchange_order_id else OrderStatus.REJECTED
                synthetic = self._synthetic_state(row, target, now, exc.code)
                changed = await self._orders.apply_order_state(synthetic, mode=mode_value)
                if changed is not None:
                    touched.add(changed)
                continue
            changed = await self._orders.apply_order_state(state, mode=mode_value)
            if changed is not None:
                touched.add(changed)

        for parent, child_state in discovered_children:
            changed = await self._orders.apply_order_state(
                child_state, mode=mode_value, parent_order_id=parent.id
            )
            if changed is not None:
                touched.add(changed)
            if child_state.status.value in _TERMINAL_ORDER_STATUSES:
                touched.add(parent.id)

        orphans, warnings = await self._detect_orphans(open_orders, recent_orders)
        return _SymbolOutcome(
            touched=touched,
            fills_added=fills_added,
            warnings=warnings,
            orphans=orphans,
        )

    async def _load_open_orders(self, mode_value: str, symbol: str) -> list[Order]:
        terminal = tuple(sorted(_TERMINAL_ORDER_STATUSES))
        async with self._session_factory() as session:
            return list(
                (
                    await session.execute(
                        select(Order)
                        .where(
                            Order.mode == mode_value,
                            Order.symbol == symbol,
                            Order.status.notin_(terminal),
                        )
                        .order_by(Order.created_at, Order.id)
                    )
                )
                .scalars()
                .all()
            )

    async def _discover_plan_children(
        self,
        local_open: list[Order],
        mode_value: str,
        touched: set[str],
    ) -> list[tuple[Order, OrderState]]:
        discovered: list[tuple[Order, OrderState]] = []
        for row in local_open:
            if not row.is_plan or row.exchange_order_id is None:
                # Unacknowledged plan orders have no exchange id yet; let the
                # order_info sync above resolve them (or mark them rejected).
                continue
            ref = OrderRef(
                order_id=row.id,
                client_oid=row.client_oid,
                exchange_order_id=row.exchange_order_id,
            )
            try:
                children = await self._adapter.plan_sub_orders(ref)
            except ExchangeRejected as exc:
                if exc.code == _ORDER_NOT_FOUND:
                    continue
                raise
            for child in children:
                if await self._find_order_by_client_oid(child.client_oid) is not None:
                    continue
                placeholder = replace(
                    child,
                    status=OrderStatus.OPEN,
                    filled_qty=_ZERO,
                    avg_fill_price=_ZERO,
                    fee=_ZERO,
                )
                changed = await self._orders.apply_order_state(
                    placeholder, mode=mode_value, parent_order_id=row.id
                )
                if changed is not None:
                    touched.add(changed)
                discovered.append((row, child))
        return discovered

    async def _find_order_by_client_oid(self, client_oid: str) -> Order | None:
        async with self._session_factory() as session:
            return (
                await session.execute(select(Order).where(Order.client_oid == client_oid))
            ).scalar_one_or_none()

    async def _backfill_fills(self, symbol: str, since: datetime, mode_value: str) -> int:
        fills: list[FillState] = await self._adapter.recent_fills(symbol, start_time=since)
        added = 0
        for fill in fills:
            if await self._fill_exists(fill.exchange_trade_id):
                continue
            order_id = await self._orders.apply_fill(fill, mode=mode_value)
            if order_id is not None:
                added += 1
        return added

    async def _fill_exists(self, exchange_trade_id: str) -> bool:
        async with self._session_factory() as session:
            found = (
                await session.execute(
                    select(Fill.id).where(Fill.exchange_trade_id == exchange_trade_id)
                )
            ).scalar_one_or_none()
        return found is not None

    @staticmethod
    def _synthetic_state(
        row: Order,
        status: OrderStatus,
        now: datetime,
        exchange_status: str,
    ) -> OrderState:
        trigger = row.trigger_json or {}
        trigger_price = trigger.get("trigger_price")
        return OrderState(
            exchange_order_id=row.exchange_order_id or "",
            client_oid=row.client_oid,
            symbol=row.symbol,
            side=Side(row.side),
            order_type=OrderType(row.order_type),
            price=row.price,
            quantity=row.quantity,
            filled_qty=row.filled_qty or _ZERO,
            avg_fill_price=row.avg_fill_price or _ZERO,
            fee=row.fee or _ZERO,
            fee_currency=row.fee_currency or "",
            status=status,
            exchange_status=exchange_status,
            created_at=row.created_at,
            updated_at=now,
            is_plan=row.is_plan,
            trigger_type=trigger.get("trigger_type"),
            trigger_price=(Decimal(str(trigger_price)) if trigger_price is not None else None),
        )

    async def _detect_orphans(
        self,
        open_orders: list[OrderState],
        recent_orders: list[OrderState],
    ) -> tuple[list[str], list[str]]:
        candidates: list[str] = []
        seen: set[str] = set()
        for state in [*open_orders, *recent_orders]:
            client_oid = state.client_oid
            if not client_oid.startswith(CLIENT_OID_PREFIX):
                continue
            if client_oid in seen:
                continue
            seen.add(client_oid)
            candidates.append(client_oid)
        if not candidates:
            return [], []
        async with self._session_factory() as session:
            known = set(
                (
                    await session.execute(
                        select(Order.client_oid).where(Order.client_oid.in_(candidates))
                    )
                )
                .scalars()
                .all()
            )
        orphans = [oid for oid in candidates if oid not in known]
        warnings = [f"orphan prefixed order {oid} has no local record" for oid in orphans]
        return orphans, warnings

    async def _update_balances(self, mode_value: str, now: datetime) -> None:
        snapshot = await self._adapter.account_snapshot()
        async with self._session_factory() as session:
            for balance in snapshot.balances:
                stmt = (
                    pg_insert(Balance)
                    .values(
                        mode=mode_value,
                        asset=balance.asset,
                        available=balance.available,
                        frozen=balance.frozen,
                        updated_at=now,
                    )
                    .on_conflict_do_update(
                        index_elements=["mode", "asset"],
                        set_={
                            "available": balance.available,
                            "frozen": balance.frozen,
                            "updated_at": now,
                        },
                    )
                )
                await session.execute(stmt)
            await session.commit()

    async def _log(self, *, level: str, message: str, detail: dict[str, Any]) -> None:
        async with self._session_factory() as session:
            await log_system(
                session,
                level=level,
                source="reconcile",
                message=message,
                detail=detail,
            )
            await session.commit()
