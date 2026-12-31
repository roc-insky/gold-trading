"""Strategy runtime: intent pipeline, rejection backoff, guard and recovery.

``StrategyRuntime`` wires the pure strategy, resolver, order manager and risk
manager into one event-driven loop.  Every resolved intent is persisted before
execution, risk rejections are backed off (60s) while exchange rejections use
exponential backoff, and repeated failures or guard breaches surface as
``NEEDS_ATTENTION`` / ``GUARD_TRIGGERED`` run states.
"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any
from uuid import uuid4

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from gridbot.db.logs import log_system
from gridbot.db.models import Balance as BalanceRow
from gridbot.db.models import Fill as FillRow
from gridbot.db.models import IntentRow, Order, StrategyRun
from gridbot.domain.candles import (
    candle_boundary_crossed,
    candle_close_time,
    closed_candles,
    latest_candle_close_at_or_before,
)
from gridbot.domain.money import to_decimal
from gridbot.domain.types import (
    AccountSnapshot,
    Balance,
    CancelAction,
    CancelOrdersAction,
    CancelPlanAction,
    Candle,
    Intent,
    IntentKind,
    IntentStatus,
    Mode,
    ModifyPlanAction,
    OrderRef,
    OrderStatus,
    PlaceAction,
    PlacePlanAction,
    ReplaceAction,
    Resolution,
    ResolvedAction,
    RunStatus,
    Side,
    SymbolRules,
    Ticker,
)
from gridbot.execution.orders import OrderManager, OrderOutcome
from gridbot.resolver.resolver import IntentResolver, ResolveContext
from gridbot.risk.manager import RiskManager
from gridbot.strategy.protocol import FillView, OrderView, StrategyView
from gridbot.strategy.registry import get_spec

CANDLE_SETTLE_S = 5.0
CANDLE_RETRY_BACKOFF_S = 10.0
CANDLE_1DAY_TTL_S = 60.0
CANDLE_STATE_UNKNOWN = "unknown"
CANDLE_STATE_OK = "ok"
CANDLE_STATE_STALE = "stale"
CANDLE_STATE_ERROR = "error"
CANDLE_STATE_NA = "n/a"

_ACTIVE_ORDER_STATUSES = frozenset(
    {
        OrderStatus.SUBMITTING.value,
        OrderStatus.OPEN.value,
        OrderStatus.PARTIALLY_FILLED.value,
        OrderStatus.UNKNOWN.value,
    }
)
_TERMINAL_ORDER_STATUSES = frozenset(
    {
        OrderStatus.FILLED.value,
        OrderStatus.CANCELED.value,
        OrderStatus.REJECTED.value,
        OrderStatus.EXPIRED.value,
    }
)
_TERMINAL_INTENT_STATUSES = frozenset(
    {
        IntentStatus.EXECUTED.value,
        IntentStatus.CANCELED.value,
        IntentStatus.REJECTED.value,
        IntentStatus.FAILED.value,
    }
)
_REJECT_LOG_DEDUP_S = 60.0


def _utcnow() -> datetime:
    return datetime.now(UTC)


def _mode_value(mode: Mode | str) -> str:
    return mode.value if isinstance(mode, Mode) else str(mode)


def _dec_str(value: Decimal | None) -> str | None:
    return format(value, "f") if value is not None else None


def _intent_payload(intent: Intent) -> dict[str, Any]:
    return {
        "kind": intent.kind.value,
        "symbol": intent.symbol,
        "side": intent.side.value if intent.side is not None else None,
        "order_type": intent.order_type.value if intent.order_type is not None else None,
        "quantity": _dec_str(intent.quantity),
        "quote_amount": _dec_str(intent.quote_amount),
        "price": _dec_str(intent.price),
        "time_in_force": (intent.time_in_force.value if intent.time_in_force is not None else None),
        "purpose": intent.purpose,
        "target": (
            {
                "order_ref": intent.target.order_ref,
                "intent_id": intent.target.intent_id,
            }
            if intent.target is not None
            else None
        ),
        "trigger": (
            {
                "trigger_type": intent.trigger.trigger_type,
                "trigger_price": _dec_str(intent.trigger.trigger_price),
            }
            if intent.trigger is not None
            else None
        ),
        "metadata": dict(intent.metadata),
        "created_at": intent.created_at.isoformat(),
    }


async def stop_runs_and_cancel_orders(
    session_factory: async_sessionmaker[AsyncSession],
    orders: OrderManager,
    clock: Callable[[], datetime],
    mode: Mode | str,
) -> tuple[list[OrderOutcome], list[str]]:
    """Stop every run of ``mode`` and cancel all its orders (engine-wide).

    Shared by the per-pair runtime and the engine itself so an emergency stop
    never depends on any particular pair runtime being available.
    """
    mode_value = _mode_value(mode)
    now = clock()
    async with session_factory() as session:
        runs = list(
            (
                await session.execute(
                    select(StrategyRun).where(
                        StrategyRun.status != RunStatus.STOPPED.value,
                        StrategyRun.mode == mode_value,
                    )
                )
            ).scalars()
        )
        for row in runs:
            row.status = RunStatus.STOPPED.value
            row.status_reason = "emergency_stop"
            row.stopped_at = now
            row.updated_at = now
        await session.commit()
    outcomes = await orders.cancel_all_orders(mode=mode)
    async with session_factory() as session:
        await log_system(
            session,
            level="WARNING",
            source="audit",
            message="emergency_stop",
            detail={
                "mode": mode_value,
                "run_ids": [r.id for r in runs],
                "orders_canceled": len(outcomes),
                "failed_order_ids": [o.order_id for o in outcomes if not o.ok],
            },
        )
        await session.commit()
    return outcomes, [r.id for r in runs]


def _ref_payload(ref: OrderRef) -> dict[str, Any]:
    return {
        "order_id": ref.order_id,
        "client_oid": ref.client_oid,
        "exchange_order_id": ref.exchange_order_id,
    }


def _action_payload(action: ResolvedAction) -> dict[str, Any]:
    if isinstance(action, (PlaceAction, PlacePlanAction)):
        order = action.order
        return {
            "type": "place_plan" if isinstance(action, PlacePlanAction) else "place",
            "intent_id": action.intent_id,
            "order": {
                "symbol": order.symbol,
                "side": order.side.value,
                "order_type": order.order_type.value,
                "price": _dec_str(order.price),
                "quantity": _dec_str(order.quantity),
                "quote_amount": _dec_str(order.quote_amount),
                "time_in_force": order.time_in_force.value,
                "purpose": order.purpose,
                "is_plan": order.is_plan,
                "grid_level_price": _dec_str(order.grid_level_price),
            },
        }
    if isinstance(action, (CancelAction, CancelPlanAction)):
        return {
            "type": "cancel_plan" if isinstance(action, CancelPlanAction) else "cancel",
            "intent_id": action.intent_id,
            "symbol": action.symbol,
            "ref": _ref_payload(action.ref),
        }
    if isinstance(action, ReplaceAction):
        return {
            "type": "replace",
            "intent_id": action.intent_id,
            "symbol": action.symbol,
            "ref": _ref_payload(action.ref),
            "price": _dec_str(action.price),
            "quantity": _dec_str(action.quantity),
        }
    if isinstance(action, ModifyPlanAction):
        return {
            "type": "modify_plan",
            "intent_id": action.intent_id,
            "symbol": action.symbol,
            "ref": _ref_payload(action.ref),
            "price": _dec_str(action.price),
            "quantity": _dec_str(action.quantity),
        }
    if isinstance(action, CancelOrdersAction):
        return {
            "type": "cancel_orders",
            "intent_id": action.intent_id,
            "run_id": action.run_id,
            "symbol": action.symbol,
        }
    return {"type": "unknown", "intent_id": getattr(action, "intent_id", None)}


class StrategyActionError(RuntimeError):
    """Stable business error for strategy lifecycle commands."""

    def __init__(self, code: str, detail: str | None = None) -> None:
        super().__init__(detail or code)
        self.code = code
        self.detail = detail or code


class StrategyRuntime:
    """Event-driven strategy runtime for one symbol."""

    def __init__(
        self,
        session_factory: async_sessionmaker[AsyncSession],
        adapter: Any,
        resolver: IntentResolver,
        orders: OrderManager,
        risk: RiskManager,
        strategy: Any,
        rules: SymbolRules,
        *,
        clock: Callable[[], datetime] = _utcnow,
        eval_interval_s: float = 0.5,
        risk_backoff_s: int = 60,
        exchange_backoff_base_s: float = 2.0,
        exchange_backoff_max_s: float = 60.0,
        quote_usdt_rate_provider: Callable[[], Awaitable[Decimal | None]] | None = None,
        quote_usdt_rate_timeout_s: float = 5.0,
        candle_cache_ttl_s: float = 2.0,
    ) -> None:
        self._session_factory = session_factory
        self._adapter = adapter
        self._resolver = resolver
        self._orders = orders
        self._risk = risk
        self._strategy = strategy
        self._symbol = getattr(strategy, "symbol", rules.symbol)
        self._spec = get_spec(strategy.strategy_type)
        self._rules = rules
        self._clock = clock
        self._eval_interval_s = eval_interval_s
        self._risk_backoff_s = risk_backoff_s
        self._exchange_backoff_base_s = exchange_backoff_base_s
        self._exchange_backoff_max_s = exchange_backoff_max_s
        self._quote_usdt_rate_provider = quote_usdt_rate_provider
        self._quote_usdt_rate_timeout_s = quote_usdt_rate_timeout_s
        self._candle_cache_ttl_s = candle_cache_ttl_s
        # granularity -> (request time, decision time used for the snapshot, raw candles)
        self._candle_cache: dict[str, tuple[datetime, datetime, tuple[Candle, ...]]] = {}
        self._uses_candles = bool(getattr(strategy, "uses_candles", False))
        self.candles_state = CANDLE_STATE_UNKNOWN if self._uses_candles else CANDLE_STATE_NA
        self._candles_error: str | None = None
        self._candles_retry_at: datetime | None = None
        self._candles_lagging = False

        self._degraded = False
        self._eval_lock = asyncio.Lock()
        self._ticker: Ticker | None = None
        self._last_eval: datetime | None = None
        self._risk_backoff: dict[tuple[str, str], datetime] = {}
        self._exchange_reject_count: dict[tuple[str, str], int] = {}
        self._exchange_backoff_until: dict[tuple[str, str], datetime] = {}
        self._last_reject_log: dict[tuple[str, str, str], datetime] = {}

    # ------------------------------------------------------------------
    # lifecycle
    # ------------------------------------------------------------------
    def set_degraded(self, degraded: bool) -> None:
        self._degraded = degraded

    async def active_run(self) -> StrategyRun | None:
        async with self._session_factory() as session:
            stmt = (
                select(StrategyRun)
                .where(
                    StrategyRun.status != RunStatus.STOPPED.value,
                    StrategyRun.symbol == self._symbol,
                )
                .order_by(
                    StrategyRun.created_at.desc(),
                    StrategyRun.started_at.desc(),
                    StrategyRun.id.desc(),
                )
                .limit(1)
            )
            return (await session.execute(stmt)).scalars().first()

    async def _resolve_run(self, run_id: str | None) -> StrategyRun | None:
        if run_id is None:
            return await self.active_run()
        async with self._session_factory() as session:
            run = await session.get(StrategyRun, run_id)
        if run is None or run.symbol != self._symbol:
            return None
        return run

    async def refresh_balances(self, mode: Mode | str) -> AccountSnapshot:
        mode_value = _mode_value(mode)
        snapshot = await self._adapter.account_snapshot()
        now = self._clock()
        async with self._session_factory() as session:
            rows = {
                row.asset: row
                for row in (
                    await session.execute(select(BalanceRow).where(BalanceRow.mode == mode_value))
                ).scalars()
            }
            for balance in snapshot.balances:
                row = rows.get(balance.asset)
                if row is None:
                    session.add(
                        BalanceRow(
                            mode=mode_value,
                            asset=balance.asset,
                            available=balance.available,
                            frozen=balance.frozen,
                            updated_at=now,
                        )
                    )
                else:
                    row.available = balance.available
                    row.frozen = balance.frozen
                    row.updated_at = now
            await session.commit()
        return snapshot

    async def start(
        self,
        params: Any,
        mode: Mode | str,
        symbol: str,
    ) -> str:
        mode_value = _mode_value(mode)
        if symbol != self._symbol:
            raise StrategyActionError("invalid_request", f"运行器只服务交易对 {self._symbol}")
        if isinstance(params, dict):
            try:
                params = self._spec.parse_params(params)
            except (TypeError, ValueError) as exc:
                raise StrategyActionError("invalid_params", str(exc)) from exc
        elif params is None:
            raise StrategyActionError("invalid_params", "缺少策略参数")
        existing = await self.active_run()
        if existing is not None:
            raise StrategyActionError(
                "strategy_running",
                f"交易对 {self._symbol} 已有活动策略（{existing.id}，状态 {existing.status}）",
            )
        if self._ticker is None or self._ticker.symbol != symbol:
            raise StrategyActionError("missing_market_data", "缺少最新行情，无法启动策略")

        # Cancel any leftover non-terminal orders for this mode/symbol first.
        await self._orders.cancel_all_orders(mode=mode, symbol=symbol)

        now = self._clock()
        run_id = str(uuid4())
        async with self._session_factory() as session:
            session.add(
                StrategyRun(
                    id=run_id,
                    strategy_type=self._strategy.strategy_type,
                    symbol=symbol,
                    mode=mode_value,
                    params_json=params.to_dict(),
                    status=RunStatus.RUNNING.value,
                    status_reason=None,
                    created_at=now,
                    started_at=now,
                    updated_at=now,
                )
            )
            await log_system(
                session,
                level="info",
                source="strategy",
                message="strategy_started",
                detail={"run_id": run_id, "symbol": symbol, "mode": mode_value},
            )
            await session.commit()
        await self.refresh_balances(mode)
        self._reset_candle_state()
        await self.evaluate(force=True)
        return run_id

    async def pause(self, run_id: str | None = None) -> str | None:
        run = await self._resolve_run(run_id)
        if run is None or run.status != RunStatus.RUNNING.value:
            return None
        now = self._clock()
        async with self._session_factory() as session:
            row = await session.get(StrategyRun, run.id)
            if row is None or row.status != RunStatus.RUNNING.value:
                return None
            row.status = RunStatus.PAUSED.value
            row.updated_at = now
            await log_system(
                session,
                level="info",
                source="strategy",
                message="strategy_paused",
                detail={"run_id": row.id},
            )
            await session.commit()
        self._reset_candle_state()
        return run.id

    async def resume(self, run_id: str | None = None) -> str | None:
        run = await self._resolve_run(run_id)
        if run is None or run.status != RunStatus.PAUSED.value:
            return None
        now = self._clock()
        async with self._session_factory() as session:
            row = await session.get(StrategyRun, run.id)
            if row is None or row.status != RunStatus.PAUSED.value:
                return None
            row.status = RunStatus.RUNNING.value
            row.updated_at = now
            await log_system(
                session,
                level="info",
                source="strategy",
                message="strategy_resumed",
                detail={"run_id": row.id},
            )
            await session.commit()
        await self.refresh_balances(run.mode)
        self._reset_candle_state()
        await self.evaluate(force=True)
        return run.id

    async def stop(self, run_id: str | None = None) -> str | None:
        run = await self._resolve_run(run_id)
        if run is None or run.status == RunStatus.STOPPED.value:
            return None
        # Wait for an in-flight evaluation to finish placing before marking the
        # run stopped and canceling, so it cannot commit an order afterwards.
        async with self.evaluation_guard():
            now = self._clock()
            async with self._session_factory() as session:
                row = await session.get(StrategyRun, run.id)
                if row is None or row.status == RunStatus.STOPPED.value:
                    return None
                row.status = RunStatus.STOPPED.value
                row.status_reason = "stopped"
                row.stopped_at = now
                row.updated_at = now
                await log_system(
                    session,
                    level="info",
                    source="strategy",
                    message="strategy_stopped",
                    detail={"run_id": row.id},
                )
                await session.commit()
            # Mark the run stopped before canceling so concurrent exchange events
            # cannot trigger a fresh evaluation that re-places the canceled levels.
            action = CancelOrdersAction(intent_id=str(uuid4()), run_id=run.id, symbol=run.symbol)
            await self._orders.cancel_run_orders(action, mode=run.mode)
        self._clear_run_backoff(run.id)
        self._reset_candle_state()
        return run.id

    async def emergency_stop(self, mode: Mode | str) -> list[OrderOutcome]:
        async with self.evaluation_guard():
            outcomes, run_ids = await stop_runs_and_cancel_orders(
                self._session_factory, self._orders, self._clock, mode
            )
        for run_id in run_ids:
            self._clear_run_backoff(run_id)
        return outcomes

    def clear_run_backoff(self, run_id: str) -> None:
        """Drop in-memory failure backoff for a run stopped by the engine."""
        self._clear_run_backoff(run_id)

    async def ack_guard(self, run_id: str | None = None) -> str | None:
        run = await self._resolve_run(run_id)
        if run is None or run.status not in (
            RunStatus.GUARD_TRIGGERED.value,
            RunStatus.NEEDS_ATTENTION.value,
        ):
            return None
        now = self._clock()
        action = CancelOrdersAction(intent_id=str(uuid4()), run_id=run.id, symbol=run.symbol)
        await self._orders.cancel_run_orders(action, mode=run.mode)
        async with self._session_factory() as session:
            row = await session.get(StrategyRun, run.id)
            if row is None or row.status == RunStatus.STOPPED.value:
                return None
            row.status = RunStatus.STOPPED.value
            row.status_reason = "acknowledged"
            row.stopped_at = now
            row.updated_at = now
            await log_system(
                session,
                level="info",
                source="strategy",
                message="guard_acknowledged",
                detail={"run_id": row.id},
            )
            await session.commit()
        self._clear_run_backoff(run.id)
        return run.id

    async def resume_after_restart(self, mode: Mode | str, reconcile_ok: bool) -> None:
        run = await self.active_run()
        if run is None or run.status != RunStatus.RUNNING.value:
            return
        if not reconcile_ok:
            await self.mark_needs_attention(run, "reconcile_failed")
            return
        await self.refresh_balances(mode)
        await self.evaluate(force=True)

    # ------------------------------------------------------------------
    # events
    # ------------------------------------------------------------------
    async def on_market(self, ticker: Ticker) -> None:
        self._ticker = ticker
        run = await self.active_run()
        if run is not None and run.status == RunStatus.RUNNING.value:
            await self.evaluate(force=False)

    async def on_order_event(self, state: Any, mode: Mode | str) -> None:
        await self._orders.apply_order_state(state, mode=mode)
        await self.refresh_balances(mode)
        await self._clear_risk_backoff_for_order(state.client_oid)
        await self.evaluate(force=True)

    async def on_fill_event(self, fill: Any, mode: Mode | str) -> None:
        await self._orders.apply_fill(fill, mode=mode)
        await self.refresh_balances(mode)
        await self._clear_risk_backoff_for_order(fill.client_oid)
        await self.evaluate(force=True)

    # ------------------------------------------------------------------
    # evaluation
    # ------------------------------------------------------------------
    async def evaluate(self, *, force: bool = False) -> None:
        # Market ticks, fill events and the periodic loop can all trigger an
        # evaluation; serialize them so two plans never place the same level.
        async with self._eval_lock:
            await self._evaluate_locked(force=force)

    @asynccontextmanager
    async def evaluation_guard(self):
        """Hold this pair's evaluation lock.

        Engine-wide stops acquire it so an in-flight evaluation (including
        order submission and acknowledgment) settles before orders are canceled
        and the stop reports success.
        """
        async with self._eval_lock:
            yield

    async def _evaluate_locked(self, *, force: bool = False) -> None:
        if self._degraded:
            return
        run = await self.active_run()
        if run is None or run.status != RunStatus.RUNNING.value:
            return
        now = self._clock()
        if (
            not force
            and self._last_eval is not None
            and (now - self._last_eval).total_seconds() < self._eval_interval_s
        ):
            return
        self._last_eval = now
        view = await self._build_view(run)
        decision = self._strategy.plan(view)
        if decision.guard_triggered:
            intents = decision.intents or (
                Intent(
                    id=str(uuid4()),
                    strategy_run_id=run.id,
                    created_at=now,
                    kind=IntentKind.CANCEL_ORDERS,
                    symbol=run.symbol,
                    purpose="guard",
                ),
            )
            # A guard pass only cancels orders, so it never needs a USDT rate.
            for intent in intents:
                await self._handle_intent(run, intent, force=True)
            await self._mark_guard_triggered(run, view.last_price)
            return
        if not decision.intents:
            return
        # Resolve the quote-currency rate once per evaluation pass, right
        # before an order is priced, so a moved market is picked up instead
        # of reusing the rate captured when the runner started.  A cancel-only
        # pass never prices an order and must not query the rate provider.
        quote_usdt_rate: Decimal | None = None
        if any(intent.kind is IntentKind.PLACE_ORDER for intent in decision.intents):
            quote_usdt_rate = await self._current_quote_usdt_rate()
        for intent in decision.intents:
            if run.status != RunStatus.RUNNING.value:
                break
            await self._handle_intent(run, intent, force=force, quote_usdt_rate=quote_usdt_rate)

    async def mark_needs_attention(self, run: StrategyRun, reason: str) -> None:
        now = self._clock()
        async with self._session_factory() as session:
            row = await session.get(StrategyRun, run.id)
            if row is None:
                return
            row.status = RunStatus.NEEDS_ATTENTION.value
            row.status_reason = reason
            row.updated_at = now
            await log_system(
                session,
                level="WARNING",
                source="strategy",
                message="needs_attention",
                detail={"run_id": row.id, "reason": reason},
            )
            await session.commit()
        run.status = RunStatus.NEEDS_ATTENTION.value
        run.status_reason = reason

    async def _mark_guard_triggered(self, run: StrategyRun, last_price: Decimal | None) -> None:
        now = self._clock()
        async with self._session_factory() as session:
            row = await session.get(StrategyRun, run.id)
            if row is None:
                return
            row.status = RunStatus.GUARD_TRIGGERED.value
            row.status_reason = "guard_triggered"
            row.updated_at = now
            await log_system(
                session,
                level="WARNING",
                source="strategy",
                message="guard_triggered",
                detail={"run_id": row.id, "last_price": _dec_str(last_price)},
            )
            await session.commit()
        run.status = RunStatus.GUARD_TRIGGERED.value
        run.status_reason = "guard_triggered"

    async def _handle_intent(
        self,
        run: StrategyRun,
        intent: Intent,
        *,
        force: bool,
        quote_usdt_rate: Decimal | None = None,
    ) -> None:
        now = self._clock()
        key = (run.id, intent.purpose)
        if not force:
            risk_until = self._risk_backoff.get(key)
            if risk_until is not None and now < risk_until:
                return
        exchange_until = self._exchange_backoff_until.get(key)
        if exchange_until is not None and now < exchange_until:
            return

        async with self._session_factory() as session:
            session.add(
                IntentRow(
                    id=intent.id,
                    run_id=run.id,
                    created_at=intent.created_at,
                    kind=intent.kind.value,
                    symbol=intent.symbol,
                    side=intent.side.value if intent.side is not None else None,
                    order_type=(intent.order_type.value if intent.order_type is not None else None),
                    quote_amount=intent.quote_amount,
                    quantity=intent.quantity,
                    price=intent.price,
                    payload_json=_intent_payload(intent),
                    status=IntentStatus.RECEIVED.value,
                )
            )
            await session.commit()

        context = await self._build_context(run, quote_usdt_rate=quote_usdt_rate)
        resolution = self._resolver.resolve(intent, context)
        if resolution.rejected is not None:
            rejected = resolution.rejected
            await self._update_intent_row(
                intent.id,
                status=IntentStatus.REJECTED.value,
                reject_code=rejected.code,
                reject_detail=rejected.detail,
            )
            await self._log_rejection_once(
                run.id, intent.purpose, rejected.code, rejected.detail, intent_id=intent.id
            )
            if rejected.code == "insufficient_available_balance":
                self._risk_backoff[key] = now + timedelta(seconds=self._risk_backoff_s)
            else:
                await self.mark_needs_attention(run, f"{rejected.code}: {rejected.detail}")
            return

        await self._update_intent_row(
            intent.id,
            status=IntentStatus.SUBMITTED.value,
            resolved_json={"actions": [_action_payload(a) for a in resolution.actions]},
        )
        outcome = await self._execute_actions(run, resolution)
        await self._handle_outcome(run, intent, outcome)

    async def _execute_actions(self, run: StrategyRun, resolution: Resolution) -> OrderOutcome:
        mode = Mode(run.mode)
        ticker = self._ticker_for(run)
        last = ticker.last if ticker is not None else None
        outcomes: list[OrderOutcome] = []
        for action in resolution.actions:
            outcome: OrderOutcome
            if isinstance(action, (PlaceAction, PlacePlanAction)):
                reference = action.order.price if action.order.price is not None else last
                outcome = await self._orders.place(
                    action,
                    run_id=run.id,
                    mode=mode,
                    reference_price=reference,
                    require_running_run=True,
                )
            elif isinstance(action, (CancelAction, CancelPlanAction)):
                outcome = await self._orders.cancel(action, mode=mode)
            elif isinstance(action, ReplaceAction):
                reference = action.price if action.price is not None else last
                outcome = await self._orders.replace(
                    action, run_id=run.id, mode=mode, reference_price=reference
                )
            elif isinstance(action, ModifyPlanAction):
                reference = action.price if action.price is not None else last
                outcome = await self._orders.modify_plan(
                    action, mode=mode, reference_price=reference
                )
            elif isinstance(action, CancelOrdersAction):
                sub = await self._orders.cancel_run_orders(action, mode=mode)
                failed = [item for item in sub if not item.ok]
                if failed:
                    outcome = failed[0]
                elif sub:
                    outcome = OrderOutcome(True, status=sub[-1].status)
                else:
                    outcome = OrderOutcome(True)
            else:
                outcome = OrderOutcome(
                    False, error_code="invalid_request", error_message="unsupported action"
                )
            outcomes.append(outcome)
        failed = [item for item in outcomes if not item.ok]
        if failed:
            return failed[0]
        if outcomes:
            last_ok = outcomes[-1]
            return OrderOutcome(True, order_id=last_ok.order_id, status=last_ok.status)
        return OrderOutcome(True)

    async def _handle_outcome(
        self, run: StrategyRun, intent: Intent, outcome: OrderOutcome
    ) -> None:
        now = self._clock()
        key = (run.id, intent.purpose)
        if outcome.ok:
            self._risk_backoff.pop(key, None)
            self._exchange_reject_count.pop(key, None)
            self._exchange_backoff_until.pop(key, None)
            if intent.kind is IntentKind.CANCEL_ORDERS or (
                outcome.status is not None and outcome.status.value in _TERMINAL_ORDER_STATUSES
            ):
                await self._update_intent_row(
                    intent.id,
                    status=IntentStatus.EXECUTED.value,
                    only_if_not_terminal=True,
                )
            return
        code = outcome.error_code or "unknown"
        detail = outcome.error_message or ""
        if code == "transport_unknown":
            # Order stays UNKNOWN/active; wait for reconciliation to settle it.
            return
        if code.startswith("risk_"):
            self._risk_backoff[key] = now + timedelta(seconds=self._risk_backoff_s)
            await self._update_intent_row(
                intent.id,
                status=IntentStatus.REJECTED.value,
                reject_code=code,
                reject_detail=detail,
            )
            await self._log_rejection_once(
                run.id, intent.purpose, code, detail, intent_id=intent.id
            )
            return
        count = self._exchange_reject_count.get(key, 0) + 1
        self._exchange_reject_count[key] = count
        backoff = min(self._exchange_backoff_base_s * (2**count), self._exchange_backoff_max_s)
        self._exchange_backoff_until[key] = now + timedelta(seconds=backoff)
        await self._update_intent_row(
            intent.id,
            status=IntentStatus.FAILED.value,
            reject_code=code,
            reject_detail=detail,
        )
        await self._log_rejection_once(run.id, intent.purpose, code, detail, intent_id=intent.id)
        if count >= 3:
            await self.mark_needs_attention(run, f"exchange_rejections: {code}: {detail}")

    # ------------------------------------------------------------------
    # helpers
    # ------------------------------------------------------------------
    def _ticker_for(self, run: StrategyRun) -> Ticker | None:
        if self._ticker is not None and self._ticker.symbol == run.symbol:
            return self._ticker
        return None

    def _clear_run_backoff(self, run_id: str) -> None:
        for mapping in (
            self._risk_backoff,
            self._exchange_reject_count,
            self._exchange_backoff_until,
            self._last_reject_log,
        ):
            for key in [k for k in mapping if k[0] == run_id]:
                mapping.pop(key, None)

    async def _clear_risk_backoff_for_order(self, client_oid: str) -> None:
        async with self._session_factory() as session:
            row = (
                await session.execute(select(Order).where(Order.client_oid == client_oid))
            ).scalar_one_or_none()
        if row is None or row.run_id is None:
            return
        for key in [k for k in self._risk_backoff if k[0] == row.run_id]:
            self._risk_backoff.pop(key, None)

    async def _current_quote_usdt_rate(self) -> Decimal | None:
        """Return the quote-currency→USDT rate for the current order pass.

        The provider is queried when orders are about to be placed, so a rate
        captured at startup is never reused indefinitely.  A missing, slow or
        invalid quote yields ``None`` and the resolver defers the USDT
        minimum to the exchange rules instead of hard-rejecting on stale data.
        """
        provider = self._quote_usdt_rate_provider
        if provider is None:
            return None
        try:
            value = await asyncio.wait_for(provider(), timeout=self._quote_usdt_rate_timeout_s)
        except Exception:  # noqa: BLE001 - unknown rate defers to exchange rules
            return None
        if value is None:
            return None
        try:
            rate = to_decimal(value)
        except (TypeError, ValueError, ArithmeticError):
            return None
        if not rate.is_finite() or rate <= Decimal("0"):
            return None
        return rate

    async def _build_context(
        self, run: StrategyRun, *, quote_usdt_rate: Decimal | None = None
    ) -> ResolveContext:
        balances = await self._load_balances(run.mode)
        async with self._session_factory() as session:
            orders = list(
                (await session.execute(select(Order).where(Order.run_id == run.id))).scalars()
            )
        refs: dict[str, OrderRef] = {}
        for row in orders:
            ref = OrderRef(
                order_id=row.id,
                client_oid=row.client_oid,
                exchange_order_id=row.exchange_order_id,
            )
            if row.intent_id:
                refs[row.intent_id] = ref
            if row.purpose and row.status in _ACTIVE_ORDER_STATUSES:
                refs[row.purpose] = ref
        ticker = self._ticker_for(run)
        return ResolveContext(
            run_id=run.id,
            mode=Mode(run.mode),
            rules=self._rules,
            capabilities=self._adapter.capabilities,
            balances=balances,
            refs=refs,
            last_price=ticker.last if ticker is not None else None,
            quote_usdt_rate=quote_usdt_rate,
        )

    async def _load_balances(self, mode_value: str) -> AccountSnapshot:
        async with self._session_factory() as session:
            rows = list(
                (
                    await session.execute(select(BalanceRow).where(BalanceRow.mode == mode_value))
                ).scalars()
            )
        return AccountSnapshot(
            balances=tuple(
                Balance(
                    asset=row.asset,
                    available=to_decimal(row.available),
                    frozen=to_decimal(row.frozen),
                )
                for row in rows
            ),
            fetched_at=self._clock(),
        )

    async def _build_view(self, run: StrategyRun) -> StrategyView:
        params = self._spec.parse_params(run.params_json or {})
        async with self._session_factory() as session:
            orders = list(
                (
                    await session.execute(
                        select(Order)
                        .where(Order.run_id == run.id)
                        .order_by(Order.created_at, Order.id)
                    )
                ).scalars()
            )
            fills = list(
                (
                    await session.execute(
                        select(FillRow)
                        .join(Order, FillRow.order_id == Order.id)
                        .where(Order.run_id == run.id)
                        .order_by(FillRow.filled_at, FillRow.id)
                    )
                ).scalars()
            )
        order_level = {row.id: row.grid_level_price for row in orders}
        order_views = tuple(
            OrderView(
                id=row.id,
                client_oid=row.client_oid,
                purpose=row.purpose or "",
                side=Side(row.side),
                price=row.price,
                quantity=to_decimal(row.quantity),
                filled_qty=to_decimal(row.filled_qty),
                avg_fill_price=(
                    to_decimal(row.avg_fill_price)
                    if row.avg_fill_price is not None
                    else Decimal("0")
                ),
                status=OrderStatus(row.status),
                grid_level_price=row.grid_level_price,
                is_plan=bool(row.is_plan),
                created_at=row.created_at,
            )
            for row in orders
        )
        fill_views = tuple(
            FillView(
                order_id=row.order_id,
                side=Side(row.side),
                price=to_decimal(row.price),
                quantity=to_decimal(row.quantity),
                fee=to_decimal(row.fee),
                fee_currency=row.fee_currency or "",
                grid_level_price=order_level.get(row.order_id),
                filled_at=row.filled_at,
            )
            for row in fills
        )
        ticker = self._ticker_for(run)
        candles = await self._candles_for(params)
        return StrategyView(
            run_id=run.id,
            symbol=run.symbol,
            status=RunStatus(run.status),
            params=params,
            tick_size=self._rules.price_tick,
            quantity_precision=self._rules.quantity_precision,
            last_price=ticker.last if ticker is not None else None,
            best_bid=ticker.bid if ticker is not None else None,
            best_ask=ticker.ask if ticker is not None else None,
            orders=order_views,
            fills=fill_views,
            candles=candles,
        )

    async def _candles_for(self, params: Any) -> tuple[Candle, ...]:
        """Fetch closed candles with TTL, settle delay, boundary check and failure state."""
        if not getattr(self._strategy, "uses_candles", False):
            return ()
        granularity = getattr(params, "granularity", None)
        if not isinstance(granularity, str) or not granularity:
            return ()
        limit = int(getattr(params, "candle_limit", 200))
        now = self._clock()
        decision_at = now - timedelta(seconds=CANDLE_SETTLE_S)
        ttl = CANDLE_1DAY_TTL_S if granularity == "1day" else self._candle_cache_ttl_s
        cached = self._candle_cache.get(granularity)
        if cached is not None:
            requested_at, as_of, cached_candles = cached
            if (
                ttl > 0
                and (now - requested_at).total_seconds() < ttl
                and not candle_boundary_crossed(granularity, as_of, decision_at)
            ):
                await self._set_candles_state(CANDLE_STATE_OK, granularity, error=None)
                return closed_candles(cached_candles, granularity, decision_at)
        if self._candles_retry_at is not None and now < self._candles_retry_at:
            # Failure backoff: do not issue another request until retry_at.
            if self._candles_lagging:
                await self._set_candles_state(
                    CANDLE_STATE_STALE,
                    granularity,
                    error=self._candles_error or "K 线数据滞后",
                )
                return ()
            return await self._candles_failure_fallback(
                cached, granularity, decision_at, self._candles_error or "K 线取数退避中"
            )
        # A slow response can be delivered after a candle's close time while
        # still carrying the pre-close snapshot.  Judge the data by when the
        # request started, never by when it came back: a candle that was not
        # closed at decision time stays excluded, and caching the decision time
        # makes the next evaluation immediately refetch once the settle boundary
        # is crossed instead of treating the partial snapshot as final.
        requested_at = self._clock()
        decision_at = requested_at - timedelta(seconds=CANDLE_SETTLE_S)
        try:
            raw = await self._adapter.candles(self._symbol, granularity, limit)
        except Exception as exc:  # noqa: BLE001 - transient market-data failures skip the next plan
            return await self._candles_failed(cached, granularity, decision_at, str(exc))
        candles = tuple(raw)
        if not candles:
            return await self._candles_failed(
                cached, granularity, decision_at, "K 线接口返回空数据"
            )
        expected_close = latest_candle_close_at_or_before(granularity, decision_at)
        if expected_close is not None and not any(
            candle_close_time(candle.ts, granularity) == expected_close for candle in candles
        ):
            # The exchange answered but still lacks the candle that should
            # already have closed: treat the data as stale, emit no signal and
            # retry after the backoff instead of trusting older candles.
            self._candles_lagging = True
            self._candles_error = "K 线数据滞后：缺少最新已收盘 K 线"
            self._candles_retry_at = self._clock() + timedelta(seconds=CANDLE_RETRY_BACKOFF_S)
            await self._set_candles_state(
                CANDLE_STATE_STALE, granularity, error=self._candles_error
            )
            return ()
        self._candle_cache[granularity] = (requested_at, decision_at, candles)
        self._candles_retry_at = None
        self._candles_error = None
        self._candles_lagging = False
        await self._set_candles_state(CANDLE_STATE_OK, granularity, error=None)
        return closed_candles(candles, granularity, decision_at)

    async def _candles_failed(
        self,
        cached: tuple[datetime, datetime, tuple[Candle, ...]] | None,
        granularity: str,
        decision_at: datetime,
        error: str,
    ) -> tuple[Candle, ...]:
        self._candles_error = error
        self._candles_lagging = False
        self._candles_retry_at = self._clock() + timedelta(seconds=CANDLE_RETRY_BACKOFF_S)
        return await self._candles_failure_fallback(cached, granularity, decision_at, error)

    async def _candles_failure_fallback(
        self,
        cached: tuple[datetime, datetime, tuple[Candle, ...]] | None,
        granularity: str,
        decision_at: datetime,
        error: str,
    ) -> tuple[Candle, ...]:
        if cached is not None:
            _requested_at, as_of, cached_candles = cached
            if not candle_boundary_crossed(granularity, as_of, decision_at):
                await self._set_candles_state(CANDLE_STATE_STALE, granularity, error=error)
                return closed_candles(cached_candles, granularity, decision_at)
        await self._set_candles_state(CANDLE_STATE_ERROR, granularity, error=error)
        return ()

    async def _set_candles_state(self, state: str, granularity: str, *, error: str | None) -> None:
        if state == self.candles_state:
            return
        self.candles_state = state
        label = "日线" if granularity == "1day" else f"{granularity} K 线"
        if state == CANDLE_STATE_OK:
            level, message = "info", f"{label}数据恢复正常"
        elif state == CANDLE_STATE_STALE:
            level, message = "warning", f"{label}数据延迟"
        else:
            level, message = "warning", f"{label}数据不可用"
        await self._log(
            level=level,
            source="market",
            message=message,
            detail={
                "symbol": self._symbol,
                "granularity": granularity,
                "state": state,
                "error": error,
            },
        )

    def _reset_candle_state(self) -> None:
        """Forget the previous evaluation's candle conclusion on lifecycle changes."""
        if not self._uses_candles:
            self.candles_state = CANDLE_STATE_NA
            return
        self.candles_state = CANDLE_STATE_UNKNOWN
        self._candles_error = None
        self._candles_retry_at = None
        self._candles_lagging = False

    async def _update_intent_row(
        self,
        intent_id: str,
        *,
        status: str,
        reject_code: str | None = None,
        reject_detail: str | None = None,
        resolved_json: dict[str, Any] | None = None,
        only_if_not_terminal: bool = False,
    ) -> None:
        async with self._session_factory() as session:
            row = await session.get(IntentRow, intent_id)
            if row is None:
                return
            if only_if_not_terminal and row.status in _TERMINAL_INTENT_STATUSES:
                return
            row.status = status
            if reject_code is not None:
                row.reject_code = reject_code
            if reject_detail is not None:
                row.reject_detail = reject_detail
            if resolved_json is not None:
                row.resolved_json = resolved_json
            await session.commit()

    async def _log(
        self,
        *,
        level: str,
        source: str,
        message: str,
        detail: dict[str, Any] | None = None,
    ) -> None:
        async with self._session_factory() as session:
            await log_system(session, level=level, source=source, message=message, detail=detail)
            await session.commit()

    async def _log_rejection_once(
        self,
        run_id: str,
        purpose: str,
        code: str,
        detail: str,
        *,
        intent_id: str,
    ) -> None:
        now = self._clock()
        key = (run_id, purpose, code)
        last = self._last_reject_log.get(key)
        if last is not None and (now - last).total_seconds() < _REJECT_LOG_DEDUP_S:
            return
        self._last_reject_log[key] = now
        await self._log(
            level="WARNING",
            source="strategy",
            message="intent_rejected",
            detail={
                "run_id": run_id,
                "intent_id": intent_id,
                "purpose": purpose,
                "code": code,
                "detail": detail,
            },
        )
