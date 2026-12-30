"""Command queue consumer: claims web commands and runs handlers in the engine process."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable
from contextlib import suppress
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from typing import TYPE_CHECKING, Any
from uuid import uuid4

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError

from gridbot.db.defaults import DEFAULT_LIMITS
from gridbot.db.logs import log_system
from gridbot.db.models import (
    Command,
    ExchangeCredential,
    FeeSnapshot,
    Order,
    PairStatus,
    RiskLimitsRow,
    StrategyConfig,
    StrategyRun,
)
from gridbot.domain.symbols import normalize_symbol
from gridbot.domain.types import (
    CancelAction,
    CancelPlanAction,
    Mode,
    OrderRef,
    RunStatus,
)
from gridbot.execution.protocol import (
    ExchangeRejected,
    ExchangeTransportError,
    RateLimitError,
)
from gridbot.risk.manager import RiskLimits
from gridbot.security import decrypt_payload, load_fernet, mask_key
from gridbot.strategy.registry import StrategyTypeUnavailableError, get_spec

if TYPE_CHECKING:
    from gridbot.engine.app import Engine

logger = logging.getLogger(__name__)

ACTIVE_RUN_STATUSES = (RunStatus.RUNNING.value, RunStatus.PAUSED.value)
NON_STOPPED_RUN_STATUSES = (
    RunStatus.RUNNING.value,
    RunStatus.PAUSED.value,
    RunStatus.GUARD_TRIGGERED.value,
    RunStatus.NEEDS_ATTENTION.value,
)


def _utcnow() -> datetime:
    return datetime.now(UTC)


class CommandFailed(Exception):
    """Business failure of a command; carried into the command row error/result."""

    def __init__(self, error: str, result: dict[str, Any] | None = None) -> None:
        super().__init__(error)
        self.error = error
        self.result = result


def _optional_run_id(payload: dict[str, Any]) -> str | None:
    value = payload.get("run_id")
    if value is None:
        return None
    if not isinstance(value, str) or not value:
        raise CommandFailed("invalid_request")
    return value


def _parse_limit(payload: dict[str, Any], key: str) -> Decimal:
    try:
        value = Decimal(str(payload[key]))
    except (KeyError, TypeError, InvalidOperation) as exc:
        raise CommandFailed("invalid_limits") from exc
    if not value.is_finite():
        raise CommandFailed("invalid_limits")
    return value


def _limits_dict(limits: RiskLimits | Any) -> dict[str, Any]:
    return {
        "per_order_cap": str(limits.per_order_cap),
        "exposure_cap": str(limits.exposure_cap),
        "buy_cumulative_cap": str(limits.buy_cumulative_cap),
        "window_hours": int(limits.window_hours),
    }


class CommandConsumer:
    """Polls the commands table, executes one command at a time, and records the result."""

    def __init__(self, engine: Engine, *, poll_s: float | None = None) -> None:
        self._engine = engine
        self._poll_s = float(engine.settings.command_poll_s if poll_s is None else poll_s)
        self._clock = getattr(engine, "_clock", _utcnow)
        self._task: asyncio.Task[None] | None = None
        self._stop_event: asyncio.Event | None = None
        self._handlers: dict[str, Callable[[dict[str, Any]], Awaitable[dict[str, Any]]]] = {
            "add_pair": self._add_pair,
            "start_strategy": self._start_strategy,
            "pause_strategy": self._pause_strategy,
            "resume_strategy": self._resume_strategy,
            "stop_strategy": self._stop_strategy,
            "ack_guard": self._ack_guard,
            "emergency_stop": self._emergency_stop,
            "update_strategy_config": self._update_strategy_config,
            "update_limits": self._update_limits,
            "cancel_order": self._cancel_order,
            "cancel_all_orders": self._cancel_all_orders,
            "switch_mode": self._switch_mode,
            "update_credentials": self._update_credentials,
            "refresh_fees": self._refresh_fees,
        }

    # ------------------------------------------------------------------
    # lifecycle
    # ------------------------------------------------------------------
    async def start(self) -> None:
        if self._task is not None and not self._task.done():
            return
        await self.reset_processing_on_startup()
        self._stop_event = asyncio.Event()
        self._task = asyncio.create_task(self._loop(), name="command-consumer")

    async def stop(self) -> None:
        task, self._task = self._task, None
        if self._stop_event is not None:
            self._stop_event.set()
        if task is not None:
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task

    async def _loop(self) -> None:
        while True:
            try:
                processed = await self.poll_once()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("command poll failed")
                processed = 0
            if processed:
                continue
            await asyncio.sleep(self._poll_s)

    async def reset_processing_on_startup(self) -> int:
        """Return processing rows left by a previous process to pending."""
        session_factory = self._engine.session_factory
        if session_factory is None:
            return 0
        async with session_factory() as session:
            rows = list(
                (
                    await session.execute(select(Command).where(Command.status == "processing"))
                ).scalars()
            )
            for row in rows:
                row.status = "pending"
                row.started_at = None
            await session.commit()
        return len(rows)

    # ------------------------------------------------------------------
    # polling
    # ------------------------------------------------------------------
    async def poll_once(self) -> int:
        claimed = await self._claim()
        if claimed is None:
            return 0
        command_id, command_type, payload = claimed
        handler = self._handlers.get(command_type)
        result: dict[str, Any] | None = None
        error: str | None = None
        failed = False
        if handler is None:
            failed, error = True, "unknown_command"
        else:
            try:
                result = await handler(payload)
            except CommandFailed as exc:
                failed, error, result = True, exc.error, exc.result
            except Exception as exc:  # noqa: BLE001 - handler failures are recorded on the command row
                failed = True
                if command_type == "update_credentials":
                    error = "invalid_credentials"
                else:
                    error = str(exc) or type(exc).__name__
        await self._finish(
            command_id,
            command_type,
            failed=failed,
            error=error,
            result=result,
        )
        if failed:
            await self._log_failure(command_id, command_type, error)
        return 1

    async def _claim(self) -> tuple[str, str, dict[str, Any]] | None:
        session_factory = self._engine.session_factory
        if session_factory is None:
            return None
        async with session_factory() as session:
            row = (
                (
                    await session.execute(
                        select(Command)
                        .where(Command.status == "pending")
                        .order_by(Command.created_at, Command.id)
                        .with_for_update(skip_locked=True)
                        .limit(1)
                    )
                )
                .scalars()
                .first()
            )
            if row is None:
                await session.rollback()
                return None
            claimed = (row.id, row.type, dict(row.payload_json or {}))
            row.status = "processing"
            row.started_at = self._now()
            await session.commit()
        return claimed

    async def _finish(
        self,
        command_id: str,
        command_type: str,
        *,
        failed: bool,
        error: str | None,
        result: dict[str, Any] | None,
    ) -> None:
        session_factory = self._engine.session_factory
        if session_factory is None:
            return
        async with session_factory() as session:
            row = await session.get(Command, command_id)
            if row is None:
                return
            row.status = "failed" if failed else "done"
            row.error = error
            row.result_json = result
            row.finished_at = self._now()
            if command_type == "update_credentials":
                # Never retain encrypted credential material in the queue table.
                row.payload_json = None
            await session.commit()

    async def _log_failure(self, command_id: str, command_type: str, error: str | None) -> None:
        session_factory = self._engine.session_factory
        if session_factory is None:
            return
        async with session_factory() as session:
            await log_system(
                session,
                level="ERROR",
                source="command",
                message="command_failed",
                detail={
                    "command_id": command_id,
                    "type": command_type,
                    "error": error,
                },
            )
            await session.commit()

    # ------------------------------------------------------------------
    # helpers
    # ------------------------------------------------------------------
    def _now(self) -> datetime:
        return self._clock()

    def _command_symbol(self, payload: dict[str, Any]) -> str:
        raw = payload.get("symbol")
        if raw is None or raw == "":
            default = self._engine._default_pair()
            return default or self._engine.symbol
        if not isinstance(raw, str):
            raise CommandFailed("invalid_symbol_format")
        try:
            return normalize_symbol(raw)
        except ValueError as exc:
            raise CommandFailed("invalid_symbol_format", result={"detail": str(exc)}) from exc

    async def _config(self, symbol: str) -> StrategyConfig:
        session_factory = self._engine.session_factory
        if session_factory is None:
            raise CommandFailed("engine_not_ready")
        async with session_factory() as session:
            row = await session.get(StrategyConfig, symbol)
        if row is None:
            raise CommandFailed("pair_not_found", result={"detail": f"交易对 {symbol} 不存在"})
        return row

    def _pair_runtime(self, symbol: str) -> Any:
        if self._engine.session_factory is None:
            raise CommandFailed("engine_not_ready")
        runner = self._engine.pairs.get(symbol)
        if runner is None or runner.runtime is None:
            detail = self._engine._pair_errors.get(symbol)
            if detail is not None:
                raise CommandFailed("pair_unavailable", result={"detail": detail})
            raise CommandFailed(
                "pair_unavailable", result={"detail": f"交易对 {symbol} 运行时未就绪"}
            )
        return runner.runtime

    async def _active_working_run(self, symbol: str) -> Any | None:
        runner = self._engine.pairs.get(symbol)
        if runner is None or runner.runtime is None:
            return None
        run = await runner.runtime.active_run()
        if run is not None and run.status in NON_STOPPED_RUN_STATUSES:
            return run
        return None

    def _spec(self, strategy_type: str) -> Any:
        try:
            return get_spec(strategy_type)
        except StrategyTypeUnavailableError as exc:
            raise CommandFailed("strategy_type_unavailable", result={"detail": str(exc)}) from exc

    # ------------------------------------------------------------------
    # pairs
    # ------------------------------------------------------------------
    async def _add_pair(self, payload: dict[str, Any]) -> dict[str, Any]:
        raw_symbol = payload.get("symbol")
        if not isinstance(raw_symbol, str) or not raw_symbol:
            raise CommandFailed("invalid_symbol_format")
        try:
            symbol = normalize_symbol(raw_symbol)
        except ValueError as exc:
            raise CommandFailed("invalid_symbol_format", result={"detail": str(exc)}) from exc
        strategy_type = payload.get("strategy_type")
        if not isinstance(strategy_type, str) or not strategy_type:
            raise CommandFailed("invalid_request")
        spec = self._spec(strategy_type)
        raw_params = payload.get("params")
        canonical_params: dict[str, Any] | None = None
        if raw_params is not None:
            try:
                canonical_params = spec.params_to_dict(spec.parse_params(raw_params))
            except ValueError as exc:
                raise CommandFailed("invalid_params", result={"detail": str(exc)}) from exc

        session_factory = self._engine.session_factory
        adapter = self._engine.adapter
        if session_factory is None or adapter is None:
            raise CommandFailed("engine_not_ready")
        async with session_factory() as session:
            if await session.get(StrategyConfig, symbol) is not None:
                raise CommandFailed("symbol_exists", result={"detail": f"交易对 {symbol} 已存在"})

        try:
            rules = await adapter.symbol_rules(symbol)
        except (ExchangeTransportError, RateLimitError) as exc:
            raise CommandFailed("symbol_lookup_failed", result={"detail": str(exc)}) from exc
        except ExchangeRejected as exc:
            raise CommandFailed("symbol_not_supported", result={"detail": str(exc)}) from exc
        except Exception as exc:
            raise CommandFailed(
                "symbol_lookup_failed", result={"detail": str(exc) or type(exc).__name__}
            ) from exc
        if rules is None:
            raise CommandFailed(
                "symbol_not_supported", result={"detail": f"交易所未返回 {symbol} 的规则"}
            )
        base, _, quote = symbol.partition("/")
        mismatch = rules.base_asset != base or rules.quote_asset != quote
        if mismatch or getattr(rules, "status", "online") != "online":
            raise CommandFailed(
                "symbol_not_supported",
                result={"detail": f"交易对 {symbol} 不支持或已下线"},
            )

        now = self._now()
        try:
            async with session_factory() as session:
                session.add(
                    StrategyConfig(
                        symbol=symbol,
                        strategy_type=strategy_type,
                        params_json=canonical_params,
                        created_at=now,
                        updated_at=now,
                    )
                )
                limits = RiskLimits(
                    per_order_cap=Decimal(DEFAULT_LIMITS[0]),
                    exposure_cap=Decimal(DEFAULT_LIMITS[1]),
                    buy_cumulative_cap=Decimal(DEFAULT_LIMITS[2]),
                    window_hours=int(DEFAULT_LIMITS[3]),
                )
                session.add(
                    RiskLimitsRow(
                        symbol=symbol,
                        per_order_cap=limits.per_order_cap,
                        exposure_cap=limits.exposure_cap,
                        buy_cumulative_cap=limits.buy_cumulative_cap,
                        window_hours=limits.window_hours,
                    )
                )
                status_row = await session.get(PairStatus, symbol)
                if status_row is None:
                    status_row = PairStatus(symbol=symbol)
                    session.add(status_row)
                status_row.mode = self._engine.mode.value
                status_row.ws_public_state = "disconnected"
                status_row.reconcile_state = "unknown"
                status_row.updated_at = now
                await log_system(
                    session,
                    level="INFO",
                    source="pair",
                    message="pair_added",
                    detail={
                        "symbol": symbol,
                        "strategy_type": strategy_type,
                        "configured": canonical_params is not None,
                    },
                )
                await session.commit()
        except IntegrityError as exc:
            raise CommandFailed(
                "symbol_exists", result={"detail": f"交易对 {symbol} 已存在"}
            ) from exc

        try:
            await adapter.add_symbol(symbol, rules)
        except Exception as exc:
            await self._rollback_pair(symbol, session_factory, None)
            raise CommandFailed(
                "symbol_not_supported",
                result={"detail": str(exc) or type(exc).__name__},
            ) from exc

        runner = await self._engine.refresh_pair_runner(symbol)
        if runner is None or (canonical_params is not None and runner.runtime is None):
            detail = self._engine._pair_errors.get(symbol) or f"交易对 {symbol} 运行时构建失败"
            await self._rollback_pair(symbol, session_factory, self._engine.pairs.get(symbol))
            self._engine.pairs.pop(symbol, None)
            raise CommandFailed("pair_unavailable", result={"detail": detail})
        ok = await self._engine._reconcile_now("add_pair", symbol=symbol)
        if runner.runtime is not None:
            await runner.runtime.resume_after_restart(self._engine.mode, ok)
        await self._engine._record_fee_snapshot(symbol)
        return {
            "symbol": symbol,
            "strategy_type": strategy_type,
            "configured": canonical_params is not None,
            "limits": _limits_dict(limits),
        }

    async def _rollback_pair(
        self,
        symbol: str,
        session_factory: Any,
        runner: Any | None,
    ) -> None:
        """Remove a half-created pair from memory and the database."""
        if runner is not None:
            with suppress(Exception):
                await runner.gateway.stop()
        with suppress(Exception):
            async with session_factory() as session:
                config_row = await session.get(StrategyConfig, symbol)
                if config_row is not None:
                    await session.delete(config_row)
                limits_row = await session.get(RiskLimitsRow, symbol)
                if limits_row is not None:
                    await session.delete(limits_row)
                status_row = await session.get(PairStatus, symbol)
                if status_row is not None:
                    await session.delete(status_row)
                await session.commit()
        self._engine._pair_errors.pop(symbol, None)
        self._engine._pair_reconcile.pop(symbol, None)
        self._engine._last_tickers.pop(symbol, None)

    # ------------------------------------------------------------------
    # strategy lifecycle
    # ------------------------------------------------------------------
    async def _start_strategy(self, payload: dict[str, Any]) -> dict[str, Any]:
        symbol = self._command_symbol(payload)
        config = await self._config(symbol)
        spec = self._spec(config.strategy_type)
        raw_params = payload.get("params")
        if raw_params is None:
            raw_params = config.params_json
            if not raw_params:
                raise CommandFailed(
                    "strategy_config_missing",
                    result={"detail": f"交易对 {symbol} 尚未配置策略参数"},
                )
        try:
            params = spec.parse_params(raw_params)
        except ValueError as exc:
            raise CommandFailed("invalid_params", result={"detail": str(exc)}) from exc
        canonical = spec.params_to_dict(params)

        runner = self._engine.pairs.get(symbol)
        if runner is not None and runner.runtime is None:
            if config.params_json is None:
                raise CommandFailed(
                    "strategy_config_missing",
                    result={"detail": f"交易对 {symbol} 尚未配置策略参数"},
                )
            detail = self._engine._pair_errors.get(symbol) or f"交易对 {symbol} 运行时未就绪"
            raise CommandFailed("pair_unavailable", result={"detail": detail})
        runtime = self._pair_runtime(symbol)

        active = await runtime.active_run()
        if active is not None:
            if active.status in ACTIVE_RUN_STATUSES:
                try:
                    existing = spec.params_to_dict(spec.parse_params(active.params_json))
                except (TypeError, ValueError):
                    existing = active.params_json
                if existing == canonical:
                    return {"run_id": active.id}
            raise CommandFailed(
                "strategy_running",
                result={
                    "detail": f"交易对 {symbol} 已有活动策略（{active.id}，状态 {active.status}）"
                },
            )
        try:
            run_id = await runtime.start(params, self._engine.mode, symbol)
        except Exception as exc:
            code = getattr(exc, "code", None)
            detail = getattr(exc, "detail", None) or str(exc)
            if code is None:
                raise CommandFailed(str(exc)) from exc
            raise CommandFailed(code, result={"detail": detail}) from exc
        return {"run_id": run_id}

    async def _lifecycle(self, payload: dict[str, Any], action: str) -> dict[str, Any]:
        symbol = self._command_symbol(payload)
        await self._config(symbol)
        runtime = self._pair_runtime(symbol)
        run_id = _optional_run_id(payload)
        if run_id is not None:
            session_factory = self._engine.session_factory
            if session_factory is None:
                raise CommandFailed("engine_not_ready")
            async with session_factory() as session:
                run = await session.get(StrategyRun, run_id)
            if run is None or run.symbol != symbol:
                raise CommandFailed(
                    "run_not_found",
                    result={"detail": f"运行 {run_id} 不存在或不属于 {symbol}"},
                )
        method = getattr(runtime, action)
        try:
            result_id = await method(run_id)
        except Exception as exc:
            code = getattr(exc, "code", None)
            if code is not None:
                raise CommandFailed(code, result={"detail": str(exc)}) from exc
            raise
        if result_id is None:
            return {"noop": True}
        return {"run_id": result_id}

    async def _pause_strategy(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._lifecycle(payload, "pause")

    async def _resume_strategy(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._lifecycle(payload, "resume")

    async def _stop_strategy(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._lifecycle(payload, "stop")

    async def _ack_guard(self, payload: dict[str, Any]) -> dict[str, Any]:
        return await self._lifecycle(payload, "ack_guard")

    async def _emergency_stop(self, payload: dict[str, Any]) -> dict[str, Any]:
        if self._engine.session_factory is None or self._engine.orders is None:
            raise CommandFailed("engine_not_ready")
        outcomes = await self._engine.emergency_stop(self._engine.mode)
        return {"canceled": sum(1 for outcome in outcomes if outcome.ok)}

    # ------------------------------------------------------------------
    # configuration
    # ------------------------------------------------------------------
    async def _update_strategy_config(self, payload: dict[str, Any]) -> dict[str, Any]:
        symbol = self._command_symbol(payload)
        config = await self._config(symbol)
        active = await self._active_working_run(symbol)
        if active is not None:
            raise CommandFailed(
                "strategy_not_stopped",
                result={"detail": f"交易对 {symbol} 的策略尚未停止（状态 {active.status}）"},
            )
        spec = self._spec(config.strategy_type)
        raw_params = payload.get("params")
        if raw_params is None:
            raise CommandFailed("invalid_params", result={"detail": "缺少策略参数"})
        try:
            canonical = spec.params_to_dict(spec.parse_params(raw_params))
        except ValueError as exc:
            raise CommandFailed("invalid_params", result={"detail": str(exc)}) from exc
        session_factory = self._engine.session_factory
        if session_factory is None:
            raise CommandFailed("engine_not_ready")
        async with session_factory() as session:
            row = await session.get(StrategyConfig, symbol)
            if row is None:
                raise CommandFailed("pair_not_found")
            row.params_json = canonical
            row.updated_at = self._now()
            await log_system(
                session,
                level="INFO",
                source="audit",
                message="strategy_config_updated",
                detail={"symbol": symbol, "params": canonical},
            )
            await session.commit()
        runner = await self._engine.refresh_pair_runner(symbol)
        if runner is None or runner.runtime is None:
            detail = self._engine._pair_errors.get(symbol) or f"交易对 {symbol} 运行时未就绪"
            raise CommandFailed("pair_unavailable", result={"detail": detail})
        return {"symbol": symbol, "params": canonical}

    async def _update_limits(self, payload: dict[str, Any]) -> dict[str, Any]:
        symbol = self._command_symbol(payload)
        await self._config(symbol)
        per_order_cap = _parse_limit(payload, "per_order_cap")
        exposure_cap = _parse_limit(payload, "exposure_cap")
        buy_cumulative_cap = _parse_limit(payload, "buy_cumulative_cap")
        raw_window = payload.get("window_hours")
        if isinstance(raw_window, bool):
            raise CommandFailed("invalid_limits")
        try:
            window_hours = int(raw_window)
        except (TypeError, ValueError) as exc:
            raise CommandFailed("invalid_limits") from exc
        risk = self._engine.risk
        if risk is None:
            raise CommandFailed("engine_not_ready")
        limits = RiskLimits(
            per_order_cap=per_order_cap,
            exposure_cap=exposure_cap,
            buy_cumulative_cap=buy_cumulative_cap,
            window_hours=window_hours,
        )
        result = await risk.update_limits(
            limits,
            symbol=symbol,
            reference_price=self._engine.latest_price(symbol),
            actor="web",
        )
        if not result.ok:
            rejection = result.rejection
            detail = rejection.detail if rejection is not None else "risk_limit_rejected"
            rejection_json = (
                {
                    "code": rejection.code,
                    "limit": rejection.limit,
                    "current": str(rejection.current),
                    "requested": str(rejection.requested),
                    "excess": str(rejection.excess),
                    "detail": rejection.detail,
                }
                if rejection is not None
                else None
            )
            code = (
                rejection.code
                if rejection is not None
                and rejection.code in ("pair_not_found", "limit_below_usage")
                else (
                    "limit_below_usage"
                    if rejection is not None and "低于" in detail
                    else "invalid_limits"
                )
            )
            raise CommandFailed(
                code,
                result={"detail": detail, "rejection": rejection_json},
            )
        return {"symbol": symbol, "limits": _limits_dict(result.limits)}

    # ------------------------------------------------------------------
    # orders and mode
    # ------------------------------------------------------------------
    async def _cancel_order(self, payload: dict[str, Any]) -> dict[str, Any]:
        order_id = payload.get("order_id")
        if not isinstance(order_id, str) or not order_id:
            raise CommandFailed("invalid_request")
        session_factory = self._engine.session_factory
        orders = self._engine.orders
        if session_factory is None or orders is None:
            raise CommandFailed("engine_not_ready")
        async with session_factory() as session:
            row = await session.get(Order, order_id)
            if row is None:
                return {"ok": False, "error_code": "order_not_found"}
            ref = OrderRef(
                order_id=row.id,
                client_oid=row.client_oid,
                exchange_order_id=row.exchange_order_id,
            )
            symbol = row.symbol
            is_plan = bool(row.is_plan)
        intent_id = str(uuid4())
        action: CancelAction | CancelPlanAction
        if is_plan:
            action = CancelPlanAction(intent_id=intent_id, symbol=symbol, ref=ref)
        else:
            action = CancelAction(intent_id=intent_id, symbol=symbol, ref=ref)
        outcome = await orders.cancel(action, mode=self._engine.mode)
        return {"ok": outcome.ok, "error_code": outcome.error_code}

    async def _cancel_all_orders(self, payload: dict[str, Any]) -> dict[str, Any]:
        orders = self._engine.orders
        if orders is None:
            raise CommandFailed("engine_not_ready")
        raw = payload.get("symbol")
        symbol: str | None
        if raw is None or raw == "":
            symbol = None
        elif isinstance(raw, str):
            try:
                symbol = normalize_symbol(raw)
            except ValueError as exc:
                raise CommandFailed("invalid_symbol_format", result={"detail": str(exc)}) from exc
        else:
            raise CommandFailed("invalid_request")
        if symbol is not None:
            await self._config(symbol)
        outcomes = await orders.cancel_all_orders(
            mode=self._engine.mode,
            symbol=symbol,
        )
        return {"canceled": sum(1 for outcome in outcomes if outcome.ok)}

    async def _switch_mode(self, payload: dict[str, Any]) -> dict[str, Any]:
        raw_mode = payload.get("mode")
        try:
            target = Mode(raw_mode)
        except ValueError as exc:
            raise CommandFailed("invalid_mode") from exc
        try:
            await self._engine.switch_mode(target)
        except RuntimeError as exc:
            result = None
            pairs = getattr(exc, "pairs", None)
            if pairs:
                result = {"pairs": pairs}
            raise CommandFailed(str(exc) or type(exc).__name__, result=result) from exc
        return {"mode": self._engine.mode.value}

    # ------------------------------------------------------------------
    # credentials and fees
    # ------------------------------------------------------------------
    async def _update_credentials(self, payload: dict[str, Any]) -> dict[str, Any]:
        token = payload.get("encrypted")
        if not isinstance(token, str) or not token:
            raise CommandFailed("invalid_credentials")
        try:
            fernet = load_fernet(self._engine.settings.master_key_file)
            data = decrypt_payload(fernet, token)
        except Exception as exc:
            raise CommandFailed("invalid_credentials") from exc
        if not isinstance(data, dict):
            raise CommandFailed("invalid_credentials")
        values: dict[str, str] = {}
        for key in ("api_key", "secret", "passphrase"):
            value = data.get(key)
            if not isinstance(value, str) or not value.strip():
                raise CommandFailed("invalid_credentials")
            values[key] = value
        masked = mask_key(values["api_key"])
        session_factory = self._engine.session_factory
        if session_factory is None:
            raise CommandFailed("engine_not_ready")
        async with session_factory() as session:
            row = await session.get(ExchangeCredential, 1)
            if row is None:
                row = ExchangeCredential(id=1, api_key_masked=masked)
                session.add(row)
            row.api_key_masked = masked
            row.api_key_enc = fernet.encrypt(values["api_key"].encode("utf-8")).decode("utf-8")
            row.secret_enc = fernet.encrypt(values["secret"].encode("utf-8")).decode("utf-8")
            row.passphrase_enc = fernet.encrypt(values["passphrase"].encode("utf-8")).decode(
                "utf-8"
            )
            row.updated_at = self._now()
            await log_system(
                session,
                level="INFO",
                source="audit",
                message="credentials_updated",
                detail={"api_key_masked": masked},
            )
            await session.commit()
        return {"api_key_masked": masked}

    async def _refresh_fees(self, payload: dict[str, Any]) -> dict[str, Any]:
        adapter = self._engine.adapter
        session_factory = self._engine.session_factory
        if adapter is None or session_factory is None:
            raise CommandFailed("engine_not_ready")
        raw = payload.get("symbol")
        symbols: list[str]
        if raw is None or raw == "":
            symbols = list(self._engine.pairs) or [self._engine.symbol]
        elif isinstance(raw, str):
            try:
                symbol = normalize_symbol(raw)
            except ValueError as exc:
                raise CommandFailed("invalid_symbol_format", result={"detail": str(exc)}) from exc
            await self._config(symbol)
            symbols = [symbol]
        else:
            raise CommandFailed("invalid_request")
        refreshed: list[str] = []
        last_fees = None
        for symbol in symbols:
            try:
                fees = await adapter.fee_rates(symbol)
            except Exception as exc:
                raise CommandFailed("fee_refresh_failed", result={"detail": str(exc)}) from exc
            now = self._now()
            async with session_factory() as session:
                session.add(
                    FeeSnapshot(
                        mode=self._engine.mode.value,
                        symbol=symbol,
                        maker=fees.maker,
                        taker=fees.taker,
                        source="refresh",
                        fetched_at=fees.fetched_at or now,
                    )
                )
                await session.commit()
            refreshed.append(symbol)
            last_fees = fees
        result: dict[str, Any] = {"symbols": refreshed}
        if len(refreshed) == 1 and last_fees is not None:
            result["maker"] = str(last_fees.maker)
            result["taker"] = str(last_fees.taker)
        return result


__all__ = ["CommandConsumer", "CommandFailed"]
