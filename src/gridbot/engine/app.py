"""Engine process wiring: adapters, gateways, heartbeat and lifecycle."""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Callable
from contextlib import suppress
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from gridbot.config import Settings
from gridbot.db.defaults import ensure_defaults
from gridbot.db.logs import log_system
from gridbot.db.models import (
    EngineStatus,
    ExchangeCredential,
    FeeSnapshot,
    Order,
    StrategyRun,
)
from gridbot.db.session import create_engine, create_session_factory
from gridbot.domain.types import Mode, PrivateEvent, RunStatus
from gridbot.engine.commands import CommandConsumer
from gridbot.engine.market import MarketDataGateway
from gridbot.engine.private import PrivateGateway
from gridbot.engine.runtime import StrategyRuntime
from gridbot.execution.bitget.classic import ClassicSpotAdapter
from gridbot.execution.bitget.transport import BitgetTransport
from gridbot.execution.orders import OrderManager
from gridbot.execution.paper.adapter import PaperAdapter
from gridbot.execution.reconciler import Reconciler
from gridbot.resolver import IntentResolver
from gridbot.risk import RiskManager
from gridbot.security import load_fernet
from gridbot.strategy.grid import GridStrategy

logger = logging.getLogger(__name__)

SYMBOL = "USDGO/USDT"
ACTIVE_ORDER_STATUSES = ("submitting", "open", "partially_filled", "unknown")


def _utcnow() -> datetime:
    return datetime.now(UTC)


class Engine:
    """Single-process trading engine: data gateways, runtime, heartbeat and recovery."""

    def __init__(
        self,
        settings: Settings,
        *,
        adapter: Any | None = None,
        session_factory: async_sessionmaker[AsyncSession] | None = None,
        clock: Callable[[], datetime] = _utcnow,
    ) -> None:
        self.settings = settings
        self._clock = clock
        self._injected_adapter = adapter
        self._injected_session_factory = session_factory
        self._owned_engine: AsyncEngine | None = None
        self._session_factory: async_sessionmaker[AsyncSession] | None = session_factory
        self.adapter: Any | None = adapter
        self.symbol = SYMBOL
        self.mode = Mode.PAPER
        self.runtime: StrategyRuntime | None = None
        self.orders: OrderManager | None = None
        self.risk: RiskManager | None = None
        self.reconciler: Reconciler | None = None
        self.consumer: CommandConsumer | None = None
        self.market_gateway: MarketDataGateway | None = None
        self.private_gateway: PrivateGateway | None = None
        self._tasks: list[asyncio.Task[None]] = []
        self._started = False
        self._stopped = False
        self._shutdown_event = asyncio.Event()

    # ------------------------------------------------------------------
    # properties
    # ------------------------------------------------------------------
    @property
    def session_factory(self) -> async_sessionmaker[AsyncSession] | None:
        return self._session_factory

    def latest_price(self) -> Decimal | None:
        if self.market_gateway is None:
            return None
        snap = self.market_gateway.snapshot()
        if snap.ticker is None:
            return None
        return snap.ticker.last

    # ------------------------------------------------------------------
    # lifecycle
    # ------------------------------------------------------------------
    async def start(self) -> None:
        if self._started:
            return
        self._shutdown_event.clear()
        await self._setup()
        self._started = True

    async def run(self) -> None:
        await self.start()
        try:
            await self._shutdown_event.wait()
        finally:
            await self.shutdown()

    async def shutdown(self) -> None:
        self._shutdown_event.set()
        if not self._started and self.adapter is None and self._owned_engine is None:
            return
        if self._stopped:
            return
        self._stopped = True
        self._started = False

        if self.consumer is not None:
            with suppress(Exception):
                await self.consumer.stop()

        tasks = self._tasks
        self._tasks = []
        for task in tasks:
            task.cancel()
        for task in tasks:
            with suppress(asyncio.CancelledError, Exception):
                await task

        for gateway in (self.market_gateway, self.private_gateway):
            if gateway is not None:
                with suppress(Exception):
                    await gateway.stop()
        if self._injected_adapter is None and self.adapter is not None:
            with suppress(Exception):
                await self.adapter.close()
        if self._session_factory is not None:
            with suppress(Exception):
                await self._update_status(
                    ws_public_state="disconnected",
                    ws_private_state="disconnected",
                )
        if self._owned_engine is not None:
            with suppress(Exception):
                await self._owned_engine.dispose()
            self._owned_engine = None
            self._session_factory = None

    async def switch_mode(self, mode: Mode) -> None:
        """Rebuild the runtime for another mode; only safe with no working state."""
        target = Mode(mode)
        if target == self.mode:
            return
        if self._session_factory is None:
            raise RuntimeError("engine_not_started")
        if await self._has_active_run() or await self._has_open_orders():
            raise RuntimeError("working_state_exists")
        if target is Mode.LIVE:
            creds = await self._load_credentials()
            if creds is None:
                raise RuntimeError("missing_credentials")
        previous = self.mode
        # Stop current gateways and adapter before rebuilding.
        await self._stop_runtime_components()
        self.mode = target
        try:
            await self._setup_runtime_components()
        except Exception:
            logger.exception("mode switch to %s failed; rolling back", target.value)
            with suppress(Exception):
                await self._stop_runtime_components()
            self.mode = previous
            with suppress(Exception):
                await self._update_status(
                    mode=previous.value,
                    ws_public_state="disconnected",
                    ws_private_state="disconnected",
                )
            try:
                await self._setup_runtime_components()
            except Exception:
                logger.exception("rollback to %s failed", previous.value)
                raise
            with suppress(Exception):
                await self._log_engine(
                    "warning",
                    "mode_switch_failed",
                    {"target": target.value, "rollback": previous.value},
                )
            raise
        await self._update_status(mode=target.value)
        await self._log_engine("info", "mode_switched", {"mode": target.value})

    async def _stop_runtime_components(self) -> None:
        for gateway in (self.market_gateway, self.private_gateway):
            if gateway is not None:
                with suppress(Exception):
                    await gateway.stop()
        self.market_gateway = None
        self.private_gateway = None
        if self._injected_adapter is None and self.adapter is not None:
            with suppress(Exception):
                await self.adapter.close()
        self.adapter = None

    # ------------------------------------------------------------------
    # setup
    # ------------------------------------------------------------------
    async def _setup(self) -> None:
        self._stopped = False
        if self._session_factory is None:
            self._owned_engine = create_engine(self.settings.database_url)
            self._session_factory = create_session_factory(self._owned_engine)
        assert self._session_factory is not None

        async with self._session_factory() as session:
            await ensure_defaults(session)
            await session.commit()

        async with self._session_factory() as session:
            status = await session.get(EngineStatus, 1)
            mode_value = status.mode if status is not None else Mode.PAPER.value
        self.mode = Mode(mode_value)

        if self.mode is Mode.LIVE and self._injected_adapter is None:
            creds = await self._load_credentials()
            if creds is None:
                self.mode = Mode.PAPER
                await self._update_status(mode=Mode.PAPER.value)
                await self._log_engine(
                    "error",
                    "live_credentials_missing",
                    {"fallback_mode": "paper"},
                )

        await self._update_status(
            mode=self.mode.value,
            ws_public_state="disconnected",
            ws_private_state="disconnected",
            reconcile_state="unknown",
            reconcile_detail=None,
        )
        await self._setup_runtime_components()

        reconcile_ok = await self._reconcile_now("startup")
        if self.runtime is not None:
            await self.runtime.resume_after_restart(self.mode, reconcile_ok)

        self.consumer = CommandConsumer(self, poll_s=self.settings.command_poll_s)
        await self.consumer.start()

        self._tasks = [
            asyncio.create_task(self._heartbeat_loop(), name="engine-heartbeat"),
            asyncio.create_task(self._periodic_loop(), name="engine-periodic"),
        ]
        await self._log_engine("info", "engine_started", {"mode": self.mode.value})

    async def _setup_runtime_components(self) -> None:
        assert self._session_factory is not None
        self.adapter = await self._build_adapter()
        await self.adapter.start()

        rules = await self.adapter.symbol_rules(self.symbol)
        self.risk = RiskManager(self._session_factory, clock=self._clock)
        resolver = IntentResolver(clock=self._clock)
        grid = GridStrategy(
            self.symbol,
            rules.price_tick,
            rules.quantity_precision,
            clock=self._clock,
        )
        self.orders = OrderManager(
            self.adapter,
            self.risk,
            self._session_factory,
            clock=self._clock,
            unknown_order_grace_s=self.settings.unknown_order_grace_s,
        )
        self.reconciler = Reconciler(
            self.adapter,
            self.orders,
            self._session_factory,
            clock=self._clock,
            period_s=self.settings.reconcile_period_s,
        )
        self.runtime = StrategyRuntime(
            self._session_factory,
            self.adapter,
            resolver,
            self.orders,
            self.risk,
            grid,
            rules,
            clock=self._clock,
        )
        await self.runtime.refresh_balances(self.mode)
        await self._record_fee_snapshot()

        self.market_gateway = MarketDataGateway(
            self.adapter,
            self.symbol,
            poll_s=self.settings.market_poll_s,
            clock=self._clock,
            on_tick=self.runtime.on_market,
            on_reconnect=self._on_public_reconnect,
            on_state=self._on_public_state,
        )
        self.private_gateway = PrivateGateway(
            self.adapter,
            on_event=self._on_private_event,
            on_reconnect=self._on_private_reconnect,
            clock=self._clock,
            on_state=self._on_private_state,
        )
        await self.market_gateway.start()
        await self.private_gateway.start()

    async def _build_adapter(self) -> Any:
        if self._injected_adapter is not None:
            return self._injected_adapter
        if self.mode is Mode.LIVE:
            creds = await self._load_credentials()
            if creds is None:
                raise RuntimeError("missing_credentials")
            transport = BitgetTransport(
                api_key=creds["api_key"],
                secret=creds["secret"],
                passphrase=creds["passphrase"],
            )
            return ClassicSpotAdapter(transport, symbols=(self.symbol,))
        public_market = ClassicSpotAdapter(BitgetTransport(), symbols=(self.symbol,))
        return PaperAdapter(
            self._session_factory,
            market=public_market,
            symbol=self.symbol,
            initial_usdt=self.settings.paper_initial_usdt,
            initial_usdgo=self.settings.paper_initial_usdgo,
            clock=self._clock,
        )

    async def _load_credentials(self) -> dict[str, str] | None:
        try:
            fernet = load_fernet(self.settings.master_key_file)
        except Exception:  # noqa: BLE001 - absent/invalid key means no credentials
            return None
        if self._session_factory is None:
            return None
        async with self._session_factory() as session:
            row = await session.get(ExchangeCredential, 1)
        if row is None:
            return None
        try:
            values = [
                fernet.decrypt(value.encode("utf-8")).decode("utf-8")
                for value in (row.api_key_enc, row.secret_enc, row.passphrase_enc)
            ]
            if values[0].strip().startswith("{"):
                payload = json.loads(values[0])
                values = [
                    payload.get("api_key", ""),
                    payload.get("secret", ""),
                    payload.get("passphrase", ""),
                ]
        except Exception:  # noqa: BLE001
            return None
        if not all(values):
            return None
        return {"api_key": values[0], "secret": values[1], "passphrase": values[2]}

    async def _record_fee_snapshot(self) -> None:
        if self._session_factory is None or self.adapter is None:
            return
        try:
            fees = await self.adapter.fee_rates(self.symbol)
        except Exception as exc:  # noqa: BLE001 - fee info is advisory
            logger.warning("fee rates unavailable: %s", exc)
            return
        async with self._session_factory() as session:
            session.add(
                FeeSnapshot(
                    mode=self.mode.value,
                    symbol=self.symbol,
                    maker=fees.maker,
                    taker=fees.taker,
                    source=fees.source,
                    fetched_at=fees.fetched_at or self._clock(),
                )
            )
            await session.commit()

    # ------------------------------------------------------------------
    # gateways callbacks
    # ------------------------------------------------------------------
    async def _on_private_event(self, event: PrivateEvent) -> None:
        if self.runtime is None:
            return
        if event.kind == "fill" and event.fill is not None:
            await self.runtime.on_fill_event(event.fill, self.mode)
        elif event.kind == "order" and event.order is not None:
            await self.runtime.on_order_event(event.order, self.mode)

    async def _on_private_state(self, state: str) -> None:
        if self.private_gateway is not None:
            await self._update_status(ws_private_state=state)
        if state in ("reconnecting", "disconnected") and self.runtime is not None:
            self.runtime.set_degraded(True)

    async def _on_private_reconnect(self) -> None:
        ok = await self._reconcile_now("reconnect")
        if self.runtime is not None:
            if ok:
                self.runtime.set_degraded(False)
                await self.runtime.evaluate(force=True)
            else:
                self.runtime.set_degraded(True)

    async def _on_public_state(self, state: str) -> None:
        if self.market_gateway is not None:
            await self._update_status(ws_public_state=state)

    async def _on_public_reconnect(self) -> None:
        await self._reconcile_now("reconnect")

    # ------------------------------------------------------------------
    # loops
    # ------------------------------------------------------------------
    async def _heartbeat_loop(self) -> None:
        while True:
            try:
                await self._heartbeat_once()
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("heartbeat failed")
            await asyncio.sleep(self.settings.heartbeat_s)

    async def _heartbeat_once(self) -> None:
        if self._session_factory is None:
            return
        snap = self.market_gateway.snapshot() if self.market_gateway is not None else None
        active = await self.runtime.active_run() if self.runtime is not None else None
        async with self._session_factory() as session:
            row = await session.get(EngineStatus, 1)
            if row is None:
                row = EngineStatus(id=1)
                session.add(row)
            now = self._clock()
            row.heartbeat_at = now
            row.mode = self.mode.value
            if self.market_gateway is not None:
                row.ws_public_state = self.market_gateway.state
            if self.private_gateway is not None:
                row.ws_private_state = self.private_gateway.state
            row.active_run_id = active.id if active is not None else None
            if snap is not None and snap.ticker is not None:
                row.last_price = snap.ticker.last
                row.last_bid = snap.ticker.bid
                row.last_ask = snap.ticker.ask
                row.last_price_at = snap.updated_at or snap.ticker.ts
            if self.adapter is not None:
                row.rate_limit_json = getattr(self.adapter, "last_rate_limit", None)
            await session.commit()

    async def _periodic_loop(self) -> None:
        last_reconcile = self._clock()
        last_recover = self._clock()
        last_balance = self._clock()
        last_eval = self._clock()
        while True:
            try:
                now = self._clock()
                if (now - last_eval).total_seconds() >= self.settings.strategy_eval_s:
                    last_eval = now
                    if self.runtime is not None:
                        await self.runtime.evaluate(force=True)
                if (now - last_reconcile).total_seconds() >= self.settings.reconcile_period_s:
                    last_reconcile = now
                    await self._reconcile_now("periodic")
                if (now - last_recover).total_seconds() >= 10.0:
                    last_recover = now
                    if self.orders is not None:
                        await self.orders.recover_unknown(mode=self.mode)
                if (now - last_balance).total_seconds() >= 30.0:
                    last_balance = now
                    if self.runtime is not None:
                        await self.runtime.refresh_balances(self.mode)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("periodic engine task failed")
            await asyncio.sleep(0.5)

    # ------------------------------------------------------------------
    # reconciliation / helpers
    # ------------------------------------------------------------------
    async def _reconcile_now(self, trigger: str) -> bool:
        if self.reconciler is None:
            return False
        result = await self.reconciler.reconcile(
            mode=self.mode,
            symbol=self.symbol,
            trigger=trigger,
        )
        good = result.ok and not result.warnings
        detail = "; ".join(result.warnings) if result.warnings else None
        if not result.ok and detail is None:
            detail = "reconcile_failed"
        await self._update_status(
            reconcile_state="ok" if good else "warning",
            reconcile_detail=detail,
        )
        if not good and self.runtime is not None:
            run = await self.runtime.active_run()
            if run is not None and run.status == RunStatus.RUNNING.value:
                await self.runtime.mark_needs_attention(run, "reconcile_failed")
        return good

    async def _has_active_run(self) -> bool:
        if self._session_factory is None:
            return False
        async with self._session_factory() as session:
            row = (
                (
                    await session.execute(
                        select(StrategyRun).where(
                            StrategyRun.status.in_(("running", "paused", "guard_triggered"))
                        )
                    )
                )
                .scalars()
                .first()
            )
        return row is not None

    async def _has_open_orders(self) -> bool:
        if self._session_factory is None:
            return False
        async with self._session_factory() as session:
            row = (
                (
                    await session.execute(
                        select(Order).where(
                            Order.mode == self.mode.value,
                            Order.status.in_(ACTIVE_ORDER_STATUSES),
                        )
                    )
                )
                .scalars()
                .first()
            )
        return row is not None

    async def _update_status(self, **values: Any) -> None:
        if self._session_factory is None:
            return
        async with self._session_factory() as session:
            row = await session.get(EngineStatus, 1)
            if row is None:
                row = EngineStatus(id=1)
                session.add(row)
            for key, value in values.items():
                setattr(row, key, value)
            await session.commit()

    async def _log_engine(self, level: str, message: str, detail: dict[str, Any] | None) -> None:
        if self._session_factory is None:
            return
        async with self._session_factory() as session:
            await log_system(
                session,
                level=level,
                source="engine",
                message=message,
                detail=detail,
            )
            await session.commit()
