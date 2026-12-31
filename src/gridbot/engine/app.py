"""Engine process wiring: adapters, gateways, heartbeat and lifecycle."""

from __future__ import annotations

import asyncio
import json
import logging
from collections.abc import Callable, Sequence
from contextlib import AsyncExitStack, suppress
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from functools import partial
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
    PairStatus,
    StrategyConfig,
    StrategyRun,
)
from gridbot.db.session import create_engine, create_session_factory
from gridbot.domain.types import Mode, PrivateEvent, RunStatus, Ticker
from gridbot.engine.commands import CommandConsumer
from gridbot.engine.market import MarketDataGateway
from gridbot.engine.private import PrivateGateway
from gridbot.engine.runtime import StrategyRuntime, stop_runs_and_cancel_orders
from gridbot.execution.bitget.classic import ClassicSpotAdapter
from gridbot.execution.bitget.transport import BitgetTransport
from gridbot.execution.orders import OrderManager, OrderOutcome
from gridbot.execution.paper.adapter import PaperAdapter
from gridbot.execution.reconciler import Reconciler
from gridbot.resolver import IntentResolver
from gridbot.risk import RiskManager
from gridbot.security import load_fernet
from gridbot.strategy.registry import get_spec

logger = logging.getLogger(__name__)

SYMBOL = "USDGO/USDT"
ACTIVE_ORDER_STATUSES = ("submitting", "open", "partially_filled", "unknown")
WORKING_RUN_STATUSES = ("running", "paused", "guard_triggered")


def _utcnow() -> datetime:
    return datetime.now(UTC)


class WorkingStateError(RuntimeError):
    """Mode switch rejected because some pairs still have working state."""

    def __init__(self, pairs: list[dict[str, Any]]) -> None:
        super().__init__("working_state_exists")
        self.pairs = pairs


@dataclass
class PairRunner:
    """Per-pair runtime unit sharing account-level components with other pairs."""

    symbol: str
    strategy_type: str
    runtime: StrategyRuntime | None
    gateway: MarketDataGateway
    config_ready: bool
    strategy: Any | None = None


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
        self._owned_engine: AsyncEngine | None = None
        self._session_factory: async_sessionmaker[AsyncSession] | None = session_factory
        self.adapter: Any | None = adapter
        self.symbol = SYMBOL
        self.mode = Mode.PAPER
        self.pairs: dict[str, PairRunner] = {}
        self._pair_errors: dict[str, str] = {}
        self._pair_reconcile: dict[str, tuple[str, str | None]] = {}
        self._last_tickers: dict[str, Ticker] = {}
        self.orders: OrderManager | None = None
        self.risk: RiskManager | None = None
        self.reconciler: Reconciler | None = None
        self.consumer: CommandConsumer | None = None
        self.private_gateway: PrivateGateway | None = None
        self._resolver: IntentResolver | None = None
        self._tasks: list[asyncio.Task[None]] = []
        self._started = False
        self._stopped = False
        self._shutdown_event = asyncio.Event()

    # ------------------------------------------------------------------
    # properties (compatibility accessors for the default pair)
    # ------------------------------------------------------------------
    @property
    def session_factory(self) -> async_sessionmaker[AsyncSession] | None:
        return self._session_factory

    def _default_pair(self) -> str | None:
        if self.symbol in self.pairs:
            return self.symbol
        return next(iter(self.pairs), None)

    @property
    def runtime(self) -> StrategyRuntime | None:
        pair = self._default_pair()
        return self.pairs[pair].runtime if pair is not None else None

    @property
    def market_gateway(self) -> MarketDataGateway | None:
        pair = self._default_pair()
        return self.pairs[pair].gateway if pair is not None else None

    def pair_runtime(self, symbol: str) -> StrategyRuntime | None:
        runner = self.pairs.get(symbol)
        return runner.runtime if runner is not None else None

    def latest_price(self, symbol: str | None = None) -> Decimal | None:
        target = symbol or self._default_pair()
        if target is None:
            return None
        ticker = self._last_tickers.get(target)
        if ticker is None:
            runner = self.pairs.get(target)
            if runner is not None:
                snap = runner.gateway.snapshot()
                ticker = snap.ticker
        if ticker is None:
            return None
        return ticker.last

    async def emergency_stop(self, mode: Mode | str) -> list[OrderOutcome]:
        """Stop every run of the mode and cancel its orders, independent of
        which pair runtimes happen to be available."""
        if self._session_factory is None or self.orders is None:
            raise RuntimeError("engine_not_ready")
        # Wait for in-flight evaluations (and their order submissions) of every
        # available pair to settle before marking runs stopped and canceling,
        # so a stop that reports success cannot be followed by a fresh order.
        runtimes = [
            runner.runtime for runner in list(self.pairs.values()) if runner.runtime is not None
        ]
        async with AsyncExitStack() as stack:
            for runtime in runtimes:
                await stack.enter_async_context(runtime.evaluation_guard())
            outcomes, run_ids = await stop_runs_and_cancel_orders(
                self._session_factory, self.orders, self._clock, mode
            )
        for runner in self.pairs.values():
            if runner.runtime is not None:
                for run_id in run_ids:
                    runner.runtime.clear_run_backoff(run_id)
        return outcomes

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

        await self._stop_runtime_components()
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
        """Rebuild all pair runtimes for another mode; only safe with no working state."""
        target = Mode(mode)
        if target == self.mode:
            return
        if self._session_factory is None:
            raise RuntimeError("engine_not_started")
        working = await self._working_pairs()
        if working:
            raise WorkingStateError(working)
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
        await self._reset_pair_status()
        await self._update_status(mode=target.value)
        await self._log_engine("info", "mode_switched", {"mode": target.value})

    async def _stop_runtime_components(self) -> None:
        for runner in self.pairs.values():
            with suppress(Exception):
                await runner.gateway.stop()
        if self.private_gateway is not None:
            with suppress(Exception):
                await self.private_gateway.stop()
        self.pairs = {}
        self.private_gateway = None
        if self._injected_adapter is None and self.adapter is not None:
            with suppress(Exception):
                await self.adapter.close()
        self.adapter = None
        self._last_tickers = {}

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

        for runner in list(self.pairs.values()):
            ok = await self._reconcile_now("startup", symbol=runner.symbol)
            if runner.runtime is not None:
                await runner.runtime.resume_after_restart(self.mode, ok)

        self.consumer = CommandConsumer(self, poll_s=self.settings.command_poll_s)
        await self.consumer.start()

        self._tasks = [
            asyncio.create_task(self._heartbeat_loop(), name="engine-heartbeat"),
            asyncio.create_task(self._periodic_loop(), name="engine-periodic"),
        ]
        await self._log_engine("info", "engine_started", {"mode": self.mode.value})

    async def _setup_runtime_components(self) -> None:
        assert self._session_factory is not None
        async with self._session_factory() as session:
            configs = list(
                (
                    await session.execute(
                        select(StrategyConfig).order_by(
                            StrategyConfig.created_at, StrategyConfig.symbol
                        )
                    )
                ).scalars()
            )
        symbols = [config.symbol for config in configs]
        self.adapter = await self._build_adapter(symbols)
        await self.adapter.start()

        self.risk = RiskManager(self._session_factory, clock=self._clock)
        self._resolver = IntentResolver(clock=self._clock)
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
        self.pairs = {}
        self._pair_errors = {}
        self._pair_reconcile = {}
        self._last_tickers = {}
        self.private_gateway = PrivateGateway(
            self.adapter,
            on_event=self._on_private_event,
            on_reconnect=self._on_private_reconnect,
            clock=self._clock,
            on_state=self._on_private_state,
        )
        await self.private_gateway.start()
        for config in configs:
            runner = await self._create_pair_runner(config)
            self.pairs[config.symbol] = runner
        for runner in self.pairs.values():
            with suppress(Exception):
                await runner.gateway.start()
        if self.pairs:
            any_runtime = next(
                (r.runtime for r in self.pairs.values() if r.runtime is not None), None
            )
            if any_runtime is not None:
                with suppress(Exception):
                    await any_runtime.refresh_balances(self.mode)
        for symbol in self.pairs:
            with suppress(Exception):
                await self._record_fee_snapshot(symbol)

    async def _create_pair_runner(self, config: StrategyConfig) -> PairRunner:
        """Build one pair's runtime unit; failures stay isolated to that pair."""
        assert self.adapter is not None and self._session_factory is not None
        symbol = config.symbol
        gateway = self._make_gateway(symbol)
        try:
            spec = get_spec(config.strategy_type)
            rules = await self.adapter.symbol_rules(symbol)
        except Exception as exc:  # noqa: BLE001 - isolate pair failures
            detail = str(exc) or type(exc).__name__
            await self._mark_pair_unavailable(symbol, detail)
            return PairRunner(symbol, config.strategy_type, None, gateway, False, None)

        if config.params_json is None:
            return PairRunner(symbol, config.strategy_type, None, gateway, False, None)

        # The rate is fetched lazily by the runtime right before orders are
        # priced, so a quote captured at startup is never reused indefinitely.
        quote_usdt_rate_provider = partial(self._quote_usdt_rate, rules.quote_asset)
        try:
            params = spec.parse_params(config.params_json)
            strategy = spec.build(symbol, rules, self._clock)
            runtime = StrategyRuntime(
                self._session_factory,
                self.adapter,
                self._resolver,
                self.orders,
                self.risk,
                strategy,
                rules,
                clock=self._clock,
                quote_usdt_rate_provider=quote_usdt_rate_provider,
            )
        except Exception as exc:  # noqa: BLE001 - isolate pair failures
            detail = str(exc) or type(exc).__name__
            await self._mark_pair_unavailable(symbol, detail)
            return PairRunner(symbol, config.strategy_type, None, gateway, False, None)

        self._pair_errors.pop(symbol, None)
        # A freshly built runner must not inherit a stale unavailable/failed
        # state; reconciliation will publish the real state on the next pass.
        self._pair_reconcile[symbol] = ("unknown", None)
        return PairRunner(
            symbol,
            config.strategy_type,
            runtime,
            gateway,
            params is not None,
            strategy,
        )

    def _make_gateway(self, symbol: str) -> MarketDataGateway:
        return MarketDataGateway(
            self.adapter,
            symbol,
            poll_s=self.settings.market_poll_s,
            clock=self._clock,
            on_tick=partial(self._on_tick, symbol),
            on_reconnect=partial(self._on_public_reconnect, symbol),
            on_state=partial(self._on_public_state, symbol),
        )

    async def _quote_usdt_rate(self, quote_asset: str) -> Decimal | None:
        """USDT value of one quote-currency unit for resolver minimum checks."""
        asset = quote_asset.upper()
        if asset == "USDT":
            return Decimal("1")
        assert self.adapter is not None
        try:
            ticker = await self.adapter.ticker(f"{asset}/USDT")
        except Exception:  # noqa: BLE001 - resolver defers to exchange when unknown
            return None
        rate = ticker.last
        if rate is None or not rate.is_finite() or rate <= 0:
            return None
        return rate

    async def _mark_pair_unavailable(self, symbol: str, detail: str) -> None:
        self._pair_errors[symbol] = detail
        self._pair_reconcile[symbol] = ("unavailable", detail)
        await self._upsert_pair_status(
            symbol,
            mode=self.mode.value,
            reconcile_state="unavailable",
            reconcile_detail=detail,
        )
        await self._log_pair("error", "pair_unavailable", {"symbol": symbol, "detail": detail})

    async def _log_pair(self, level: str, message: str, detail: dict[str, Any]) -> None:
        if self._session_factory is None:
            return
        async with self._session_factory() as session:
            await log_system(session, level=level, source="pair", message=message, detail=detail)
            await session.commit()

    async def refresh_pair_runner(self, symbol: str) -> PairRunner | None:
        """(Re)build one pair runner from the database configuration."""
        if self._session_factory is None or self.adapter is None:
            return None
        async with self._session_factory() as session:
            config = await session.get(StrategyConfig, symbol)
        if config is None:
            return None
        runner = await self._create_pair_runner(config)
        old = self.pairs.get(symbol)
        if old is not None:
            with suppress(Exception):
                await old.gateway.stop()
        self.pairs[symbol] = runner
        with suppress(Exception):
            await runner.gateway.start()
        return runner

    async def _retry_unavailable_pairs(self) -> None:
        if not self._pair_errors or self._session_factory is None:
            return
        for symbol in list(self._pair_errors):
            config_row = None
            async with self._session_factory() as session:
                config_row = await session.get(StrategyConfig, symbol)
            if config_row is None:
                self._pair_errors.pop(symbol, None)
                continue
            runner = await self._create_pair_runner(config_row)
            old = self.pairs.get(symbol)
            if old is not None:
                with suppress(Exception):
                    await old.gateway.stop()
            self.pairs[symbol] = runner
            with suppress(Exception):
                await runner.gateway.start()

    async def _build_adapter(self, symbols: Sequence[str] | None = None) -> Any:
        if self._injected_adapter is not None:
            return self._injected_adapter
        pair_symbols = tuple(symbols) if symbols else (self.symbol,)
        if self.mode is Mode.LIVE:
            creds = await self._load_credentials()
            if creds is None:
                raise RuntimeError("missing_credentials")
            transport = BitgetTransport(
                api_key=creds["api_key"],
                secret=creds["secret"],
                passphrase=creds["passphrase"],
            )
            return ClassicSpotAdapter(transport, symbols=pair_symbols)
        public_market = ClassicSpotAdapter(BitgetTransport(), symbols=pair_symbols)
        return PaperAdapter(
            self._session_factory,
            market=public_market,
            symbol=pair_symbols[0],
            symbols=pair_symbols,
            initial_usdt=self.settings.paper_initial_usdt,
            initial_usdgo=self.settings.paper_initial_usdgo,
            fee_rate=self.settings.paper_fee_rate,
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

    async def _record_fee_snapshot(self, symbol: str) -> None:
        if self._session_factory is None or self.adapter is None:
            return
        try:
            rates = await self.adapter.fee_rates(symbol)
        except Exception as exc:  # noqa: BLE001 - fee info is advisory
            logger.warning("fee rates unavailable for %s: %s", symbol, exc)
            return
        async with self._session_factory() as session:
            session.add(
                FeeSnapshot(
                    mode=self.mode.value,
                    symbol=symbol,
                    maker=rates.maker,
                    taker=rates.taker,
                    source=rates.source,
                    fetched_at=rates.fetched_at or self._clock(),
                )
            )
            await session.commit()

    async def _record_all_fee_snapshots(self) -> None:
        for symbol in list(self.pairs):
            await self._record_fee_snapshot(symbol)

    # ------------------------------------------------------------------
    # gateways callbacks
    # ------------------------------------------------------------------
    async def _on_tick(self, symbol: str, ticker: Ticker) -> None:
        self._last_tickers[symbol] = ticker
        runner = self.pairs.get(symbol)
        if runner is not None and runner.runtime is not None:
            await runner.runtime.on_market(ticker)

    async def _on_private_event(self, event: PrivateEvent) -> None:
        if event.kind == "fill" and event.fill is not None:
            symbol = event.fill.symbol
        elif event.kind == "order" and event.order is not None:
            symbol = event.order.symbol
        else:
            return
        runner = self.pairs.get(symbol)
        if runner is None or runner.runtime is None:
            await self._log_engine_at_debug(
                "event_for_unknown_pair",
                {"symbol": symbol, "kind": event.kind},
            )
            return
        if event.kind == "fill" and event.fill is not None:
            await runner.runtime.on_fill_event(event.fill, self.mode)
        elif event.kind == "order" and event.order is not None:
            await runner.runtime.on_order_event(event.order, self.mode)

    async def _log_engine_at_debug(self, message: str, detail: dict[str, Any]) -> None:
        if self._session_factory is None:
            return
        with suppress(Exception):
            async with self._session_factory() as session:
                await log_system(
                    session, level="debug", source="engine", message=message, detail=detail
                )
                await session.commit()

    async def _on_private_state(self, state: str) -> None:
        if self.private_gateway is not None:
            await self._update_status(ws_private_state=state)
        if state in ("reconnecting", "disconnected"):
            for runner in self.pairs.values():
                if runner.runtime is not None:
                    runner.runtime.set_degraded(True)

    async def _on_private_reconnect(self) -> None:
        results: dict[str, bool] = {}
        for symbol in list(self.pairs):
            results[symbol] = await self._reconcile_now("reconnect", symbol=symbol)
            runner = self.pairs.get(symbol)
            if runner is not None and runner.runtime is not None:
                ok = results[symbol]
                runner.runtime.set_degraded(not ok)
                if ok:
                    await runner.runtime.evaluate(force=True)

    async def _on_public_state(self, symbol: str, state: str) -> None:
        await self._upsert_pair_status(symbol, ws_public_state=state)

    async def _on_public_reconnect(self, symbol: str) -> None:
        ok = await self._reconcile_now("reconnect", symbol=symbol)
        runner = self.pairs.get(symbol)
        if runner is not None and runner.runtime is not None:
            runner.runtime.set_degraded(not ok)
            if ok:
                await runner.runtime.evaluate(force=True)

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
        pairs = list(self.pairs.items())
        runs: dict[str, StrategyRun] = {}
        for symbol, runner in pairs:
            if runner.runtime is not None:
                with suppress(Exception):
                    run = await runner.runtime.active_run()
                    if run is not None:
                        runs[symbol] = run
        now = self._clock()
        async with self._session_factory() as session:
            row = await session.get(EngineStatus, 1)
            if row is None:
                row = EngineStatus(id=1)
                session.add(row)
            row.heartbeat_at = now
            row.mode = self.mode.value
            if self.private_gateway is not None:
                row.ws_private_state = self.private_gateway.state
            row.rate_limit_json = (
                getattr(self.adapter, "last_rate_limit", None) if self.adapter is not None else None
            )
            for symbol, runner in pairs:
                pair_row = await session.get(PairStatus, symbol)
                if pair_row is None:
                    pair_row = PairStatus(symbol=symbol)
                    session.add(pair_row)
                pair_row.mode = self.mode.value
                pair_row.ws_public_state = runner.gateway.state
                state, detail = self._pair_reconcile.get(symbol, ("unknown", None))
                pair_row.reconcile_state = state
                pair_row.reconcile_detail = detail
                pair_row.candles_state = (
                    runner.runtime.candles_state if runner.runtime is not None else "unknown"
                )
                run = runs.get(symbol)
                pair_row.active_run_id = run.id if run is not None else None
                ticker = self._last_tickers.get(symbol)
                if ticker is None:
                    snap = runner.gateway.snapshot()
                    ticker = snap.ticker
                    updated = snap.updated_at
                else:
                    updated = ticker.ts
                if ticker is not None:
                    pair_row.last_price = ticker.last
                    pair_row.last_bid = ticker.bid
                    pair_row.last_ask = ticker.ask
                    pair_row.last_price_at = updated or ticker.ts
                pair_row.updated_at = now
            await session.commit()

    async def _periodic_loop(self) -> None:
        last_reconcile = self._clock()
        last_recover = self._clock()
        last_balance = self._clock()
        last_eval = self._clock()
        last_retry = self._clock()
        while True:
            try:
                now = self._clock()
                if (now - last_eval).total_seconds() >= self.settings.strategy_eval_s:
                    last_eval = now
                    for runner in list(self.pairs.values()):
                        if runner.runtime is not None:
                            with suppress(Exception):
                                await runner.runtime.evaluate(force=True)
                if (now - last_reconcile).total_seconds() >= self.settings.reconcile_period_s:
                    last_reconcile = now
                    await self._reconcile_now("periodic")
                if (now - last_retry).total_seconds() >= self.settings.reconcile_period_s:
                    last_retry = now
                    await self._retry_unavailable_pairs()
                if (now - last_recover).total_seconds() >= 10.0:
                    last_recover = now
                    if self.orders is not None:
                        await self.orders.recover_unknown(mode=self.mode)
                if (now - last_balance).total_seconds() >= 30.0:
                    last_balance = now
                    for runner in list(self.pairs.values()):
                        if runner.runtime is not None:
                            with suppress(Exception):
                                await runner.runtime.refresh_balances(self.mode)
                            break
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("periodic engine task failed")
            await asyncio.sleep(0.5)

    # ------------------------------------------------------------------
    # reconciliation / helpers
    # ------------------------------------------------------------------
    async def _reconcile_now(self, trigger: str, symbol: str | None = None) -> bool:
        if self.reconciler is None:
            return False
        symbols = [symbol] if symbol is not None else list(self.pairs)
        all_good = True
        for sym in symbols:
            runner = self.pairs.get(sym)
            if runner is None:
                continue
            result = await self.reconciler.reconcile(
                mode=self.mode,
                symbol=sym,
                trigger=trigger,
            )
            good = result.ok and not result.warnings
            detail = "; ".join(result.warnings) if result.warnings else None
            if not result.ok and detail is None:
                detail = "reconcile_failed"
            state = "ok" if good else "failed"
            self._pair_reconcile[sym] = (state, detail)
            await self._upsert_pair_status(sym, reconcile_state=state, reconcile_detail=detail)
            if not good:
                all_good = False
                if runner.runtime is not None:
                    run = await runner.runtime.active_run()
                    if run is not None and run.status == RunStatus.RUNNING.value:
                        await runner.runtime.mark_needs_attention(run, "reconcile_failed")
        await self._update_engine_reconcile_state()
        return all_good

    async def _update_engine_reconcile_state(self) -> None:
        states = [self._pair_reconcile.get(sym, ("unknown", None))[0] for sym in self.pairs]
        if not states:
            return
        if all(state == "ok" for state in states):
            aggregate = "ok"
        elif all(state in ("failed", "unavailable") for state in states):
            aggregate = "failed"
        elif any(state in ("failed", "unavailable") for state in states):
            aggregate = "degraded"
        else:
            aggregate = "unknown"
        details = [
            f"{sym}: {detail}"
            for sym in self.pairs
            for state, detail in [self._pair_reconcile.get(sym, ("unknown", None))]
            if state in ("failed", "unavailable") and detail
        ]
        await self._update_status(
            reconcile_state=aggregate,
            reconcile_detail="; ".join(details) if details else None,
        )

    async def _upsert_pair_status(self, symbol: str, **values: Any) -> None:
        if self._session_factory is None:
            return
        with suppress(Exception):
            async with self._session_factory() as session:
                row = await session.get(PairStatus, symbol)
                if row is None:
                    row = PairStatus(symbol=symbol)
                    session.add(row)
                for key, value in values.items():
                    setattr(row, key, value)
                row.updated_at = self._clock()
                await session.commit()

    async def _reset_pair_status(self) -> None:
        if self._session_factory is None:
            return
        with suppress(Exception):
            async with self._session_factory() as session:
                rows = list(
                    (
                        await session.execute(
                            select(PairStatus).where(PairStatus.symbol.in_(list(self.pairs)))
                        )
                    ).scalars()
                )
                for row in rows:
                    row.mode = self.mode.value
                    row.ws_public_state = "disconnected"
                    row.reconcile_state = "unknown"
                    row.reconcile_detail = None
                    row.active_run_id = None
                    row.updated_at = self._clock()
                await session.commit()

    async def _working_pairs(self) -> list[dict[str, Any]]:
        if self._session_factory is None:
            return []
        async with self._session_factory() as session:
            runs = list(
                (
                    await session.execute(
                        select(StrategyRun)
                        .where(StrategyRun.status.in_(WORKING_RUN_STATUSES))
                        .order_by(StrategyRun.created_at, StrategyRun.id)
                    )
                ).scalars()
            )
            orders = list(
                (
                    await session.execute(
                        select(Order.symbol).where(
                            Order.mode == self.mode.value,
                            Order.status.in_(ACTIVE_ORDER_STATUSES),
                        )
                    )
                ).scalars()
            )
        pair_map: dict[str, dict[str, Any]] = {}
        for run in runs:
            entry = pair_map.setdefault(
                run.symbol,
                {"symbol": run.symbol, "run_id": None, "run_status": None, "open_orders": 0},
            )
            if entry["run_id"] is None:
                entry["run_id"] = run.id
                entry["run_status"] = run.status
        for symbol in orders:
            entry = pair_map.setdefault(
                symbol,
                {"symbol": symbol, "run_id": None, "run_status": None, "open_orders": 0},
            )
            entry["open_orders"] += 1
        return [pair_map[symbol] for symbol in sorted(pair_map)]

    async def _has_active_run(self) -> bool:
        return bool(await self._working_pairs())

    async def _has_open_orders(self) -> bool:
        return bool(await self._working_pairs())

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
