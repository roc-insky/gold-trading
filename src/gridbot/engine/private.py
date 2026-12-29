"""Private websocket gateway with exponential reconnect."""

from __future__ import annotations

import asyncio
import inspect
import logging
from collections.abc import Awaitable, Callable
from contextlib import suppress
from datetime import UTC, datetime
from typing import Any

from gridbot.domain.types import PrivateEvent
from gridbot.execution.protocol import ExchangeTransportError

logger = logging.getLogger(__name__)


def _utcnow() -> datetime:
    return datetime.now(UTC)


class PrivateGateway:
    """Owns the private event stream and reconnects with capped backoff."""

    def __init__(
        self,
        adapter: Any,
        *,
        on_event: Callable[[PrivateEvent], Awaitable[None] | None] | None = None,
        on_reconnect: Callable[[], Awaitable[None] | None] | None = None,
        clock: Callable[[], datetime] = _utcnow,
        on_state: Callable[[str], Awaitable[None] | None] | None = None,
        base_backoff_s: float = 1.0,
        max_backoff_s: float = 30.0,
    ) -> None:
        self._adapter = adapter
        self._on_event = on_event
        self._on_reconnect = on_reconnect
        self._clock = clock
        self._on_state = on_state
        self._base_backoff_s = base_backoff_s
        self._max_backoff_s = max_backoff_s
        self._state = "disconnected"
        self._task: asyncio.Task[None] | None = None
        self._stop = asyncio.Event()

    @property
    def state(self) -> str:
        return self._state

    async def start(self) -> None:
        if self._task is not None and not self._task.done():
            return
        self._stop.clear()
        self._task = asyncio.create_task(self._run(), name="private-gateway")

    async def stop(self) -> None:
        self._stop.set()
        task = self._task
        self._task = None
        if task is not None:
            task.cancel()
            with suppress(asyncio.CancelledError):
                await task
        await self._set_state("disconnected")

    async def _set_state(self, state: str) -> None:
        if state == self._state:
            return
        self._state = state
        if self._on_state is None:
            return
        try:
            await _maybe_await(self._on_state(state))
        except Exception:
            logger.exception("private state handler failed")

    async def _emit_event(self, event: PrivateEvent) -> None:
        if self._on_event is None:
            return
        try:
            await _maybe_await(self._on_event(event))
        except Exception:
            logger.exception("private event handler failed")

    async def _notify_reconnect(self) -> None:
        if self._on_reconnect is None:
            return
        await _maybe_await(self._on_reconnect())

    async def _run(self) -> None:
        backoff = self._base_backoff_s
        reconnect_pending = False
        while not self._stop.is_set():
            stream = None
            pending: asyncio.Task[PrivateEvent] | None = None
            stop_waiter: asyncio.Task[bool] | None = None
            confirmed = False
            try:
                stream = self._adapter.private_stream()
                iterator = stream.__aiter__()
                stop_waiter = asyncio.ensure_future(self._stop.wait())
                pending = asyncio.ensure_future(iterator.__anext__())
                while not self._stop.is_set():
                    await asyncio.wait(
                        {pending, stop_waiter},
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                    if stop_waiter.done():
                        break
                    try:
                        event = pending.result()
                    except StopAsyncIteration:
                        raise ExchangeTransportError("private stream ended") from None
                    notify_reconnect = False
                    if not confirmed:
                        # The adapter stream only connects on its first item;
                        # treat that item as the connection confirmation.
                        confirmed = True
                        backoff = self._base_backoff_s
                        await self._set_state("connected")
                        if reconnect_pending:
                            reconnect_pending = False
                            notify_reconnect = True
                    await self._emit_event(event)
                    if notify_reconnect:
                        await self._notify_reconnect()
                    pending = asyncio.ensure_future(iterator.__anext__())
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 - reconnect on any transport failure
                logger.warning("private websocket error: %s", exc)
            finally:
                if stop_waiter is not None and not stop_waiter.done():
                    stop_waiter.cancel()
                    with suppress(asyncio.CancelledError):
                        await stop_waiter
                if pending is not None and not pending.done():
                    pending.cancel()
                    with suppress(asyncio.CancelledError):
                        await pending
                if stream is not None:
                    aclose = getattr(stream, "aclose", None)
                    if aclose is not None:
                        with suppress(Exception):
                            await aclose()
            if self._stop.is_set():
                break
            reconnect_pending = True
            await self._set_state("reconnecting")
            with suppress(TimeoutError):
                await asyncio.wait_for(self._stop.wait(), timeout=backoff)
            backoff = min(backoff * 2, self._max_backoff_s)


async def _maybe_await(value: Any) -> None:
    if inspect.isawaitable(value):
        await value
