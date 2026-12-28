"""Bitget v2 WebSocket public/private streams (single connection, app-level ping)."""

from __future__ import annotations

import asyncio
import json
import time
from collections.abc import AsyncIterator, Callable, Sequence
from typing import Any

import websockets
from websockets.exceptions import ConnectionClosed

from gridbot.execution.bitget.auth import ws_sign
from gridbot.execution.protocol import ExchangeError, ExchangeRejected, ExchangeTransportError

PUBLIC_WS_URL = "wss://ws.bitget.com/v2/ws/public"
PRIVATE_WS_URL = "wss://ws.bitget.com/v2/ws/private"

_FLOW_EVENTS = frozenset({"subscribe", "unsubscribe", "pong", "login"})
_CLOSED = (ConnectionClosed, OSError)


def _ping() -> str:
    return json.dumps({"op": "ping"})


def _pong() -> str:
    return json.dumps({"op": "pong"})


async def _read_messages(ws: Any, ping_interval_s: float) -> AsyncIterator[dict[str, Any]]:
    while True:
        try:
            raw = await asyncio.wait_for(ws.recv(), timeout=ping_interval_s)
        except TimeoutError:
            await ws.send(_ping())
            continue
        message = json.loads(raw)
        if not isinstance(message, dict):
            continue
        if message.get("op") == "ping":
            await ws.send(_pong())
            continue
        if message.get("event") in _FLOW_EVENTS or message.get("op") == "pong":
            continue
        if message.get("event") == "error":
            raise ExchangeRejected(
                str(message.get("code", "ws_error")), str(message.get("msg", ""))
            )
        yield message


async def stream_public(
    subscriptions: Sequence[dict[str, Any]],
    *,
    connect: Callable[[str], Any] = websockets.connect,
    ping_interval_s: float = 20.0,
) -> AsyncIterator[dict[str, Any]]:
    """Yield raw public messages for ``subscriptions`` on one connection."""
    try:
        async with connect(PUBLIC_WS_URL) as ws:
            await ws.send(json.dumps({"op": "subscribe", "args": list(subscriptions)}))
            async for message in _read_messages(ws, ping_interval_s):
                yield message
    except ExchangeError:
        raise
    except _CLOSED as exc:
        raise ExchangeTransportError(f"public websocket closed: {exc}") from exc


async def stream_private(
    api_key: str,
    secret: str,
    passphrase: str,
    subscriptions: Sequence[dict[str, Any]],
    *,
    connect: Callable[[str], Any] = websockets.connect,
    ping_interval_s: float = 20.0,
) -> AsyncIterator[dict[str, Any]]:
    """Log in, subscribe, then yield raw private messages on one connection."""
    try:
        async with connect(PRIVATE_WS_URL) as ws:
            timestamp = str(int(time.time() * 1000))
            sign = ws_sign(secret, timestamp)
            await ws.send(
                json.dumps(
                    {
                        "op": "login",
                        "args": [
                            {
                                "apiKey": api_key,
                                "passphrase": passphrase,
                                "timestamp": timestamp,
                                "sign": sign,
                            }
                        ],
                    }
                )
            )
            while True:
                try:
                    raw = await asyncio.wait_for(ws.recv(), timeout=ping_interval_s)
                except TimeoutError as exc:
                    raise ExchangeTransportError("private websocket login timeout") from exc
                message = json.loads(raw)
                if not isinstance(message, dict):
                    continue
                if message.get("op") == "ping":
                    await ws.send(_pong())
                    continue
                if message.get("event") == "login":
                    if str(message.get("code", "")) != "0":
                        raise ExchangeRejected("login_failed", str(message.get("msg", "")))
                    break
                if message.get("event") == "error":
                    raise ExchangeRejected(
                        "login_failed",
                        str(message.get("msg", message.get("code", ""))),
                    )
            await ws.send(json.dumps({"op": "subscribe", "args": list(subscriptions)}))
            async for message in _read_messages(ws, ping_interval_s):
                yield message
    except ExchangeError:
        raise
    except _CLOSED as exc:
        raise ExchangeTransportError(f"private websocket closed: {exc}") from exc
