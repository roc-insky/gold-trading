"""Bitget v2 WebSocket public/private streams (single connection, app-level ping)."""

from __future__ import annotations

import asyncio
import json
import time
from collections.abc import AsyncIterator, Callable, Sequence
from typing import Any

import websockets
from websockets.exceptions import ConnectionClosed, WebSocketException

from gridbot.execution.bitget.auth import ws_sign
from gridbot.execution.protocol import ExchangeError, ExchangeRejected, ExchangeTransportError

PUBLIC_WS_URL = "wss://ws.bitget.com/v2/ws/public"
PRIVATE_WS_URL = "wss://ws.bitget.com/v2/ws/private"

_FLOW_EVENTS = frozenset({"subscribe", "unsubscribe", "pong", "login"})
_CLOSED = (ConnectionClosed, OSError, WebSocketException, TimeoutError)
_PING = "ping"
_PONG = "pong"


def _decode(raw: Any) -> str:
    if isinstance(raw, bytes):
        try:
            return raw.decode("utf-8")
        except UnicodeDecodeError as exc:
            raise ExchangeTransportError("websocket frame is not valid UTF-8") from exc
    return str(raw)


async def _handle_text_frame(ws: Any, raw: Any) -> dict[str, Any] | None:
    """Return a data message, or None for protocol control frames (ping/pong)."""
    text = _decode(raw).strip()
    if text == _PING:
        await ws.send(_PONG)
        return None
    if text == _PONG:
        return None
    try:
        message = json.loads(text)
    except ValueError as exc:
        raise ExchangeTransportError("malformed websocket frame") from exc
    if not isinstance(message, dict):
        return None
    if message.get("op") == "ping":
        await ws.send(_PONG)
        return None
    if message.get("op") == "pong":
        return None
    return message


async def _read_messages(ws: Any, ping_interval_s: float) -> AsyncIterator[dict[str, Any]]:
    last_ping = time.monotonic()
    while True:
        remaining = ping_interval_s - (time.monotonic() - last_ping)
        if remaining <= 0:
            await ws.send(_PING)
            last_ping = time.monotonic()
            remaining = ping_interval_s
        try:
            raw = await asyncio.wait_for(ws.recv(), timeout=remaining)
        except TimeoutError:
            await ws.send(_PING)
            last_ping = time.monotonic()
            continue
        message = await _handle_text_frame(ws, raw)
        if message is None:
            continue
        if message.get("event") in _FLOW_EVENTS:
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
                message = await _handle_text_frame(ws, raw)
                if message is None:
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
