"""Tests for Bitget WebSocket streams and adapter event mapping."""

from __future__ import annotations

import asyncio
import json
from decimal import Decimal
from typing import Any

import pytest
from websockets.exceptions import ConnectionClosed

from gridbot.domain.types import Balance, OrderStatus
from gridbot.execution.bitget.auth import ws_sign
from gridbot.execution.bitget.classic import ClassicSpotAdapter
from gridbot.execution.bitget.transport import BitgetTransport
from gridbot.execution.bitget.ws import (
    PRIVATE_WS_URL,
    PUBLIC_WS_URL,
    stream_private,
    stream_public,
)
from gridbot.execution.protocol import ExchangeTransportError


class FakeWs:
    def __init__(self, messages: list[Any] | None = None, *, timeouts: int = 0) -> None:
        self._incoming: list[str] = [
            m if isinstance(m, str) else json.dumps(m) for m in (messages or [])
        ]
        self._timeouts = timeouts
        self.sent: list[str] = []

    async def send(self, raw: str) -> None:
        self.sent.append(raw)

    async def recv(self) -> str:
        if self._timeouts > 0:
            self._timeouts -= 1
            raise TimeoutError
        if not self._incoming:
            raise ConnectionClosed(None, None)  # type: ignore[arg-type]
        return self._incoming.pop(0)


class FakeConnect:
    def __init__(self, ws: FakeWs) -> None:
        self._ws = ws
        self.urls: list[str] = []

    def __call__(self, url: str) -> FakeConnect:
        self.urls.append(url)
        return self

    async def __aenter__(self) -> FakeWs:
        return self._ws

    async def __aexit__(self, *exc_info: object) -> bool:
        return False


@pytest.mark.asyncio
async def test_public_stream_subscribes_and_answers_text_ping_and_idle_ping() -> None:
    ws = FakeWs(
        [
            "ping",
            "pong",
            {"event": "subscribe", "arg": {"channel": "ticker"}},
            {"arg": {"channel": "ticker"}, "data": [{"lastPr": "1"}]},
        ],
        timeouts=1,
    )
    factory = FakeConnect(ws)
    subscription = [{"instType": "SPOT", "channel": "ticker", "instId": "USDGOUSDT"}]
    received: list[dict[str, Any]] = []
    with pytest.raises(ExchangeTransportError):
        async for message in stream_public(subscription, connect=factory, ping_interval_s=0.05):
            received.append(message)
    assert factory.urls == [PUBLIC_WS_URL]
    assert json.loads(ws.sent[0]) == {"op": "subscribe", "args": subscription}
    assert "ping" in ws.sent
    assert "pong" in ws.sent
    assert all(not raw.startswith("{") for raw in ws.sent[1:])
    assert received == [{"arg": {"channel": "ticker"}, "data": [{"lastPr": "1"}]}]


class StreamingWs:
    """Yields messages with a small delay; never goes idle long enough for timeout."""

    def __init__(self, count: int, delay: float) -> None:
        self._count = count
        self._delay = delay
        self.sent: list[str] = []

    async def send(self, raw: str) -> None:
        self.sent.append(raw)

    async def recv(self) -> str:
        if self._count <= 0:
            raise ConnectionClosed(None, None)  # type: ignore[arg-type]
        self._count -= 1
        await asyncio.sleep(self._delay)
        return json.dumps({"arg": {"channel": "ticker"}, "data": [{"lastPr": "1"}]})


@pytest.mark.asyncio
async def test_public_stream_sends_ping_while_messages_keep_flowing() -> None:
    ws = StreamingWs(count=8, delay=0.02)
    factory = FakeConnect(ws)
    with pytest.raises(ExchangeTransportError):
        async for _ in stream_public([], connect=factory, ping_interval_s=0.05):
            pass
    assert "ping" in ws.sent[1:], "ping must be sent on a timer even with continuous data"


@pytest.mark.asyncio
async def test_public_stream_rejects_malformed_frame() -> None:
    ws = FakeWs(["not-json"])
    factory = FakeConnect(ws)
    with pytest.raises(ExchangeTransportError):
        async for _ in stream_public([], connect=factory, ping_interval_s=0.05):
            pass


@pytest.mark.asyncio
async def test_private_stream_logs_in_then_subscribes() -> None:
    ws = FakeWs(
        [
            {"event": "login", "code": 0, "msg": ""},
            {"event": "subscribe", "arg": {"channel": "orders"}},
            {"arg": {"channel": "orders"}, "data": [{"orderId": "1"}]},
        ]
    )
    factory = FakeConnect(ws)
    subscription = [{"instType": "SPOT", "channel": "orders", "instId": "default"}]
    received: list[dict[str, Any]] = []
    with pytest.raises(ExchangeTransportError):
        async for message in stream_private(
            "key",
            "secret",
            "pass",
            subscription,
            connect=factory,
            ping_interval_s=0.05,
        ):
            received.append(message)
    assert factory.urls == [PRIVATE_WS_URL]
    login = json.loads(ws.sent[0])
    assert login["op"] == "login"
    arg = login["args"][0]
    assert arg["apiKey"] == "key"
    assert arg["passphrase"] == "pass"
    assert arg["sign"] == ws_sign("secret", arg["timestamp"])
    assert json.loads(ws.sent[1]) == {"op": "subscribe", "args": subscription}
    assert received == [{"arg": {"channel": "orders"}, "data": [{"orderId": "1"}]}]


@pytest.mark.asyncio
async def test_private_stream_raises_rejected_on_failed_login() -> None:
    from gridbot.execution.protocol import ExchangeRejected

    ws = FakeWs([{"event": "login", "code": 30001, "msg": "bad key"}])
    factory = FakeConnect(ws)
    with pytest.raises(ExchangeRejected) as exc_info:
        async for _ in stream_private(
            "key", "secret", "pass", [], connect=factory, ping_interval_s=0.05
        ):
            pass
    assert exc_info.value.code == "login_failed"
    assert "bad key" in str(exc_info.value)


@pytest.mark.asyncio
async def test_adapter_market_stream_maps_events() -> None:
    ws = FakeWs(
        [
            {
                "arg": {"channel": "ticker", "instId": "USDGOUSDT"},
                "data": [
                    {
                        "instId": "USDGOUSDT",
                        "lastPr": "1.0009",
                        "bidPr": "1.0008",
                        "askPr": "1.0009",
                        "high24h": "1.0010",
                        "low24h": "1.0005",
                        "ts": "1700000000000",
                    }
                ],
            },
            {
                "arg": {"channel": "books5", "instId": "USDGOUSDT"},
                "data": [
                    {
                        "instId": "USDGOUSDT",
                        "bids": [["1.0008", "10"]],
                        "asks": [["1.0009", "5"]],
                        "ts": "1700000000001",
                    }
                ],
            },
            {
                "arg": {"channel": "trade", "instId": "USDGOUSDT"},
                "data": [
                    {
                        "instId": "USDGOUSDT",
                        "price": "1.0009",
                        "size": "3",
                        "ts": "1700000000002",
                    }
                ],
            },
        ]
    )
    adapter = ClassicSpotAdapter(
        BitgetTransport(),
        symbols=("USDGO/USDT",),
        connect=FakeConnect(ws),
    )
    events = []
    with pytest.raises(ExchangeTransportError):
        async for event in adapter.market_stream("USDGO/USDT", ["ticker", "orderbook", "trade"]):
            events.append(event)
    subscribe = json.loads(ws.sent[0])
    assert subscribe["args"] == [
        {"instType": "SPOT", "channel": "ticker", "instId": "USDGOUSDT"},
        {"instType": "SPOT", "channel": "books5", "instId": "USDGOUSDT"},
        {"instType": "SPOT", "channel": "trade", "instId": "USDGOUSDT"},
    ]
    assert [event.kind for event in events] == ["ticker", "orderbook", "trade"]
    ticker = events[0].ticker
    assert ticker is not None
    assert ticker.last == Decimal("1.0009")
    book = events[1].orderbook
    assert book is not None and book.best_bid == Decimal("1.0008")
    trade = events[2].trade
    assert trade is not None and trade.quantity == Decimal("3")


@pytest.mark.asyncio
async def test_adapter_private_stream_maps_order_fill_and_account() -> None:
    ws = FakeWs(
        [
            {"event": "login", "code": "0", "msg": ""},
            {
                "arg": {"channel": "orders", "instId": "default"},
                "data": [
                    {
                        "instId": "ETHUSDT",
                        "orderId": "other",
                        "clientOid": "x",
                        "side": "buy",
                        "orderType": "limit",
                        "size": "1",
                        "newSize": "1",
                        "status": "live",
                    },
                    {
                        "instId": "USDGOUSDT",
                        "orderId": "9001",
                        "clientOid": "gbot-x",
                        "side": "buy",
                        "orderType": "limit",
                        "price": "1.0007",
                        "size": "25",
                        "newSize": "24.98",
                        "baseVolume": "4",
                        "accBaseVolume": "10",
                        "priceAvg": "1.0007",
                        "status": "partially_filled",
                        "feeDetail": [{"feeCoin": "USDGO", "fee": "-0.01"}],
                        "fillFee": "-0.004",
                        "fillFeeCoin": "USDGO",
                        "cTime": "1700000000000",
                        "uTime": "1700000000001",
                    },
                ],
            },
            {
                "arg": {"channel": "fill", "instId": "default"},
                "data": [
                    {
                        "symbol": "USDGOUSDT",
                        "tradeId": "t1",
                        "orderId": "9001",
                        "clientOid": "gbot-x",
                        "side": "buy",
                        "priceAvg": "1.0007",
                        "size": "10",
                        "amount": "10.007",
                        "feeDetail": [
                            {
                                "feeCoin": "USDGO",
                                "deduction": "no",
                                "totalDeductionFee": "0",
                                "totalFee": "0.015",
                            }
                        ],
                        "cTime": "1700000000002",
                    }
                ],
            },
            {
                "arg": {"channel": "account", "coin": "default"},
                "data": [{"coin": "USDT", "available": "100", "frozen": "5"}],
            },
        ]
    )
    transport = BitgetTransport(api_key="key", secret="secret", passphrase="pass")
    adapter = ClassicSpotAdapter(transport, symbols=("USDGO/USDT",), connect=FakeConnect(ws))
    events = []
    with pytest.raises(ExchangeTransportError):
        async for event in adapter.private_stream():
            events.append(event)
    assert json.loads(ws.sent[1])["args"] == [
        {"instType": "SPOT", "channel": "orders", "instId": "default"},
        {"instType": "SPOT", "channel": "fill", "instId": "default"},
        {"instType": "SPOT", "channel": "account", "coin": "default"},
    ]
    assert [event.kind for event in events] == ["order", "fill", "account"]
    order = events[0].order
    assert order is not None
    assert order.client_oid == "gbot-x"
    assert order.status is OrderStatus.PARTIALLY_FILLED
    assert order.quantity == Decimal("24.98")
    assert order.filled_qty == Decimal("10")
    assert order.fee == Decimal("0.01")
    assert order.fee_currency == "USDGO"
    fill = events[1].fill
    assert fill is not None
    assert fill.price == Decimal("1.0007")
    assert fill.quantity == Decimal("10")
    assert fill.quote_amount == Decimal("10.007")
    assert fill.fee == Decimal("0.015")
    assert fill.fee_currency == "USDGO"
    account = events[2].balances
    assert account == (Balance(asset="USDT", available=Decimal("100"), frozen=Decimal("5")),)


@pytest.mark.asyncio
async def test_adapter_private_stream_requires_credentials() -> None:
    adapter = ClassicSpotAdapter(BitgetTransport(), symbols=("USDGO/USDT",))
    with pytest.raises(ExchangeTransportError):
        async for _ in adapter.private_stream():
            pass
