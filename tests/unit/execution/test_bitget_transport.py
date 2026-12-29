from __future__ import annotations

import httpx
import pytest

from gridbot.execution.bitget.auth import sign
from gridbot.execution.bitget.transport import BitgetTransport, TokenBucket
from gridbot.execution.protocol import ExchangeRejected, ExchangeTransportError, RateLimitError


def make_transport(handler, **kwargs):
    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    params = {
        "api_key": "AK",
        "secret": "sec",
        "passphrase": "PP",
        "client": client,
        "clock": lambda: 1700000000.0,
    }
    params.update(kwargs)
    return BitgetTransport(**params)


async def test_public_get_no_auth_and_returns_data():
    seen = {}

    def handler(req):
        seen.update(headers=dict(req.headers), url=str(req.url))
        return httpx.Response(
            200, json={"code": "00000", "msg": "success", "data": {"serverTime": "1"}}
        )

    t = make_transport(handler)
    assert await t.request("GET", "/api/v2/public/time") == {"serverTime": "1"}
    assert "access-key" not in seen["headers"]
    await t.close()


async def test_private_get_signed():
    seen = {}

    def handler(req):
        seen.update(headers=dict(req.headers), url=str(req.url))
        return httpx.Response(200, json={"code": "00000", "msg": "success", "data": []})

    t = make_transport(handler)
    await t.request("GET", "/api/v2/spot/account/assets", params={"asset": "USDGO"}, auth=True)
    expected = sign("sec", "1700000000000", "GET", "/api/v2/spot/account/assets", "asset=USDGO", "")
    assert seen["headers"]["access-key"] == "AK"
    assert seen["headers"]["access-passphrase"] == "PP"
    assert seen["headers"]["access-timestamp"] == "1700000000000"
    assert seen["headers"]["access-sign"] == expected
    assert seen["url"].endswith("/api/v2/spot/account/assets?asset=USDGO")
    await t.close()


async def test_private_get_without_params_has_no_trailing_question_mark():
    seen = {}

    def handler(req):
        seen.update(headers=dict(req.headers), url=str(req.url))
        return httpx.Response(200, json={"code": "00000", "msg": "success", "data": []})

    t = make_transport(handler)
    await t.request("GET", "/api/v2/spot/account/assets", auth=True)
    expected = sign("sec", "1700000000000", "GET", "/api/v2/spot/account/assets", "", "")
    assert seen["headers"]["access-sign"] == expected
    assert seen["url"].endswith("/api/v2/spot/account/assets")
    await t.close()


async def test_post_body_is_compact_json_and_signed():
    seen = {}

    def handler(req):
        seen.update(headers=dict(req.headers), content=req.content)
        return httpx.Response(200, json={"code": "00000", "data": {"orderId": "1"}})

    t = make_transport(handler)
    await t.request(
        "POST",
        "/api/v2/spot/trade/place-order",
        body={"a": 1, "b": "x"},
        auth=True,
        retry=False,
    )
    assert seen["content"] == b'{"a":1,"b":"x"}'
    expected = sign(
        "sec",
        "1700000000000",
        "POST",
        "/api/v2/spot/trade/place-order",
        "",
        '{"a":1,"b":"x"}',
    )
    assert seen["headers"]["access-sign"] == expected
    await t.close()


async def test_error_code_raises_rejected():
    t = make_transport(lambda r: httpx.Response(200, json={"code": "40001", "msg": "bad sign"}))
    with pytest.raises(ExchangeRejected) as e:
        await t.request("GET", "/x", auth=True)
    assert e.value.code == "40001" and "bad sign" in e.value.message
    await t.close()


async def test_get_429_retries_then_succeeds():
    calls = []

    def handler(req):
        calls.append(req)
        if len(calls) == 1:
            return httpx.Response(429, json={"code": "429", "msg": "rate"})
        return httpx.Response(200, json={"code": "00000", "data": [1]})

    sleeps = []

    async def fake_sleep(s):
        sleeps.append(s)

    t = make_transport(handler, sleep=fake_sleep)
    assert await t.request("GET", "/x") == [1]
    assert len(calls) == 2 and sleeps == [0.5]
    await t.close()


async def test_post_timeout_not_retried():
    calls = []

    def handler(req):
        calls.append(req)
        raise httpx.ReadTimeout("timeout")

    t = make_transport(handler)
    with pytest.raises(ExchangeTransportError):
        await t.request(
            "POST",
            "/api/v2/spot/trade/place-order",
            body={"a": 1},
            auth=True,
            retry=False,
        )
    assert len(calls) == 1
    await t.close()


async def test_retries_exhausted_raise_transport_error():
    calls = []

    def handler(req):
        calls.append(req)
        return httpx.Response(503, json={"code": "503", "msg": "down"})

    sleeps = []

    async def fake_sleep(s):
        sleeps.append(s)

    t = make_transport(handler, sleep=fake_sleep)
    with pytest.raises(ExchangeTransportError):
        await t.request("GET", "/x")
    assert len(calls) == 3
    assert sleeps == [0.5, 1.0]
    await t.close()


async def test_429_exhausted_raises_rate_limit_error():
    def handler(req):
        return httpx.Response(429, json={"code": "429", "msg": "rate"})

    async def fake_sleep(s):
        pass

    t = make_transport(handler, sleep=fake_sleep)
    with pytest.raises(RateLimitError):
        await t.request("GET", "/x")
    await t.close()


async def test_rate_limit_headers_captured():
    def handler(req):
        return httpx.Response(
            200,
            headers={"X-Ratelimit-Remaining": "99", "X-Other": "1"},
            json={"code": "00000", "data": None},
        )

    t = make_transport(handler)
    await t.request("GET", "/x")
    assert t.last_rate_limit["X-Ratelimit-Remaining"] == "99"
    assert "X-Other" not in t.last_rate_limit
    await t.close()


async def test_auth_without_credentials_raises_runtime_error():
    t = make_transport(lambda r: httpx.Response(200, json={"code": "00000"}), api_key=None)
    with pytest.raises(RuntimeError):
        await t.request("GET", "/x", auth=True)
    await t.close()


async def test_token_bucket_waits_when_empty_and_respects_burst():
    now = [0.0]
    sleeps = []

    def clock():
        return now[0]

    async def fake_sleep(s):
        sleeps.append(s)
        now[0] += s

    bucket = TokenBucket(10.0, 1, clock=clock, sleep=fake_sleep)
    await bucket.acquire()
    await bucket.acquire()
    assert sleeps == [pytest.approx(0.1)]

    burst_bucket = TokenBucket(1.0, 3, clock=clock, sleep=fake_sleep)
    await burst_bucket.acquire()
    await burst_bucket.acquire()
    await burst_bucket.acquire()
    assert sleeps == [pytest.approx(0.1)]
