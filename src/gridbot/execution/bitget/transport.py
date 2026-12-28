"""HTTP transport for Bitget v2 REST with signing, rate limiting, and retries."""

from __future__ import annotations

import asyncio
import json
import time
from collections.abc import Awaitable, Callable
from typing import Any
from urllib.parse import urlencode

import httpx

from gridbot.execution.bitget.auth import build_headers
from gridbot.execution.protocol import (
    ExchangeRejected,
    ExchangeTransportError,
    RateLimitError,
)

_BACKOFF = (0.5, 1.0, 2.0)
_MAX_ATTEMPTS = 3


class TokenBucket:
    """Async token bucket: capacity ``burst``, refill rate ``rate`` tokens/second."""

    def __init__(
        self,
        rate: float,
        burst: int,
        *,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> None:
        if rate <= 0:
            raise ValueError("rate must be positive")
        if burst < 1:
            raise ValueError("burst must be at least 1")
        self.rate = float(rate)
        self.burst = int(burst)
        self._clock = clock
        self._sleep = sleep
        self._tokens = float(burst)
        self._updated = clock()

    async def acquire(self) -> None:
        while True:
            now = self._clock()
            elapsed = max(0.0, now - self._updated)
            self._tokens = min(float(self.burst), self._tokens + elapsed * self.rate)
            self._updated = now
            if self._tokens >= 1.0:
                self._tokens -= 1.0
                return
            wait = (1.0 - self._tokens) / self.rate
            await self._sleep(wait)


def _try_json(response: httpx.Response) -> Any:
    try:
        return response.json()
    except ValueError:
        return None


class BitgetTransport:
    def __init__(
        self,
        base_url: str = "https://api.bitget.com",
        *,
        api_key: str | None = None,
        secret: str | None = None,
        passphrase: str | None = None,
        client: httpx.AsyncClient | None = None,
        clock: Callable[[], float] = time.time,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
        rate_limiter: TokenBucket | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self._api_key = api_key
        self._secret = secret
        self._passphrase = passphrase
        self._owns_client = client is None
        self._client = client or httpx.AsyncClient(timeout=10.0)
        self._clock = clock
        self._sleep = sleep
        self.rate_limiter = rate_limiter
        self.last_rate_limit: dict[str, str] = {}

    @property
    def api_key(self) -> str | None:
        return self._api_key

    @property
    def secret(self) -> str | None:
        return self._secret

    @property
    def passphrase(self) -> str | None:
        return self._passphrase

    async def close(self) -> None:
        if self._owns_client:
            await self._client.aclose()

    def _capture_rate_limit(self, headers: httpx.Headers) -> None:
        for raw_key, raw_value in headers.raw:
            key = raw_key.decode("latin-1")
            if "ratelimit" in key.lower():
                self.last_rate_limit[key] = raw_value.decode("latin-1")

    def _headers(self, method: str, path: str, query: str, content: str | None) -> dict[str, str]:
        if not (self._api_key and self._secret and self._passphrase):
            raise RuntimeError("API credentials are required for authenticated requests")
        timestamp = str(int(self._clock() * 1000))
        return build_headers(
            self._api_key,
            self._secret,
            self._passphrase,
            timestamp,
            method,
            path,
            query,
            content or "",
        )

    async def request(
        self,
        method: str,
        path: str,
        *,
        params: dict[str, Any] | None = None,
        body: Any | None = None,
        auth: bool = False,
        retry: bool = True,
    ) -> Any:
        method_upper = method.upper()
        if auth and not (self._api_key and self._secret and self._passphrase):
            raise RuntimeError("API credentials are required for authenticated requests")
        if self.rate_limiter is not None:
            await self.rate_limiter.acquire()

        query = urlencode(params) if params else ""
        url = f"{self.base_url}{path}" + (f"?{query}" if query else "")
        content = json.dumps(body, separators=(",", ":")) if body is not None else None
        attempts = _MAX_ATTEMPTS if retry else 1

        for attempt in range(attempts):
            headers = self._headers(method_upper, path, query, content) if auth else {}
            try:
                response = await self._client.request(
                    method_upper, url, content=content, headers=headers
                )
            except httpx.TimeoutException as exc:
                error: Exception = ExchangeTransportError(f"timeout: {exc}")
            except httpx.HTTPError as exc:
                error = ExchangeTransportError(f"network error: {exc}")
            else:
                self._capture_rate_limit(response.headers)
                if response.status_code == 429:
                    error = RateLimitError(f"rate limited: {response.text}")
                elif response.status_code >= 500:
                    error = ExchangeTransportError(f"http {response.status_code}: {response.text}")
                elif response.status_code >= 400:
                    payload = _try_json(response)
                    if isinstance(payload, dict) and payload.get("code") not in (
                        None,
                        "00000",
                    ):
                        raise ExchangeRejected(
                            str(payload.get("code")),
                            str(payload.get("msg", response.text)),
                        )
                    raise ExchangeTransportError(f"http {response.status_code}: {response.text}")
                else:
                    payload = _try_json(response)
                    if not isinstance(payload, dict):
                        raise ExchangeTransportError(f"invalid json response: {response.text}")
                    code = payload.get("code")
                    if code != "00000":
                        raise ExchangeRejected(str(code), str(payload.get("msg", "")))
                    return payload.get("data")

            if attempt + 1 >= attempts:
                raise error
            await self._sleep(_BACKOFF[attempt])

        raise ExchangeTransportError("request failed")
