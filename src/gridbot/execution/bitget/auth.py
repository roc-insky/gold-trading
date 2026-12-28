"""Bitget v2 authentication: REST request signing and WebSocket login signing."""

from __future__ import annotations

import base64
import hashlib
import hmac


def _hmac_sha256_b64(secret: str, prehash: str) -> str:
    digest = hmac.new(secret.encode(), prehash.encode(), hashlib.sha256).digest()
    return base64.b64encode(digest).decode()


def sign(
    secret: str,
    timestamp: str,
    method: str,
    request_path: str,
    query: str,
    body: str,
) -> str:
    """Sign a Bitget v2 request: base64(HMAC_SHA256(secret, ts+METHOD+path?query+body))."""
    prehash = f"{timestamp}{method.upper()}{request_path}?{query}{body}"
    return _hmac_sha256_b64(secret, prehash)


def build_headers(
    api_key: str,
    secret: str,
    passphrase: str,
    timestamp: str,
    method: str,
    request_path: str,
    query: str,
    body: str,
) -> dict[str, str]:
    return {
        "ACCESS-KEY": api_key,
        "ACCESS-SIGN": sign(secret, timestamp, method, request_path, query, body),
        "ACCESS-TIMESTAMP": timestamp,
        "ACCESS-PASSPHRASE": passphrase,
        "Content-Type": "application/json",
    }


def ws_sign(secret: str, timestamp: str) -> str:
    """Sign the WebSocket login request."""
    return _hmac_sha256_b64(secret, f"{timestamp}GET/user/verify")
