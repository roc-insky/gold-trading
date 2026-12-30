"""Canonical trading-pair representation helpers.

Canonical symbols look like ``BTC/USDT`` (uppercase, ``BASE/QUOTE``).  Page
URLs use a hyphen token (``BTC-USDT``) because slashes complicate routing.
Everything else in the system (DB rows, command payloads, logs, adapter calls)
uses the canonical form.
"""

from __future__ import annotations

import re

_SYMBOL_RE = re.compile(r"^[A-Z0-9]{1,15}/[A-Z0-9]{1,15}$")
_INVALID_SYMBOL_MESSAGE = "交易对格式应为 BASE/QUOTE，例如 BTC/USDT"


def normalize_symbol(raw: str) -> str:
    """Normalize user input to ``BASE/QUOTE`` or raise ``ValueError``.

    Accepts ``BTC/USDT`` or ``BTC-USDT`` (case-insensitive, surrounding
    whitespace ignored).  Anything else, including ``BTCUSDT``, is rejected:
    we never guess how a separator-less input should be split.
    """
    if not isinstance(raw, str):
        raise ValueError(_INVALID_SYMBOL_MESSAGE)  # noqa: TRY004
    text = raw.strip().upper()
    if "/" in text and "-" in text:
        raise ValueError(_INVALID_SYMBOL_MESSAGE)
    if "-" in text:
        text = text.replace("-", "/")
    if not _SYMBOL_RE.fullmatch(text):
        raise ValueError(_INVALID_SYMBOL_MESSAGE)
    return text


def is_valid_symbol(symbol: str) -> bool:
    """True when ``symbol`` is already in canonical form."""
    return isinstance(symbol, str) and bool(_SYMBOL_RE.fullmatch(symbol))


def symbol_to_token(symbol: str) -> str:
    return normalize_symbol(symbol).replace("/", "-")


def token_to_symbol(token: str) -> str:
    """Convert a URL token back to canonical form; reject slashes."""
    if not isinstance(token, str) or "/" in token:
        raise ValueError(_INVALID_SYMBOL_MESSAGE)
    return normalize_symbol(token)
