"""Unit tests for canonical trading-pair helpers."""

from __future__ import annotations

import pytest

from gridbot.domain.symbols import (
    is_valid_symbol,
    normalize_symbol,
    symbol_to_token,
    token_to_symbol,
)


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("BTC/USDT", "BTC/USDT"),
        ("btc/usdt", "BTC/USDT"),
        ("  eth-usdt  ", "ETH/USDT"),
        ("SOL/USDC", "SOL/USDC"),
        ("1000PEPE/USDT", "1000PEPE/USDT"),
    ],
)
def test_normalize_symbol_accepts_slash_and_hyphen(raw: str, expected: str) -> None:
    assert normalize_symbol(raw) == expected


@pytest.mark.parametrize(
    "raw",
    [
        "",
        "   ",
        "BTCUSDT",
        "BTC/USDT-",
        "BTC//USDT",
        "/USDT",
        "BTC/",
        "BTC USDT",
        "BTC/USDT/ETH",
        "BTC_USDT",
        "ABCDEFGHIJKLMNOP/USDT",
        "BTC/ABCDEFGHIJKLMNOP",
    ],
)
def test_normalize_symbol_rejects_malformed_input(raw: str) -> None:
    with pytest.raises(ValueError, match="BASE/QUOTE"):
        normalize_symbol(raw)


def test_is_valid_symbol_requires_canonical_form() -> None:
    assert is_valid_symbol("BTC/USDT")
    assert not is_valid_symbol("btc/usdt")
    assert not is_valid_symbol("BTC-USDT")
    assert not is_valid_symbol("BTCUSDT")


def test_symbol_token_roundtrip() -> None:
    assert symbol_to_token("BTC/USDT") == "BTC-USDT"
    assert token_to_symbol("BTC-USDT") == "BTC/USDT"
    assert token_to_symbol("btc-usdt") == "BTC/USDT"


def test_token_to_symbol_rejects_slashes() -> None:
    with pytest.raises(ValueError, match="BASE/QUOTE"):
        token_to_symbol("BTC/USDT")
