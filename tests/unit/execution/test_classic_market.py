from __future__ import annotations

from decimal import Decimal

import httpx
import pytest

from gridbot.domain.types import SymbolRules
from gridbot.execution.bitget.classic import ClassicSpotAdapter
from gridbot.execution.bitget.mappings import (
    from_exchange_symbol,
    parse_orderbook,
    parse_symbol_rules,
    parse_ticker,
    to_exchange_symbol,
)
from gridbot.execution.bitget.transport import BitgetTransport

D = Decimal

SYMBOL_DATA = {
    "symbol": "USDGOUSDT",
    "baseCoin": "USDGO",
    "quoteCoin": "USDT",
    "minTradeAmount": "0",
    "maxTradeAmount": "900000000000000000000",
    "takerFeeRate": "0.001",
    "makerFeeRate": "0.001",
    "pricePrecision": "4",
    "quantityPrecision": "4",
    "minTradeUSDT": "1",
    "maxLimitOrderValue": "20000000",
    "maxMarketOrderValue": "1000000",
}
TICKER_DATA = {
    "open": "1.0007",
    "symbol": "USDGOUSDT",
    "high24h": "1.0009",
    "low24h": "1.0006",
    "lastPr": "1.0008",
    "bidPr": "1.0008",
    "askPr": "1.0009",
    "ts": "1798432232306",
}
BOOK_DATA = {
    "asks": [["1.0009", "151722.7560"]],
    "bids": [["1.0008", "3999427.1688"]],
    "ts": "1798432234661",
}


def ok(data):
    return httpx.Response(200, json={"code": "00000", "msg": "success", "data": data})


def make_classic(handler, *, symbols=("USDGO/USDT",)):
    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    transport = BitgetTransport(
        api_key="AK",
        secret="sec",
        passphrase="PP",
        client=client,
        clock=lambda: 1700000000.0,
    )
    return ClassicSpotAdapter(transport, symbols=symbols)


async def test_symbol_rules_parses_live_shape():
    calls = []

    def handler(req):
        calls.append(str(req.url))
        return ok([SYMBOL_DATA])

    a = make_classic(handler)
    r = await a.symbol_rules("USDGO/USDT")
    assert r == SymbolRules(
        "USDGO/USDT",
        "USDGO",
        "USDT",
        D("0.0001"),
        4,
        4,
        D("1"),
        D("0"),
        D("20000000"),
        D("1000000"),
    )
    assert calls == ["https://api.bitget.com/api/v2/spot/public/symbols?symbol=USDGOUSDT"]
    await a.symbol_rules("USDGO/USDT")
    assert len(calls) == 1
    await a.close()


async def test_ticker_and_orderbook():
    def handler(req):
        if req.url.path.endswith("/tickers"):
            return ok([TICKER_DATA])
        if req.url.path.endswith("/orderbook"):
            return ok(BOOK_DATA)
        raise AssertionError(req.url)

    a = make_classic(handler)
    t = await a.ticker("USDGO/USDT")
    assert t.symbol == "USDGO/USDT"
    assert t.last == D("1.0008") and t.bid == D("1.0008") and t.ask == D("1.0009")
    assert t.high_24h == D("1.0009") and t.low_24h == D("1.0006")
    ob = await a.orderbook("USDGO/USDT", 1)
    assert ob.best_bid == D("1.0008") and ob.best_ask == D("1.0009")
    assert ob.bids[0].quantity == D("3999427.1688")
    await a.close()


async def test_account_snapshot_maps_assets():
    seen = {}

    def handler(req):
        seen.update(path=req.url.path, headers=dict(req.headers))
        return ok(
            [
                {"coin": "USDT", "available": "99.5", "frozen": "0.5"},
                {"coin": "USDGO", "available": "10", "frozen": "2"},
            ]
        )

    a = make_classic(handler)
    snap = await a.account_snapshot()
    assert snap.balance("USDT").total == D("100")
    assert snap.balance("USDGO").total == D("12")
    assert seen["path"] == "/api/v2/spot/account/assets"
    assert seen["headers"]["access-key"] == "AK"
    await a.close()


async def test_fee_rates_uses_signed_account_endpoint():
    seen = {}

    def handler(req):
        seen.update(url=str(req.url), headers=dict(req.headers))
        return ok({"makerFeeRate": "0", "takerFeeRate": "0"})

    a = make_classic(handler)
    fees = await a.fee_rates("USDGO/USDT")
    assert fees.maker == D("0") and fees.taker == D("0") and fees.source == "account"
    assert (
        seen["url"]
        == "https://api.bitget.com/api/v2/common/trade-rate?symbol=USDGOUSDT&businessType=spot"
    )
    assert seen["headers"]["access-key"] == "AK"
    await a.close()


async def test_candles_map_rows():
    def handler(req):
        assert req.url.params["symbol"] == "USDGOUSDT"
        assert req.url.params["granularity"] == "1min"
        assert req.url.params["limit"] == "2"
        return ok(
            [
                ["1798432200000", "1.0007", "1.0009", "1.0006", "1.0008", "100", "100"],
                ["1798432260000", "1.0008", "1.0010", "1.0007", "1.0009", "200", "200"],
            ]
        )

    a = make_classic(handler)
    candles = await a.candles("USDGO/USDT", "1min", 2)
    assert len(candles) == 2
    assert candles[0].symbol == "USDGO/USDT"
    assert candles[0].open == D("1.0007") and candles[0].close == D("1.0008")
    assert candles[0].volume == D("100")
    await a.close()


def test_symbol_conversion_and_registry():
    assert to_exchange_symbol("USDGO/USDT") == "USDGOUSDT"
    assert from_exchange_symbol("USDGOUSDT") == "USDGO/USDT"
    with pytest.raises(ValueError):
        to_exchange_symbol("BTC/USDT")
    with pytest.raises(ValueError):
        from_exchange_symbol("BTCUSDT")


def test_parse_helpers_use_canonical_symbol():
    rules = parse_symbol_rules(SYMBOL_DATA)
    assert rules.symbol == "USDGO/USDT"
    ticker = parse_ticker(TICKER_DATA)
    assert ticker.symbol == "USDGO/USDT"
    book = parse_orderbook(BOOK_DATA, "USDGO/USDT")
    assert book.symbol == "USDGO/USDT"


async def test_account_snapshot_adds_tracked_zero_balance_assets():
    def handler(req):
        return ok([{"coin": "USDT", "available": "100", "frozen": "0"}])

    a = make_classic(handler)
    snap = await a.account_snapshot()
    by_asset = {balance.asset: balance for balance in snap.balances}
    assert by_asset["USDT"].total == D("100")
    assert "USDGO" in by_asset
    assert by_asset["USDGO"].total == D("0")
    await a.close()
