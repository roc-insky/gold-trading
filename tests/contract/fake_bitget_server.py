"""In-memory Bitget classic REST server for contract tests (httpx.MockTransport)."""

from __future__ import annotations

import json
from typing import Any

import httpx

SYMBOL_DATA: dict[str, Any] = {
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
TICKER_DATA: dict[str, Any] = {
    "symbol": "USDGOUSDT",
    "lastPr": "1.0009",
    "bidPr": "1.0008",
    "askPr": "1.0009",
    "high24h": "1.0010",
    "low24h": "1.0005",
    "ts": "1700000000000",
}
BOOK_DATA: dict[str, Any] = {
    "bids": [["1.0008", "100"]],
    "asks": [["1.0009", "100"]],
    "ts": "1700000000000",
}


def ok(data: Any) -> httpx.Response:
    return httpx.Response(200, json={"code": "00000", "msg": "success", "data": data})


def err(code: str, msg: str) -> httpx.Response:
    return httpx.Response(200, json={"code": code, "msg": msg, "data": None})


class FakeBitgetServer:
    """Minimal stateful Bitget classic spot API: orders, plan orders, fills."""

    def __init__(self) -> None:
        self.orders: dict[str, dict[str, Any]] = {}
        self.plans: dict[str, dict[str, Any]] = {}
        self.fills: list[dict[str, Any]] = []
        self._counter = 0
        self._clock_ms = 1700000000000

    def _tick(self) -> int:
        self._clock_ms += 1000
        return self._clock_ms

    def _next_id(self) -> tuple[str, int]:
        self._counter += 1
        return str(self._counter), self._tick()

    @staticmethod
    def _find(store: dict[str, dict[str, Any]], params: dict[str, str]) -> dict[str, Any] | None:
        order_id = params.get("orderId")
        if order_id:
            return store.get(order_id)
        client_oid = params.get("clientOid")
        if client_oid:
            for row in store.values():
                if row.get("clientOid") == client_oid:
                    return row
        return None

    def _new_order_row(self, body: dict[str, Any], *, plan: bool) -> dict[str, Any]:
        order_id, ts = self._next_id()
        row: dict[str, Any] = {
            "orderId": order_id,
            "clientOid": body.get("clientOid", ""),
            "symbol": body["symbol"],
            "side": body["side"],
            "orderType": body["orderType"],
            "price": body.get("price", ""),
            "size": body["size"],
            "baseVolume": "0",
            "priceAvg": "0",
            "fee": "0",
            "feeCurrency": "USDT",
            "status": "not_triggered" if plan else "live",
            "cTime": str(ts),
            "uTime": str(ts),
        }
        if plan:
            row["triggerType"] = body.get("triggerType", "")
            row["triggerPrice"] = body.get("triggerPrice", "")
            self.plans[order_id] = row
        else:
            self.orders[order_id] = row
        return row

    def handle(self, request: httpx.Request) -> httpx.Response:
        path = request.url.path
        method = request.method
        params = dict(request.url.params)
        body: dict[str, Any] = {}
        if request.content:
            body = json.loads(request.content)

        if path == "/api/v2/spot/public/symbols":
            return ok([SYMBOL_DATA])
        if path == "/api/v2/spot/market/tickers":
            return ok([TICKER_DATA])
        if path == "/api/v2/spot/market/orderbook":
            return ok(BOOK_DATA)
        if path == "/api/v2/spot/account/assets":
            return ok(
                [
                    {"coin": "USDT", "available": "100", "frozen": "0"},
                    {"coin": "USDGO", "available": "0", "frozen": "0"},
                ]
            )
        if path == "/api/v2/common/trade-rate":
            return ok([{"makerFeeRate": "0", "takerFeeRate": "0"}])

        if path == "/api/v2/spot/trade/place-order":
            row = self._new_order_row(body, plan=False)
            return ok({"orderId": row["orderId"], "clientOid": row["clientOid"]})
        if path == "/api/v2/spot/trade/cancel-order":
            row = self._find(self.orders, body)
            if row is None:
                return err("43001", "order not found")
            row["status"] = "canceled"
            row["uTime"] = str(self._tick())
            return ok({"orderId": row["orderId"], "clientOid": row["clientOid"]})
        if path == "/api/v2/spot/trade/cancel-replace-order":
            old = self._find(self.orders, body)
            if old is None:
                return err("43001", "order not found")
            old["status"] = "canceled"
            old["uTime"] = str(self._tick())
            new_body = {
                "symbol": body["symbol"],
                "clientOid": body.get("newClientOid", ""),
                "side": old["side"],
                "orderType": old["orderType"],
                "price": body.get("newPrice", old["price"]),
                "size": body.get("newSize", old["size"]),
            }
            row = self._new_order_row(new_body, plan=False)
            return ok({"orderId": row["orderId"], "clientOid": row["clientOid"]})
        if path == "/api/v2/spot/trade/orderInfo":
            row = self._find(self.orders, params)
            if row is None:
                return err("43001", "order not found")
            return ok(row)

        if path == "/api/v2/spot/trade/place-plan-order":
            row = self._new_order_row(body, plan=True)
            return ok({"orderId": row["orderId"], "clientOid": row["clientOid"]})
        if path == "/api/v2/spot/trade/current-plan-order":
            rows = list(self.plans.values())
            if params.get("orderId"):
                rows = [r for r in rows if r["orderId"] == params["orderId"]]
            if params.get("clientOid"):
                rows = [r for r in rows if r["clientOid"] == params["clientOid"]]
            if params.get("symbol"):
                rows = [r for r in rows if r["symbol"] == params["symbol"]]
            return ok(rows)
        if path == "/api/v2/spot/trade/modify-plan-order":
            row = self.plans.get(body.get("orderId", ""))
            if row is None:
                return err("43001", "order not found")
            if "newPrice" in body:
                row["price"] = body["newPrice"]
            if "newSize" in body:
                row["size"] = body["newSize"]
            if "newTriggerPrice" in body:
                row["triggerPrice"] = body["newTriggerPrice"]
            row["uTime"] = str(self._tick())
            return ok({"orderId": row["orderId"]})
        if path == "/api/v2/spot/trade/cancel-plan-order":
            row = self.plans.get(body.get("orderId", ""))
            if row is None:
                return err("43001", "order not found")
            row["status"] = "canceled"
            row["uTime"] = str(self._tick())
            return ok({"orderId": row["orderId"]})

        if path == "/api/v2/spot/trade/unfilled-orders":
            rows = [
                r
                for r in self.orders.values()
                if r["status"] in ("live", "init", "partially_filled")
            ]
            if params.get("symbol"):
                rows = [r for r in rows if r["symbol"] == params["symbol"]]
            return ok(rows)
        if path == "/api/v2/spot/trade/history-orders":
            rows = list(self.orders.values())
            if params.get("symbol"):
                rows = [r for r in rows if r["symbol"] == params["symbol"]]
            return ok(rows)
        if path == "/api/v2/spot/trade/fills":
            rows = list(self.fills)
            if params.get("symbol"):
                rows = [r for r in rows if r.get("symbol") == params["symbol"]]
            return ok(rows)
        if path == "/api/v2/spot/trade/plan-sub-order":
            plan = self.plans.get(params.get("planOrderId", ""))
            rows = [
                r
                for r in self.orders.values()
                if plan is not None and r.get("planOrderId") == plan["orderId"]
            ]
            return ok(rows)

        return err("404", f"unhandled {method} {path}")
