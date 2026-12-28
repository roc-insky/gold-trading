"""In-memory Bitget classic REST server for contract tests (httpx.MockTransport).

Response shapes follow the official classic spot API docs:
- ``orderInfo`` returns a JSON array; ``feeDetail`` is a JSON string keyed by fee coin.
- ``current-plan-order`` / ``history-plan-order`` return ``{nextFlag, idLessThan, orderList}``.
- ``fills`` rows use ``priceAvg``/``amount`` and an object ``feeDetail``.
- ``plan-sub-order`` rows only carry ``orderId``/``price``/``type``/``status``.
"""

from __future__ import annotations

import json
from decimal import Decimal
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

CURRENT_PLAN_STATUSES = {"live", "executing", "not_trigger"}
HISTORY_PLAN_STATUSES = {"executed", "fail_execute", "cancelled"}
OPEN_ORDER_STATUSES = {"live", "partially_filled", "init", "new"}


def ok(data: Any) -> httpx.Response:
    return httpx.Response(200, json={"code": "00000", "msg": "success", "data": data})


def err(code: str, msg: str) -> httpx.Response:
    return httpx.Response(200, json={"code": code, "msg": msg, "data": None})


def _fee_detail(total: str = "0", coin: str = "USDT") -> str:
    return json.dumps(
        {coin: {"deduction": "0", "feeCoin": coin, "totalDeductionFee": "0", "totalFee": total}}
    )


class FakeBitgetServer:
    """Minimal stateful Bitget classic spot API: orders, plan orders, fills."""

    def __init__(self) -> None:
        self.orders: dict[str, dict[str, Any]] = {}
        self.plans: dict[str, dict[str, Any]] = {}
        self.plan_children: dict[str, list[str]] = {}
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
        if order_id and order_id in store:
            return store[order_id]
        client_oid = params.get("clientOid")
        if client_oid:
            for row in store.values():
                if row.get("clientOid") == client_oid:
                    return row
        return None

    def _new_order_row(self, body: dict[str, Any], *, plan: bool) -> dict[str, Any]:
        order_id, ts = self._next_id()
        if plan:
            row: dict[str, Any] = {
                "orderId": order_id,
                "clientOid": body.get("clientOid", ""),
                "symbol": body["symbol"],
                "side": body["side"],
                "orderType": body["orderType"],
                "size": body["size"],
                "executePrice": body.get("executePrice", "0"),
                "triggerPrice": body["triggerPrice"],
                "planType": body.get("planType", "amount"),
                "triggerType": body["triggerType"],
                "status": "live",
                "cTime": str(ts),
                "uTime": str(ts),
            }
            self.plans[order_id] = row
            return row
        row = {
            "orderId": order_id,
            "clientOid": body.get("clientOid", ""),
            "symbol": body["symbol"],
            "side": body["side"],
            "orderType": body["orderType"],
            "price": body.get("price", "0") if body["orderType"] == "limit" else "0",
            "size": body["size"],
            "baseVolume": "0",
            "priceAvg": "0",
            "feeDetail": _fee_detail("0", "USDT"),
            "status": "live",
            "cTime": str(ts),
            "uTime": str(ts),
        }
        if body.get("planOrderId"):
            row["planOrderId"] = body["planOrderId"]
        self.orders[order_id] = row
        return row

    def trigger_plan(self, plan_id: str, *, status: str = "success") -> dict[str, Any]:
        """Simulate a triggered plan order: create the child order and link it."""
        plan = self.plans[plan_id]
        plan["status"] = "executed"
        plan["uTime"] = str(self._tick())
        child = self._new_order_row(
            {
                "symbol": plan["symbol"],
                "clientOid": "",
                "side": plan["side"],
                "orderType": plan["orderType"],
                "price": plan["executePrice"],
                "size": plan["size"],
                "planOrderId": plan_id,
            },
            plan=False,
        )
        self.plan_children.setdefault(plan_id, []).append(child["orderId"])
        self.plan_sub_status: dict[str, str] = getattr(self, "plan_sub_status", {})
        self.plan_sub_status[child["orderId"]] = status
        return child

    def add_fill(
        self,
        order_id: str,
        price: str,
        size: str,
        *,
        fee: str = "0",
        fee_coin: str = "USDT",
        status: str | None = None,
    ) -> dict[str, Any]:
        order = self.orders[order_id]
        trade_id, ts = self._next_id()
        amount = format(Decimal(price) * Decimal(size), "f")
        fill = {
            "tradeId": trade_id,
            "orderId": order_id,
            "symbol": order["symbol"],
            "orderType": order["orderType"],
            "side": order["side"],
            "priceAvg": price,
            "size": size,
            "amount": amount,
            "feeDetail": {"deduction": "0", "feeCoin": fee_coin, "totalFee": fee},
            "tradeScope": "taker",
            "cTime": str(ts),
            "uTime": str(ts),
        }
        self.fills.append(fill)
        order["baseVolume"] = format(Decimal(order["baseVolume"]) + Decimal(size), "f")
        order["priceAvg"] = price
        order["status"] = status or (
            "filled"
            if Decimal(order["baseVolume"]) >= Decimal(order["size"])
            else "partially_filled"
        )
        order["uTime"] = str(ts)
        order["feeDetail"] = _fee_detail(fee, fee_coin)
        return fill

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
            row["status"] = "cancelled"
            row["uTime"] = str(self._tick())
            return ok({"orderId": row["orderId"], "clientOid": row["clientOid"]})
        if path == "/api/v2/spot/trade/cancel-replace-order":
            old = self._find(self.orders, body)
            if old is None:
                return err("43001", "order not found")
            old["status"] = "cancelled"
            old["uTime"] = str(self._tick())
            new_body = {
                "symbol": body["symbol"],
                "clientOid": body.get("newClientOid", ""),
                "side": old["side"],
                "orderType": old["orderType"],
                "price": body.get("price", old["price"]),
                "size": body.get("size", old["size"]),
            }
            row = self._new_order_row(new_body, plan=False)
            return ok(
                {
                    "orderId": row["orderId"],
                    "clientOid": row["clientOid"],
                    "success": "success",
                    "msg": "",
                }
            )
        if path == "/api/v2/spot/trade/orderInfo":
            row = self._find(self.orders, params)
            if row is None:
                return err("43001", "order not found")
            return ok([row])

        if path == "/api/v2/spot/trade/place-plan-order":
            row = self._new_order_row(body, plan=True)
            return ok({"orderId": row["orderId"], "clientOid": row["clientOid"]})
        if path == "/api/v2/spot/trade/modify-plan-order":
            row = self._find(self.plans, body)
            if row is None:
                return err("43001", "order not found")
            if "triggerPrice" in body:
                row["triggerPrice"] = body["triggerPrice"]
            if "executePrice" in body:
                row["executePrice"] = body["executePrice"]
            if "size" in body:
                row["size"] = body["size"]
            if "orderType" in body:
                row["orderType"] = body["orderType"]
            row["uTime"] = str(self._tick())
            return ok({"orderId": row["orderId"], "clientOid": row["clientOid"]})
        if path == "/api/v2/spot/trade/cancel-plan-order":
            row = self._find(self.plans, body)
            if row is None:
                return err("43025", "plan order not found")
            if getattr(self, "plan_cancel_result", "success") == "failure":
                return ok({"result": "failure", "msg": "plan cancel failed"})
            row["status"] = "cancelled"
            row["uTime"] = str(self._tick())
            return ok({"result": "success"})

        if path in (
            "/api/v2/spot/trade/current-plan-order",
            "/api/v2/spot/trade/history-plan-order",
        ):
            if not params.get("symbol"):
                return err("40034", "symbol is required")
            statuses = (
                CURRENT_PLAN_STATUSES
                if path.endswith("current-plan-order")
                else HISTORY_PLAN_STATUSES
            )
            rows = [
                r
                for r in self.plans.values()
                if r.get("symbol") == params["symbol"] and r.get("status") in statuses
            ]
            return ok({"nextFlag": False, "idLessThan": "", "orderList": rows})

        if path == "/api/v2/spot/trade/unfilled-orders":
            if not params.get("symbol"):
                return err("40034", "symbol is required")
            rows = [
                r
                for r in self.orders.values()
                if r["symbol"] == params["symbol"] and r["status"] in OPEN_ORDER_STATUSES
            ]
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
            plan_id = params.get("planOrderId", "")
            sub_status = getattr(self, "plan_sub_status", {})
            rows = [
                {
                    "orderId": child_id,
                    "price": self.orders[child_id]["price"],
                    "type": self.orders[child_id]["orderType"],
                    "status": sub_status.get(child_id, "in_progress"),
                }
                for child_id in self.plan_children.get(plan_id, [])
            ]
            return ok(rows)

        return err("404", f"unhandled {method} {path}")
