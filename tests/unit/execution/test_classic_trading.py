"""Unit tests for classic Bitget order, plan-order, history and fill mapping."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from decimal import Decimal

import httpx
import pytest

from gridbot.domain.types import (
    CancelOrderRequest,
    ModifyPlanOrderRequest,
    OrderRef,
    OrderStatus,
    OrderType,
    PlaceOrderRequest,
    PlanOrderRequest,
    ReplaceOrderRequest,
    Side,
)
from gridbot.execution.bitget.classic import ClassicSpotAdapter
from gridbot.execution.bitget.transport import BitgetTransport
from gridbot.execution.protocol import ExchangeRejected, ExchangeTransportError

D = Decimal

ORDER_DATA = {
    "orderId": "123",
    "clientOid": "gbotabc",
    "symbol": "USDGOUSDT",
    "side": "buy",
    "orderType": "limit",
    "price": "1.0004",
    "size": "20",
    "baseVolume": "10",
    "priceAvg": "1.0007",
    "fee": "0",
    "feeCurrency": "USDGO",
    "status": "partially_filled",
    "cTime": "1700000000000",
    "uTime": "1700000005000",
}
PLAN_DATA = {
    "orderId": "p123",
    "clientOid": "gbotplan",
    "symbol": "USDGOUSDT",
    "side": "sell",
    "orderType": "limit",
    "price": "1.0007",
    "size": "5",
    "baseVolume": "0",
    "priceAvg": "0",
    "fee": "0",
    "feeCurrency": "USDT",
    "status": "not_triggered",
    "triggerType": "market_price",
    "triggerPrice": "1.0008",
    "cTime": "1700000000000",
    "uTime": "1700000000000",
}
FILL_DATA = {
    "tradeId": "9001",
    "orderId": "123",
    "clientOid": "gbotabc",
    "symbol": "USDGOUSDT",
    "side": "buy",
    "price": "1.0004",
    "size": "10",
    "quoteVolume": "10.004",
    "fee": "0",
    "feeCurrency": "USDGO",
    "cTime": "1700000002000",
}


def ok(data):
    return httpx.Response(200, json={"code": "00000", "msg": "success", "data": data})


def err(code, msg):
    return httpx.Response(200, json={"code": code, "msg": msg, "data": None})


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


async def test_place_limit_order_body_and_ack():
    captured = []

    def handler(request):
        captured.append(request)
        return ok({"orderId": "123", "clientOid": "gbotabc"})

    a = make_classic(handler)
    ack = await a.place_order(
        PlaceOrderRequest(
            order_id="o1",
            client_oid="gbotabc",
            symbol="USDGO/USDT",
            side=Side.BUY,
            order_type=OrderType.LIMIT,
            quantity=D("10"),
            price=D("1.0004"),
        )
    )
    assert ack.accepted
    assert ack.exchange_order_id == "123"
    assert ack.client_oid == "gbotabc"
    assert captured[0].url.path == "/api/v2/spot/trade/place-order"
    body = json.loads(captured[0].content)
    assert body == {
        "symbol": "USDGOUSDT",
        "side": "buy",
        "orderType": "limit",
        "force": "gtc",
        "price": "1.0004",
        "size": "10",
        "clientOid": "gbotabc",
    }
    await a.close()


async def test_place_market_sell_has_no_price():
    captured = []

    def handler(request):
        captured.append(request)
        return ok({"orderId": "124", "clientOid": "gbotabc"})

    a = make_classic(handler)
    await a.place_order(
        PlaceOrderRequest(
            order_id="o2",
            client_oid="gbotabc",
            symbol="USDGO/USDT",
            side=Side.SELL,
            order_type=OrderType.MARKET,
            quantity=D("10"),
        )
    )
    body = json.loads(captured[0].content)
    assert body == {
        "symbol": "USDGOUSDT",
        "side": "sell",
        "orderType": "market",
        "size": "10",
        "clientOid": "gbotabc",
    }
    await a.close()


async def test_cancel_order_prefers_client_oid():
    captured = []

    def handler(request):
        captured.append(request)
        return ok({"orderId": "123", "clientOid": "gbotabc"})

    a = make_classic(handler)
    ack = await a.cancel_order(CancelOrderRequest("USDGO/USDT", OrderRef("o1", "gbotabc", "123")))
    assert ack.accepted
    assert ack.exchange_order_id == "123"
    body = json.loads(captured[0].content)
    assert body == {"symbol": "USDGOUSDT", "clientOid": "gbotabc"}
    await a.close()


async def test_replace_order_body_and_ack():
    captured = []

    def handler(request):
        captured.append(request)
        return ok({"orderId": "456", "clientOid": "gbotnew"})

    a = make_classic(handler)
    ack = await a.replace_order(
        ReplaceOrderRequest(
            "USDGO/USDT",
            OrderRef("o1", "gbotabc", "123"),
            new_client_oid="gbotnew",
            new_price=D("1.0005"),
            new_quantity=D("12"),
        )
    )
    assert ack.accepted and ack.exchange_order_id == "456"
    assert ack.client_oid == "gbotnew"
    body = json.loads(captured[0].content)
    assert body == {
        "symbol": "USDGOUSDT",
        "orderId": "123",
        "newClientOid": "gbotnew",
        "newSize": "12",
        "newPrice": "1.0005",
    }
    await a.close()


async def test_order_info_maps_status_and_fill():
    def handler(request):
        assert request.url.path == "/api/v2/spot/trade/orderInfo"
        assert request.url.params["symbol"] == "USDGOUSDT"
        assert request.url.params["clientOid"] == "gbotabc"
        return ok(ORDER_DATA)

    a = make_classic(handler)
    state = await a.order_info(OrderRef("o1", "gbotabc", "123"))
    assert state.exchange_order_id == "123"
    assert state.client_oid == "gbotabc"
    assert state.symbol == "USDGO/USDT"
    assert state.side is Side.BUY
    assert state.order_type is OrderType.LIMIT
    assert state.price == D("1.0004")
    assert state.quantity == D("20")
    assert state.filled_qty == D("10")
    assert state.avg_fill_price == D("1.0007")
    assert state.status is OrderStatus.PARTIALLY_FILLED
    assert state.exchange_status == "partially_filled"
    assert state.created_at == datetime(2023, 11, 14, 22, 13, 20, tzinfo=UTC)
    assert state.updated_at == datetime(2023, 11, 14, 22, 13, 25, tzinfo=UTC)
    assert state.is_plan is False
    await a.close()


async def test_order_info_not_found_maps_code():
    def handler(request):
        return err("43001", "order not found")

    a = make_classic(handler)
    with pytest.raises(ExchangeRejected) as exc:
        await a.order_info(OrderRef("o1", "gbotabc", "123"))
    assert exc.value.code == "order_not_found"
    await a.close()


async def test_unknown_status_raises():
    def handler(request):
        return ok({**ORDER_DATA, "status": "weird"})

    a = make_classic(handler)
    with pytest.raises(ExchangeRejected) as exc:
        await a.order_info(OrderRef("o1", "gbotabc", "123"))
    assert exc.value.code == "unknown_status"
    await a.close()


async def test_plan_order_place_modify_cancel_bodies():
    captured = []

    def handler(request):
        captured.append(request)
        path = request.url.path
        if path == "/api/v2/spot/trade/place-plan-order":
            return ok({"orderId": "p123", "clientOid": "gbotabc"})
        if path in (
            "/api/v2/spot/trade/modify-plan-order",
            "/api/v2/spot/trade/cancel-plan-order",
        ):
            return ok({"orderId": "p123"})
        raise AssertionError(path)

    a = make_classic(handler)
    ref = OrderRef("p1", "gbotabc", "p123")
    ack = await a.place_plan_order(
        PlanOrderRequest(
            order_id="p1",
            client_oid="gbotabc",
            symbol="USDGO/USDT",
            side=Side.BUY,
            order_type=OrderType.LIMIT,
            price=D("1.0004"),
            quantity=D("10"),
            trigger_type="market_price",
            trigger_price=D("1.0003"),
        )
    )
    assert ack.accepted and ack.exchange_order_id == "p123"
    assert json.loads(captured[0].content) == {
        "symbol": "USDGOUSDT",
        "side": "buy",
        "orderType": "limit",
        "force": "gtc",
        "price": "1.0004",
        "size": "10",
        "triggerType": "market_price",
        "triggerPrice": "1.0003",
        "clientOid": "gbotabc",
        "planType": "normal",
    }

    m = await a.modify_plan_order(
        ModifyPlanOrderRequest(
            "USDGO/USDT",
            ref,
            new_price=D("1.0003"),
            new_quantity=D("10"),
            new_trigger_price=D("1.0002"),
        )
    )
    assert m.accepted
    assert json.loads(captured[1].content) == {
        "orderId": "p123",
        "newPrice": "1.0003",
        "newSize": "10",
        "newTriggerPrice": "1.0002",
    }

    c = await a.cancel_plan_order(CancelOrderRequest("USDGO/USDT", ref))
    assert c.accepted
    assert json.loads(captured[2].content) == {"orderId": "p123"}
    await a.close()


async def test_plan_order_info_matches_client_oid():
    captured = []

    def handler(request):
        captured.append(request)
        assert request.url.path == "/api/v2/spot/trade/current-plan-order"
        return ok([{**PLAN_DATA, "clientOid": "other"}, PLAN_DATA])

    a = make_classic(handler)
    state = await a.order_info(OrderRef("p1", "gbotplan", None), is_plan=True)
    assert state.is_plan is True
    assert state.exchange_order_id == "p123"
    assert state.client_oid == "gbotplan"
    assert state.symbol == "USDGO/USDT"
    assert state.side is Side.SELL
    assert state.status is OrderStatus.OPEN
    assert state.exchange_status == "not_triggered"
    assert state.trigger_type == "market_price"
    assert state.trigger_price == D("1.0008")
    assert captured[0].url.params["clientOid"] == "gbotplan"
    await a.close()


async def test_plan_order_info_not_found():
    def handler(request):
        return ok([])

    a = make_classic(handler)
    with pytest.raises(ExchangeRejected) as exc:
        await a.order_info(OrderRef("p1", "nope", "px"), is_plan=True)
    assert exc.value.code == "order_not_found"
    await a.close()


async def test_open_orders_includes_plan_orders_and_recent_fills_maps():
    def handler(request):
        path = request.url.path
        if path == "/api/v2/spot/trade/unfilled-orders":
            return ok([{**ORDER_DATA, "status": "live"}])
        if path == "/api/v2/spot/trade/current-plan-order":
            return ok([PLAN_DATA])
        if path == "/api/v2/spot/trade/fills":
            return ok([FILL_DATA])
        raise AssertionError(path)

    a = make_classic(handler)
    orders = await a.open_orders("USDGO/USDT")
    assert [(o.exchange_order_id, o.is_plan) for o in orders] == [
        ("123", False),
        ("p123", True),
    ]
    assert orders[1].symbol == "USDGO/USDT"

    fills = await a.recent_fills("USDGO/USDT", start_time=datetime(2023, 11, 14, tzinfo=UTC))
    assert len(fills) == 1
    fill = fills[0]
    assert fill.exchange_trade_id == "9001"
    assert fill.exchange_order_id == "123"
    assert fill.client_oid == "gbotabc"
    assert fill.symbol == "USDGO/USDT"
    assert fill.side is Side.BUY
    assert fill.price == D("1.0004")
    assert fill.quantity == D("10")
    assert fill.quote_amount == D("10.004")
    assert fill.fee == D("0")
    assert fill.fee_currency == "USDGO"
    assert fill.filled_at == datetime(2023, 11, 14, 22, 13, 22, tzinfo=UTC)
    await a.close()


async def test_recent_orders_uses_history_endpoint_and_params():
    captured = []

    def handler(request):
        captured.append(request)
        return ok([ORDER_DATA])

    a = make_classic(handler)
    start = datetime(2023, 11, 14, 22, 13, 20, tzinfo=UTC)
    orders = await a.recent_orders("USDGO/USDT", start_time=start)
    assert [o.exchange_order_id for o in orders] == ["123"]
    params = captured[0].url.params
    assert captured[0].url.path == "/api/v2/spot/trade/history-orders"
    assert params["symbol"] == "USDGOUSDT"
    assert params["startTime"] == "1700000000000"
    assert params["limit"] == "100"
    await a.close()


async def test_plan_sub_orders_maps_parent():
    def handler(request):
        assert request.url.path == "/api/v2/spot/trade/plan-sub-order"
        assert request.url.params["planOrderId"] == "p123"
        return ok(
            [
                {
                    **ORDER_DATA,
                    "orderId": "456",
                    "clientOid": "gbotchild",
                    "status": "filled",
                    "planOrderId": "p123",
                }
            ]
        )

    a = make_classic(handler)
    children = await a.plan_sub_orders(OrderRef("p1", "gbotplan", "p123"))
    assert len(children) == 1
    assert children[0].exchange_order_id == "456"
    assert children[0].parent_exchange_order_id == "p123"
    await a.close()


async def test_network_failure_raises_transport_error():
    def handler(request):
        raise httpx.ConnectError("boom", request=request)

    a = make_classic(handler)
    with pytest.raises(ExchangeTransportError):
        await a.place_order(
            PlaceOrderRequest(
                order_id="o1",
                client_oid="gbotabc",
                symbol="USDGO/USDT",
                side=Side.BUY,
                order_type=OrderType.LIMIT,
                quantity=D("10"),
                price=D("1.0004"),
            )
        )
    await a.close()
