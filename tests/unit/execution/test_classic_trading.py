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


def _fee_detail(total: str = "0", coin: str = "USDT") -> str:
    return json.dumps(
        {coin: {"deduction": "0", "feeCoin": coin, "totalDeductionFee": "0", "totalFee": total}}
    )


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
    "feeDetail": _fee_detail("0", "USDGO"),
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
    "executePrice": "1.0007",
    "size": "5",
    "status": "live",
    "triggerType": "mark_price",
    "triggerPrice": "1.0008",
    "planType": "amount",
    "cTime": "1700000000000",
    "uTime": "1700000000000",
}
FILL_DATA = {
    "tradeId": "9001",
    "orderId": "123",
    "orderType": "limit",
    "symbol": "USDGOUSDT",
    "side": "buy",
    "priceAvg": "1.0004",
    "size": "10",
    "amount": "10.004",
    "feeDetail": {"deduction": "0", "feeCoin": "USDGO", "totalFee": "0"},
    "cTime": "1700000002000",
    "uTime": "1700000002000",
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
    assert ack.status is OrderStatus.OPEN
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
    assert ack.status is OrderStatus.CANCELED
    assert ack.exchange_order_id == "123"
    body = json.loads(captured[0].content)
    assert body == {"symbol": "USDGOUSDT", "clientOid": "gbotabc"}
    await a.close()


async def test_replace_order_body_and_ack():
    captured = []

    def handler(request):
        captured.append(request)
        return ok({"orderId": "456", "clientOid": "gbotnew", "success": "success", "msg": ""})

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
    assert ack.accepted and ack.status is OrderStatus.OPEN
    assert ack.exchange_order_id == "456"
    assert ack.client_oid == "gbotnew"
    body = json.loads(captured[0].content)
    assert body == {
        "symbol": "USDGOUSDT",
        "orderId": "123",
        "newClientOid": "gbotnew",
        "price": "1.0005",
        "size": "12",
    }
    await a.close()


async def test_replace_order_failure_raises():
    def handler(request):
        return ok({"orderId": "", "clientOid": "", "success": "failure", "msg": "rejected"})

    a = make_classic(handler)
    with pytest.raises(ExchangeRejected) as exc:
        await a.replace_order(
            ReplaceOrderRequest(
                "USDGO/USDT",
                OrderRef("o1", "gbotabc", "123"),
                new_client_oid="gbotnew",
                new_price=D("1.0005"),
                new_quantity=D("12"),
            )
        )
    assert exc.value.code == "replace_failed"
    await a.close()


async def test_order_info_unwraps_array_and_maps_status_and_fill():
    def handler(request):
        assert request.url.path == "/api/v2/spot/trade/orderInfo"
        assert "symbol" not in request.url.params
        assert request.url.params["orderId"] == "123"
        return ok([ORDER_DATA])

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


async def test_order_info_generic_40034_is_not_remapped():
    def handler(request):
        return err("40034", "Parameter orderId does not exist")

    a = make_classic(handler)
    with pytest.raises(ExchangeRejected) as exc:
        await a.order_info(OrderRef("o1", "gbotabc", "123"))
    assert exc.value.code == "40034"
    await a.close()


async def test_cancelled_spelling_and_plan_statuses_map():
    from gridbot.execution.bitget.mappings import map_order_status

    assert map_order_status("cancelled") is OrderStatus.CANCELED
    assert map_order_status("canceled") is OrderStatus.CANCELED
    assert map_order_status("new") is OrderStatus.OPEN
    assert map_order_status("executing") is OrderStatus.OPEN
    assert map_order_status("executed") is OrderStatus.FILLED
    assert map_order_status("fail_execute") is OrderStatus.REJECTED
    assert map_order_status("not_trigger") is OrderStatus.OPEN


async def test_unknown_status_raises():
    def handler(request):
        return ok([{**ORDER_DATA, "status": "weird"}])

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
        if path == "/api/v2/spot/trade/current-plan-order":
            return ok({"nextFlag": False, "idLessThan": "", "orderList": [PLAN_DATA]})
        if path in ("/api/v2/spot/trade/modify-plan-order",):
            return ok({"orderId": "p123", "clientOid": "gbotplan"})
        if path == "/api/v2/spot/trade/cancel-plan-order":
            return ok({"result": "success"})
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
    assert ack.accepted and ack.status is OrderStatus.OPEN
    assert ack.exchange_order_id == "p123"
    assert json.loads(captured[0].content) == {
        "symbol": "USDGOUSDT",
        "side": "buy",
        "orderType": "limit",
        "executePrice": "1.0004",
        "size": "10",
        "triggerType": "mark_price",
        "triggerPrice": "1.0003",
        "clientOid": "gbotabc",
        "planType": "amount",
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
    assert m.accepted and m.status is OrderStatus.OPEN
    assert json.loads(captured[2].content) == {
        "orderId": "p123",
        "triggerPrice": "1.0002",
        "orderType": "limit",
        "size": "10",
        "executePrice": "1.0003",
    }

    c = await a.cancel_plan_order(CancelOrderRequest("USDGO/USDT", ref))
    assert c.accepted and c.status is OrderStatus.CANCELED
    assert json.loads(captured[3].content) == {"orderId": "p123"}
    await a.close()


async def test_cancel_plan_order_result_failure_raises():
    def handler(request):
        assert request.url.path == "/api/v2/spot/trade/cancel-plan-order"
        return ok({"result": "failure", "msg": "cannot cancel"})

    a = make_classic(handler)
    with pytest.raises(ExchangeRejected) as exc:
        await a.cancel_plan_order(
            CancelOrderRequest("USDGO/USDT", OrderRef("p1", "gbotplan", "p123"))
        )
    assert exc.value.code == "cancel_failed"
    assert "cannot cancel" in str(exc.value)
    await a.close()


async def test_plan_order_info_matches_envelope_and_uses_execute_price():
    captured = []

    def handler(request):
        captured.append(request)
        assert request.url.path == "/api/v2/spot/trade/current-plan-order"
        assert request.url.params["symbol"] == "USDGOUSDT"
        return ok(
            {
                "nextFlag": False,
                "idLessThan": "",
                "orderList": [{**PLAN_DATA, "clientOid": "other"}, PLAN_DATA],
            }
        )

    a = make_classic(handler)
    state = await a.order_info(OrderRef("p1", "gbotplan", None), is_plan=True)
    assert state.is_plan is True
    assert state.exchange_order_id == "p123"
    assert state.client_oid == "gbotplan"
    assert state.symbol == "USDGO/USDT"
    assert state.side is Side.SELL
    assert state.price == D("1.0007")
    assert state.status is OrderStatus.OPEN
    assert state.exchange_status == "live"
    assert state.trigger_type == "mark_price"
    assert state.trigger_price == D("1.0008")
    assert "clientOid" not in captured[0].url.params
    await a.close()


async def test_plan_order_info_falls_back_to_history():
    def handler(request):
        path = request.url.path
        if path == "/api/v2/spot/trade/current-plan-order":
            return ok({"nextFlag": False, "idLessThan": "", "orderList": []})
        if path == "/api/v2/spot/trade/history-plan-order":
            return ok(
                {
                    "nextFlag": False,
                    "idLessThan": "",
                    "orderList": [{**PLAN_DATA, "status": "cancelled"}],
                }
            )
        raise AssertionError(path)

    a = make_classic(handler)
    state = await a.order_info(OrderRef("p1", "gbotplan", "p123"), is_plan=True)
    assert state.status is OrderStatus.CANCELED
    assert state.exchange_status == "cancelled"
    await a.close()


async def test_plan_order_info_not_found():
    def handler(request):
        return ok({"nextFlag": False, "idLessThan": "", "orderList": []})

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
            return ok({"nextFlag": False, "idLessThan": "", "orderList": [PLAN_DATA]})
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
    assert fill.client_oid == ""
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


async def test_plan_sub_orders_resolves_children_via_order_info():
    child_data = {
        **ORDER_DATA,
        "orderId": "456",
        "clientOid": "",
        "status": "filled",
        "planOrderId": "p123",
    }

    def handler(request):
        path = request.url.path
        if path == "/api/v2/spot/trade/plan-sub-order":
            assert request.url.params["planOrderId"] == "p123"
            return ok([{"orderId": "456", "price": "1.0007", "type": "limit", "status": "success"}])
        if path == "/api/v2/spot/trade/orderInfo":
            return ok([child_data])
        if path == "/api/v2/spot/trade/current-plan-order":
            return ok({"nextFlag": False, "idLessThan": "", "orderList": [PLAN_DATA]})
        raise AssertionError(path)

    a = make_classic(handler)
    children = await a.plan_sub_orders(OrderRef("p1", "gbotplan", "p123"))
    assert len(children) == 1
    assert children[0].exchange_order_id == "456"
    assert children[0].parent_exchange_order_id == "p123"
    assert children[0].is_plan is False
    await a.close()


@pytest.mark.parametrize(
    ("trigger_status", "expected"),
    [
        ("in_progress", OrderStatus.OPEN),
        ("in_progress_tracking", OrderStatus.OPEN),
        ("success", OrderStatus.OPEN),
        ("fail", OrderStatus.REJECTED),
        ("cancelled", OrderStatus.CANCELED),
    ],
)
async def test_plan_sub_orders_trigger_status_fallback_does_not_fabricate_fills(
    trigger_status, expected
):
    def handler(request):
        path = request.url.path
        if path == "/api/v2/spot/trade/plan-sub-order":
            return ok(
                [{"orderId": "456", "price": "1.0007", "type": "limit", "status": trigger_status}]
            )
        if path == "/api/v2/spot/trade/orderInfo":
            return ok([])
        if path == "/api/v2/spot/trade/current-plan-order":
            return ok({"nextFlag": False, "idLessThan": "", "orderList": [PLAN_DATA]})
        raise AssertionError(path)

    a = make_classic(handler)
    children = await a.plan_sub_orders(OrderRef("p1", "gbotplan", "p123"))
    assert len(children) == 1
    child = children[0]
    assert child.status is expected
    assert child.filled_qty == D("0")
    assert child.avg_fill_price == D("0")
    assert child.exchange_order_id == "456"
    assert child.parent_exchange_order_id == "p123"
    await a.close()


async def test_plan_order_info_maps_plan_specific_not_found_and_unknown_status():
    def not_found(request):
        return ok({"nextFlag": False, "idLessThan": "", "orderList": []})

    a = make_classic(not_found)
    with pytest.raises(ExchangeRejected) as exc:
        await a.order_info(OrderRef("p1", "gbotplan", "p123"), is_plan=True)
    assert exc.value.code == "order_not_found"
    await a.close()

    def weird(request):
        return ok(
            {"nextFlag": False, "idLessThan": "", "orderList": [{**PLAN_DATA, "status": "weird"}]}
        )

    b = make_classic(weird)
    with pytest.raises(ExchangeRejected) as exc2:
        await b.order_info(OrderRef("p1", "gbotplan", "p123"), is_plan=True)
    assert exc2.value.code == "unknown_status"
    await b.close()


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
