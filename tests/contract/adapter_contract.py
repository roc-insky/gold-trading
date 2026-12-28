"""Reusable contract every ExchangeAdapter implementation must satisfy."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

from gridbot.domain.types import (
    CancelOrderRequest,
    ModifyPlanOrderRequest,
    OrderRef,
    OrderStatus,
    OrderType,
    PlaceOrderRequest,
    PlanOrderRequest,
    Side,
)
from gridbot.execution.protocol import make_client_oid


class AdapterContract:
    @pytest.fixture
    def adapter(self):
        raise NotImplementedError

    async def test_rules_and_market(self, adapter):
        rules = await adapter.symbol_rules("USDGO/USDT")
        assert rules.symbol == "USDGO/USDT" and rules.price_tick == Decimal("0.0001")
        t = await adapter.ticker("USDGO/USDT")
        assert t.symbol == "USDGO/USDT" and t.last > 0
        ob = await adapter.orderbook("USDGO/USDT", 5)
        assert ob.best_bid and ob.best_ask and ob.best_bid < ob.best_ask

    async def test_place_limit_open_cancel(self, adapter):
        req = PlaceOrderRequest(
            order_id="o1",
            client_oid=make_client_oid(),
            symbol="USDGO/USDT",
            side=Side.BUY,
            order_type=OrderType.LIMIT,
            quantity=Decimal("10"),
            price=Decimal("1.0005"),
        )
        ack = await adapter.place_order(req)
        assert ack.accepted and ack.exchange_order_id and ack.client_oid == req.client_oid
        assert any(o.client_oid == req.client_oid for o in await adapter.open_orders("USDGO/USDT"))
        cack = await adapter.cancel_order(
            CancelOrderRequest(
                "USDGO/USDT",
                OrderRef("o1", req.client_oid, ack.exchange_order_id),
            )
        )
        assert cack.accepted
        st = await adapter.order_info(OrderRef("o1", req.client_oid, ack.exchange_order_id))
        assert st.status in (OrderStatus.CANCELED, OrderStatus.FILLED)

    async def test_plan_order_lifecycle(self, adapter):
        req = PlanOrderRequest(
            order_id="p1",
            client_oid=make_client_oid(),
            symbol="USDGO/USDT",
            side=Side.BUY,
            order_type=OrderType.LIMIT,
            price=Decimal("1.0004"),
            quantity=Decimal("10"),
            trigger_type="market_price",
            trigger_price=Decimal("1.0003"),
        )
        ack = await adapter.place_plan_order(req)
        assert ack.accepted
        st = await adapter.order_info(
            OrderRef("p1", req.client_oid, ack.exchange_order_id), is_plan=True
        )
        assert st.is_plan and st.status == OrderStatus.OPEN
        m = await adapter.modify_plan_order(
            ModifyPlanOrderRequest(
                "USDGO/USDT",
                OrderRef("p1", req.client_oid, ack.exchange_order_id),
                new_price=Decimal("1.0003"),
            )
        )
        assert m.accepted
        c = await adapter.cancel_plan_order(
            CancelOrderRequest(
                "USDGO/USDT",
                OrderRef("p1", req.client_oid, ack.exchange_order_id),
            )
        )
        assert c.accepted
        assert (
            await adapter.order_info(
                OrderRef("p1", req.client_oid, ack.exchange_order_id), is_plan=True
            )
        ).status in (OrderStatus.CANCELED, OrderStatus.EXPIRED)

    async def test_account_fees_and_fills(self, adapter):
        snap = await adapter.account_snapshot()
        assert snap.balance("USDT").total >= 0
        fees = await adapter.fee_rates("USDGO/USDT")
        assert fees.maker >= 0 and fees.taker >= 0
        assert isinstance(
            await adapter.recent_fills(
                "USDGO/USDT",
                start_time=datetime.now(UTC) - timedelta(days=1),
            ),
            list,
        )
