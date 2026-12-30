"""Shared domain enums and immutable data types."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from decimal import Decimal
from enum import Enum
from typing import Any


class Side(str, Enum):
    BUY = "buy"
    SELL = "sell"


class OrderType(str, Enum):
    LIMIT = "limit"
    MARKET = "market"


class TimeInForce(str, Enum):
    GTC = "gtc"
    IOC = "ioc"
    FOK = "fok"


class OrderStatus(str, Enum):
    SUBMITTING = "submitting"
    OPEN = "open"
    PARTIALLY_FILLED = "partially_filled"
    FILLED = "filled"
    CANCELED = "canceled"
    REJECTED = "rejected"
    EXPIRED = "expired"
    UNKNOWN = "unknown"


class IntentKind(str, Enum):
    PLACE_ORDER = "place_order"
    CANCEL_ORDER = "cancel_order"
    REPLACE_ORDER = "replace_order"
    PLACE_PLAN_ORDER = "place_plan_order"
    CANCEL_PLAN_ORDER = "cancel_plan_order"
    MODIFY_PLAN_ORDER = "modify_plan_order"
    CANCEL_ORDERS = "cancel_orders"


class IntentStatus(str, Enum):
    RECEIVED = "received"
    SUBMITTED = "submitted"
    EXECUTED = "executed"
    PARTIALLY_FILLED = "partially_filled"
    CANCELED = "canceled"
    REJECTED = "rejected"
    FAILED = "failed"


class RunStatus(str, Enum):
    STOPPED = "stopped"
    RUNNING = "running"
    PAUSED = "paused"
    GUARD_TRIGGERED = "guard_triggered"
    NEEDS_ATTENTION = "needs_attention"


class CommandStatus(str, Enum):
    PENDING = "pending"
    PROCESSING = "processing"
    DONE = "done"
    FAILED = "failed"


class Mode(str, Enum):
    LIVE = "live"
    PAPER = "paper"


class ReservationState(str, Enum):
    ACTIVE = "active"
    CONSUMED = "consumed"
    RELEASED = "released"


@dataclass(frozen=True)
class SymbolRules:
    symbol: str
    base_asset: str
    quote_asset: str
    price_tick: Decimal
    price_precision: int
    quantity_precision: int
    min_trade_usdt: Decimal
    min_trade_amount: Decimal
    max_limit_amount: Decimal
    max_market_amount: Decimal
    status: str = "online"


@dataclass(frozen=True)
class FeeRates:
    symbol: str
    maker: Decimal
    taker: Decimal
    source: str
    fetched_at: datetime


@dataclass(frozen=True)
class Balance:
    asset: str
    available: Decimal
    frozen: Decimal

    @property
    def total(self) -> Decimal:
        return self.available + self.frozen


@dataclass(frozen=True)
class AccountSnapshot:
    balances: tuple[Balance, ...]
    fetched_at: datetime

    def balance(self, asset: str) -> Balance:
        for item in self.balances:
            if item.asset == asset:
                return item
        return Balance(asset=asset, available=Decimal("0"), frozen=Decimal("0"))


@dataclass(frozen=True)
class Ticker:
    symbol: str
    last: Decimal
    bid: Decimal
    ask: Decimal
    high_24h: Decimal
    low_24h: Decimal
    ts: datetime


@dataclass(frozen=True)
class BookLevel:
    price: Decimal
    quantity: Decimal


@dataclass(frozen=True)
class OrderBook:
    symbol: str
    bids: tuple[BookLevel, ...]
    asks: tuple[BookLevel, ...]
    ts: datetime

    @property
    def best_bid(self) -> Decimal | None:
        return self.bids[0].price if self.bids else None

    @property
    def best_ask(self) -> Decimal | None:
        return self.asks[0].price if self.asks else None


@dataclass(frozen=True)
class Trade:
    symbol: str
    price: Decimal
    quantity: Decimal
    ts: datetime


@dataclass(frozen=True)
class Candle:
    symbol: str
    ts: datetime
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: Decimal


@dataclass(frozen=True)
class Trigger:
    trigger_type: str
    trigger_price: Decimal


@dataclass(frozen=True)
class Target:
    order_ref: str | None = None
    intent_id: str | None = None


@dataclass(frozen=True)
class CancelFilter:
    symbol: str | None = None
    run_id: str | None = None
    purposes: tuple[str, ...] | None = None


@dataclass(frozen=True)
class Intent:
    id: str
    strategy_run_id: str
    created_at: datetime
    kind: IntentKind
    symbol: str
    side: Side | None = None
    order_type: OrderType | None = None
    quantity: Decimal | None = None
    quote_amount: Decimal | None = None
    price: Decimal | None = None
    time_in_force: TimeInForce | None = None
    trigger: Trigger | None = None
    target: Target | None = None
    purpose: str = ""
    metadata: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class Rejected:
    code: str
    detail: str
    limit: str | None = None
    current: Decimal | None = None
    requested: Decimal | None = None
    excess: Decimal | None = None


@dataclass(frozen=True)
class OrderRef:
    order_id: str
    client_oid: str
    exchange_order_id: str | None = None


@dataclass(frozen=True)
class PlaceOrderRequest:
    order_id: str
    client_oid: str
    symbol: str
    side: Side
    order_type: OrderType
    quantity: Decimal
    price: Decimal | None = None
    time_in_force: TimeInForce = TimeInForce.GTC
    purpose: str = ""


@dataclass(frozen=True)
class CancelOrderRequest:
    symbol: str
    ref: OrderRef


@dataclass(frozen=True)
class ReplaceOrderRequest:
    symbol: str
    ref: OrderRef
    new_client_oid: str
    new_price: Decimal
    new_quantity: Decimal


@dataclass(frozen=True)
class PlanOrderRequest:
    order_id: str
    client_oid: str
    symbol: str
    side: Side
    order_type: OrderType
    price: Decimal
    quantity: Decimal
    trigger_type: str
    trigger_price: Decimal
    time_in_force: TimeInForce = TimeInForce.GTC
    purpose: str = ""


@dataclass(frozen=True)
class ModifyPlanOrderRequest:
    symbol: str
    ref: OrderRef
    new_price: Decimal | None = None
    new_quantity: Decimal | None = None
    new_trigger_price: Decimal | None = None


@dataclass(frozen=True)
class OrderAck:
    accepted: bool
    client_oid: str
    exchange_order_id: str | None = None
    status: OrderStatus | None = None
    error_code: str | None = None
    error_message: str | None = None


@dataclass(frozen=True)
class OrderState:
    exchange_order_id: str
    client_oid: str
    symbol: str
    side: Side
    order_type: OrderType
    price: Decimal | None
    quantity: Decimal
    filled_qty: Decimal
    avg_fill_price: Decimal
    fee: Decimal
    fee_currency: str
    status: OrderStatus
    exchange_status: str
    created_at: datetime
    updated_at: datetime
    is_plan: bool = False
    trigger_type: str | None = None
    trigger_price: Decimal | None = None
    parent_exchange_order_id: str | None = None


@dataclass(frozen=True)
class FillState:
    exchange_trade_id: str
    exchange_order_id: str
    client_oid: str
    symbol: str
    side: Side
    price: Decimal
    quantity: Decimal
    quote_amount: Decimal
    fee: Decimal
    fee_currency: str
    filled_at: datetime


@dataclass(frozen=True)
class MarketEvent:
    kind: str
    symbol: str
    ticker: Ticker | None = None
    orderbook: OrderBook | None = None
    trade: Trade | None = None
    candle: Candle | None = None


@dataclass(frozen=True)
class PrivateEvent:
    kind: str
    order: OrderState | None = None
    fill: FillState | None = None
    balances: tuple[Balance, ...] | None = None


@dataclass(frozen=True)
class Capabilities:
    plan_orders: bool = False
    cancel_replace: bool = False
    batch_orders: bool = False
    ws_private: bool = False
    ws_public: bool = True
    plan_sub_orders: bool = False


@dataclass(frozen=True)
class ResolvedOrder:
    intent_id: str
    symbol: str
    side: Side
    order_type: OrderType
    price: Decimal | None
    quantity: Decimal | None
    quote_amount: Decimal | None
    time_in_force: TimeInForce
    purpose: str
    is_plan: bool = False
    trigger: Trigger | None = None
    grid_level_price: Decimal | None = None


@dataclass(frozen=True)
class PlaceAction:
    intent_id: str
    order: ResolvedOrder


@dataclass(frozen=True)
class CancelAction:
    intent_id: str
    symbol: str
    ref: OrderRef


@dataclass(frozen=True)
class ReplaceAction:
    intent_id: str
    symbol: str
    ref: OrderRef
    price: Decimal
    quantity: Decimal


@dataclass(frozen=True)
class PlacePlanAction:
    intent_id: str
    order: ResolvedOrder


@dataclass(frozen=True)
class CancelPlanAction:
    intent_id: str
    symbol: str
    ref: OrderRef


@dataclass(frozen=True)
class ModifyPlanAction:
    intent_id: str
    symbol: str
    ref: OrderRef
    price: Decimal | None = None
    quantity: Decimal | None = None
    trigger: Trigger | None = None


@dataclass(frozen=True)
class CancelOrdersAction:
    intent_id: str
    run_id: str
    symbol: str


ResolvedAction = (
    PlaceAction
    | CancelAction
    | ReplaceAction
    | PlacePlanAction
    | CancelPlanAction
    | ModifyPlanAction
    | CancelOrdersAction
)


@dataclass(frozen=True)
class Resolution:
    intent_id: str
    actions: tuple[ResolvedAction, ...] = ()
    rejected: Rejected | None = None
