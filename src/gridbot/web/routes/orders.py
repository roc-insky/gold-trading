"""Orders page, its polling fragment and cancel command forms."""

from __future__ import annotations

from fastapi import APIRouter, Form, Request
from fastapi.responses import HTMLResponse

from gridbot.web.queries import orders_view
from gridbot.web.routes import (
    PairNotFoundError,
    enqueue_and_render,
    error_response,
    form_pair_symbol,
    pair_page,
)

router = APIRouter()


async def _orders_data(session, symbol):
    return await orders_view(session, symbol=symbol)


@router.get("/orders", response_class=HTMLResponse)
async def orders_page(request: Request, pair: str | None = None):
    return await pair_page(request, pair, _orders_data, "orders.html")


@router.get("/partials/orders", response_class=HTMLResponse)
async def orders_partial(request: Request, pair: str | None = None):
    return await pair_page(request, pair, _orders_data, "partials/orders_body.html")


@router.post("/orders/cancel-all")
async def orders_cancel_all(request: Request, pair: str = Form("")):
    try:
        symbol = await form_pair_symbol(request, pair)
    except PairNotFoundError:
        return error_response(request, "交易对不存在", status_code=404)
    payload: dict = {}
    if symbol:
        payload["symbol"] = symbol
    return await enqueue_and_render(request, "cancel_all_orders", payload)


@router.post("/orders/{order_id}/cancel")
async def order_cancel(request: Request, order_id: str):
    return await enqueue_and_render(request, "cancel_order", {"order_id": order_id})
