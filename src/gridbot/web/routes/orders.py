"""Orders page, its polling fragment and cancel command forms."""

from fastapi import APIRouter, Request
from fastapi.responses import HTMLResponse

from gridbot.web.queries import orders_view
from gridbot.web.routes import enqueue_and_render, render

router = APIRouter()


async def _orders_data(request: Request):
    async with request.app.state.session_factory() as session:
        return await orders_view(session)


@router.get("/orders", response_class=HTMLResponse)
async def orders_page(request: Request):
    return render(request, "orders.html", {"view": await _orders_data(request)})


@router.get("/partials/orders", response_class=HTMLResponse)
async def orders_partial(request: Request):
    return render(request, "partials/orders_body.html", {"view": await _orders_data(request)})


@router.post("/orders/cancel-all")
async def orders_cancel_all(request: Request):
    return await enqueue_and_render(request, "cancel_all_orders", {})


@router.post("/orders/{order_id}/cancel")
async def order_cancel(request: Request, order_id: str):
    return await enqueue_and_render(request, "cancel_order", {"order_id": order_id})
