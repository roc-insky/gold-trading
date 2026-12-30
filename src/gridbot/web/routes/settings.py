"""Settings page, credential/password forms and fee refresh command."""

from fastapi import APIRouter, Form, Request
from fastapi.responses import HTMLResponse

from gridbot.security import encrypt_payload, load_fernet
from gridbot.web.queries import settings_view
from gridbot.web.routes import (
    PairNotFoundError,
    enqueue_and_render,
    error_response,
    form_pair_symbol,
    render,
)

router = APIRouter()

PASSWORD_UPDATED_HTML = '<p class="success" role="status">密码已更新</p>'


async def _settings_data(request: Request):
    async with request.app.state.session_factory() as session:
        return await settings_view(session)


@router.get("/settings", response_class=HTMLResponse)
async def settings_page(request: Request):
    return render(request, "settings.html", {"view": await _settings_data(request)})


@router.get("/partials/settings", response_class=HTMLResponse)
async def settings_partial(request: Request):
    return render(request, "partials/settings_body.html", {"view": await _settings_data(request)})


@router.post("/settings/password")
async def settings_password(
    request: Request,
    current_password: str = Form(""),
    new_password: str = Form(""),
):
    if not current_password or not new_password:
        return error_response(request, "当前密码和新密码不能为空", status_code=400)
    if not request.app.state.user_store.update_password(current_password, new_password):
        return error_response(request, "当前密码不正确", status_code=400)
    return HTMLResponse(PASSWORD_UPDATED_HTML)


@router.post("/settings/credentials")
async def settings_credentials(
    request: Request,
    api_key: str = Form(""),
    secret: str = Form(""),
    passphrase: str = Form(""),
):
    if not (api_key.strip() and secret.strip() and passphrase.strip()):
        return error_response(request, "API Key、Secret 和 Passphrase 不能为空")
    try:
        fernet = load_fernet(request.app.state.settings.master_key_file)
    except (OSError, ValueError):
        return error_response(request, "主密钥未配置", status_code=500)
    token = encrypt_payload(
        fernet,
        {"api_key": api_key, "secret": secret, "passphrase": passphrase},
    )
    return await enqueue_and_render(request, "update_credentials", {"encrypted": token})


@router.post("/settings/refresh-fees")
async def settings_refresh_fees(request: Request, pair: str = Form("")):
    try:
        symbol = await form_pair_symbol(request, pair)
    except PairNotFoundError:
        return error_response(request, "交易对不存在", status_code=404)
    payload: dict = {}
    if symbol:
        payload["symbol"] = symbol
    return await enqueue_and_render(request, "refresh_fees", payload)
