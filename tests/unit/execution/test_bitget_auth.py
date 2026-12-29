import base64
import hashlib
import hmac

from gridbot.execution.bitget.auth import build_headers, sign, ws_sign


def test_sign_matches_prehash_formula():
    expected = base64.b64encode(
        hmac.new(
            b"sec",
            b"1700000000000GET/api/v2/spot/account/assets?asset=USDGO",
            hashlib.sha256,
        ).digest()
    ).decode()
    assert (
        sign("sec", "1700000000000", "GET", "/api/v2/spot/account/assets", "asset=USDGO", "")
        == expected
    )


def test_sign_without_query_omits_question_mark():
    expected = base64.b64encode(
        hmac.new(
            b"sec",
            b"1700000000000GET/api/v2/spot/account/assets",
            hashlib.sha256,
        ).digest()
    ).decode()
    assert sign("sec", "1700000000000", "GET", "/api/v2/spot/account/assets", "", "") == expected


def test_headers_include_access_fields():
    h = build_headers(
        "AK",
        "sec",
        "PP",
        "1700000000000",
        "post",
        "/api/v2/spot/trade/place-order",
        "",
        '{"a":1}',
    )
    assert h["ACCESS-KEY"] == "AK"
    assert h["ACCESS-PASSPHRASE"] == "PP"
    assert h["ACCESS-TIMESTAMP"] == "1700000000000"
    assert h["ACCESS-SIGN"]
    assert h["Content-Type"] == "application/json"


def test_ws_sign():
    expected = base64.b64encode(
        hmac.new(b"sec", b"1700000000000GET/user/verify", hashlib.sha256).digest()
    ).decode()
    assert ws_sign("sec", "1700000000000") == expected
