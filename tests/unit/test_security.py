from cryptography.fernet import Fernet

from gridbot.security import (
    decrypt_payload,
    encrypt_payload,
    hash_password,
    mask_key,
    verify_password,
)


def test_fernet_roundtrip_and_mask():
    key = Fernet.generate_key()
    f = Fernet(key)
    token = encrypt_payload(f, {"api_key": "AK12345678", "secret": "S"})
    assert "AK12345678" not in token
    assert decrypt_payload(f, token) == {"api_key": "AK12345678", "secret": "S"}
    assert mask_key("AK12345678") == "AK12…5678"


def test_password_hash_verify():
    h = hash_password("s3cret-pass")
    assert verify_password(h, "s3cret-pass") and not verify_password(h, "wrong")
