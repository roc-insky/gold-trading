"""Password hashing, key masking, and Fernet payload encryption helpers."""

import json
from pathlib import Path
from typing import Any

from argon2 import PasswordHasher
from argon2.exceptions import InvalidHashError, VerificationError, VerifyMismatchError
from cryptography.fernet import Fernet

_hasher = PasswordHasher()


def hash_password(password: str) -> str:
    return _hasher.hash(password)


def verify_password(password_hash: str, password: str) -> bool:
    try:
        return _hasher.verify(password_hash, password)
    except (VerifyMismatchError, InvalidHashError, VerificationError):
        return False


def mask_key(key: str) -> str:
    if len(key) <= 8:
        return "…"
    return f"{key[:4]}…{key[-4:]}"


def load_fernet(path: Path) -> Fernet:
    return Fernet(Path(path).read_bytes().strip())


def encrypt_payload(fernet: Fernet, data: dict[str, Any]) -> str:
    return fernet.encrypt(json.dumps(data).encode("utf-8")).decode("utf-8")


def decrypt_payload(fernet: Fernet, token: str) -> dict[str, Any]:
    return json.loads(fernet.decrypt(token.encode("utf-8")).decode("utf-8"))
