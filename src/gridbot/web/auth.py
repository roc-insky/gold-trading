"""Authentication, session, CSRF and login rate-limit helpers for the web UI."""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import tempfile
import time
from collections import deque
from pathlib import Path

from itsdangerous import BadSignature, SignatureExpired, URLSafeTimedSerializer

from gridbot.security import hash_password, verify_password

SESSION_COOKIE = "gridbot_session"
SESSION_MAX_AGE_S = 43200
_CSRF_DOMAIN = b"gridbot-csrf"


class UserStore:
    """Load the admin user from ``user.json`` with settings-based fallback."""

    def __init__(
        self,
        user_file: Path,
        *,
        fallback_user: str,
        fallback_hash: str,
    ) -> None:
        self._path = Path(user_file)
        self._fallback_user = fallback_user
        self._fallback_hash = fallback_hash

    def load(self) -> tuple[str, str]:
        try:
            raw = self._path.read_text(encoding="utf-8")
            data = json.loads(raw)
        except (OSError, json.JSONDecodeError):
            return self._fallback_user, self._fallback_hash
        if not isinstance(data, dict):
            return self._fallback_user, self._fallback_hash
        username = data.get("username")
        password_hash = data.get("password_hash")
        if not isinstance(username, str) or not isinstance(password_hash, str):
            return self._fallback_user, self._fallback_hash
        if not username or not password_hash:
            return self._fallback_user, self._fallback_hash
        return username, password_hash

    def verify(self, username: str, password: str) -> bool:
        stored_user, stored_hash = self.load()
        if not stored_hash or not username or not password:
            return False
        if not hmac.compare_digest(username.encode("utf-8"), stored_user.encode("utf-8")):
            return False
        return verify_password(stored_hash, password)

    def update_password(self, current: str, new: str) -> bool:
        stored_user, stored_hash = self.load()
        if not stored_hash or not verify_password(stored_hash, current):
            return False
        new_hash = hash_password(new)
        parent = self._path.parent
        parent_existed = parent.exists()
        parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        if not parent_existed:
            try:
                os.chmod(parent, 0o700)
            except OSError:
                pass
        fd, tmp_name = tempfile.mkstemp(dir=parent, prefix=f".{self._path.name}.", suffix=".tmp")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                json.dump({"username": stored_user, "password_hash": new_hash}, handle)
                handle.flush()
                os.fsync(handle.fileno())
            os.chmod(tmp_name, 0o600)
            os.replace(tmp_name, self._path)
        except BaseException:
            try:
                os.unlink(tmp_name)
            except OSError:
                pass
            raise
        return True


class SessionManager:
    """Create and validate signed session tokens containing the username."""

    def __init__(self, secret: str, *, max_age_s: int = SESSION_MAX_AGE_S) -> None:
        self._serializer = URLSafeTimedSerializer(secret, salt="gridbot-session")
        self.max_age_s = max_age_s

    def create(self, username: str) -> str:
        return self._serializer.dumps({"username": username})

    def load(self, token: str | None) -> str | None:
        if not token:
            return None
        try:
            data = self._serializer.loads(token, max_age=self.max_age_s)
        except (BadSignature, SignatureExpired):
            return None
        if not isinstance(data, dict):
            return None
        username = data.get("username")
        if not isinstance(username, str) or not username:
            return None
        return username


class LoginRateLimiter:
    """Per-IP sliding-window limiter for failed login attempts."""

    def __init__(self, max_attempts: int = 5, window_s: int = 900) -> None:
        self.max_attempts = max_attempts
        self.window_s = window_s
        self._failures: dict[str, deque[float]] = {}

    def _prune(self, ip: str, now: float) -> deque[float]:
        failures = self._failures.get(ip)
        if failures is None:
            return deque()
        cutoff = now - self.window_s
        while failures and failures[0] <= cutoff:
            failures.popleft()
        if not failures:
            self._failures.pop(ip, None)
            return deque()
        return failures

    def allow(self, ip: str) -> bool:
        failures = self._prune(ip, time.monotonic())
        return len(failures) < self.max_attempts

    def record_failure(self, ip: str) -> None:
        now = time.monotonic()
        failures = self._prune(ip, now)
        failures.append(now)
        self._failures[ip] = failures

    def record_success(self, ip: str) -> None:
        self._failures.pop(ip, None)


def csrf_token(session_token: str) -> str:
    """Derive the CSRF token from the signed session token.

    The session token is already HMAC-signed by :class:`SessionManager`, so a
    domain-separated HMAC of it is unguessable without the session value.
    """
    return hmac.new(_CSRF_DOMAIN, session_token.encode("utf-8"), hashlib.sha256).hexdigest()


def verify_csrf(session_token: str | None, token: str | None) -> bool:
    if not session_token or not token:
        return False
    return hmac.compare_digest(csrf_token(session_token), token)
