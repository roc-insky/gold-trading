"""JSON logging with redaction of secret-looking fields."""

import json
import logging
import sys
from datetime import UTC, datetime
from typing import IO, Any

_SECRET_KEY_PARTS = (
    "secret",
    "passphrase",
    "api_key",
    "apikey",
    "sign",
    "password",
    "token",
    "authorization",
)

_STANDARD_RECORD_ATTRS = frozenset(
    logging.LogRecord("", 0, "", 0, "", (), None).__dict__.keys()
) | {"message", "asctime", "taskName"}


def _is_secret_key(key: str) -> bool:
    lower = key.lower()
    return any(part in lower for part in _SECRET_KEY_PARTS)


def _redact(value: Any) -> Any:
    if isinstance(value, dict):
        return {
            key: ("***" if _is_secret_key(str(key)) else _redact(item))
            for key, item in value.items()
        }
    if isinstance(value, (list, tuple, set)):
        return type(value)(_redact(item) for item in value)
    return value


class RedactingFilter(logging.Filter):
    """Replace values of secret-looking record attributes with ``***``."""

    def filter(self, record: logging.LogRecord) -> bool:
        for key, value in list(record.__dict__.items()):
            if _is_secret_key(key):
                record.__dict__[key] = "***"
            elif key == "args":
                record.__dict__[key] = _redact(value)
        return True


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "ts": datetime.fromtimestamp(record.created, tz=UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "msg": record.getMessage(),
        }
        for key, value in record.__dict__.items():
            if key in _STANDARD_RECORD_ATTRS or key in payload:
                continue
            payload[key] = _redact(value)
        if record.exc_info:
            payload["exc_info"] = self.formatException(record.exc_info)
        return json.dumps(payload, ensure_ascii=False, default=str)


def configure_logging(level: str, stream: IO[str] | None = None) -> None:
    root = logging.getLogger()
    for handler in list(root.handlers):
        root.removeHandler(handler)
        handler.close()
    handler = logging.StreamHandler(stream if stream is not None else sys.stderr)
    handler.addFilter(RedactingFilter())
    handler.setFormatter(JsonFormatter())
    root.addHandler(handler)
    root.setLevel(level.upper() if isinstance(level, str) else level)
