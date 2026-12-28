"""Unified exchange execution capability (Bitget classic spot first)."""

from gridbot.execution.protocol import (
    CLIENT_OID_PREFIX,
    Capabilities,
    ExchangeAdapter,
    ExchangeError,
    ExchangeRejected,
    ExchangeTransportError,
    RateLimitError,
    make_client_oid,
)

__all__ = [
    "CLIENT_OID_PREFIX",
    "Capabilities",
    "ExchangeAdapter",
    "ExchangeError",
    "ExchangeRejected",
    "ExchangeTransportError",
    "RateLimitError",
    "make_client_oid",
]
