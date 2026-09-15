from __future__ import annotations

_CURSOR_STALE_MARKERS = (
    "pruned",
    "history has been pruned",
    "block range extends beyond",
    "beyond current head",
)

_TRANSIENT_HTTP_STATUSES = frozenset({403, 429})
_TRANSIENT_RPC_MARKERS = ("limit exceeded", "rate limit", "too many requests")


class RpcError(Exception):
    """Base class for RPC failures the watcher can classify."""


class TransientRpcError(RpcError):
    """Rate limits, auth denials, timeouts, and other temporary RPC failures."""


class CursorStaleError(RpcError):
    """Cursor points at pruned history or a range beyond the chain tip."""


def is_cursor_stale_message(message: str) -> bool:
    lowered = message.lower()
    return any(marker in lowered for marker in _CURSOR_STALE_MARKERS)


def is_transient_http_status(status_code: int) -> bool:
    return status_code in _TRANSIENT_HTTP_STATUSES or status_code >= 500


def is_transient_rpc_message(message: str) -> bool:
    lowered = message.lower()
    return any(marker in lowered for marker in _TRANSIENT_RPC_MARKERS)
