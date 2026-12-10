from __future__ import annotations

from urllib.parse import urlsplit

# The endpoint no longer serves this history. Never skip blocks because of it.
_HISTORY_UNAVAILABLE_MARKERS = (
    "pruned",
    "history has been pruned",
    # bsc-rpc.publicnode.com: "Archive requests require a personal token"
    "archive",
)

# The backend that answered is behind the head another backend reported. Load
# balanced public RPCs (publicnode, Cloudflare + Envoy) hit this regularly.
_NODE_BEHIND_MARKERS = (
    "block range extends beyond",
    "beyond current head",
)
# Ambiguous outside a ranged log query, so only classified for eth_getLogs.
_NODE_BEHIND_LOG_MARKERS = (
    "invalid block range params",
    "header not found",
    "unknown block",
)

# eth_getLogs range holds more logs than the provider returns at once.
# bsc-rpc.publicnode.com: "query exceeds max results 20000, retry with the
# range A-B"; geth-style nodes: "query returned more than 10000 results".
_LOG_RANGE_TOO_LARGE_MARKERS = (
    "exceeds max results",
    "query returned more than",
)

_TRANSIENT_HTTP_STATUSES = frozenset({403, 429})
_TRANSIENT_RPC_MARKERS = (
    "limit exceeded",
    "rate limit",
    "too many requests",
    # dRPC: "Temporary internal error. Please retry" and
    # "Request timeout on the free plan, please upgrade to paid plan"
    "please retry",
    "try again",
    "temporar",
    "timeout",
    "timed out",
)


class RpcError(Exception):
    """Base class for RPC failures the watcher can classify."""


class TransientRpcError(RpcError):
    """Rate limits, auth denials, timeouts, and other temporary RPC failures."""


class NodeBehindError(TransientRpcError):
    """The answering backend is behind the chain head; retry, never move the cursor."""


class HistoryUnavailableError(RpcError):
    """The endpoint cannot serve blocks the cursor still has to scan (pruned node)."""


class RpcResponseError(RpcError, RuntimeError):
    """
    An RPC error we do not classify.

    Another endpoint is tried first; if every endpoint fails it is reported as
    an unexpected watcher failure (ERROR).
    """


class LogRangeTooLargeError(RpcResponseError):
    """
    eth_getLogs refused the range for holding too many logs; ask a smaller one.

    The same range fails the same way on every retry. If even one block is
    too large it stays an unclassified error, as before.
    """


class EndpointMisconfiguredError(RpcError):
    """The endpoint serves another chain or would silently drop logs; never use it."""


class CursorStaleError(RpcError):
    """
    Cursor is ahead of the chain tip; the watcher may only move it backwards.

    No gateway raises this any more: every range error is a lagging backend
    (NodeBehindError). It is kept for an operator-driven reset, which still
    refuses to move the cursor forward.
    """


def is_history_unavailable_message(message: str) -> bool:
    lowered = message.lower()
    return any(marker in lowered for marker in _HISTORY_UNAVAILABLE_MARKERS)


def is_node_behind_message(message: str, *, method: str | None = None) -> bool:
    lowered = message.lower()
    if any(marker in lowered for marker in _NODE_BEHIND_MARKERS):
        return True
    return method == "eth_getLogs" and any(
        marker in lowered for marker in _NODE_BEHIND_LOG_MARKERS
    )


def is_log_range_too_large_message(message: str) -> bool:
    lowered = message.lower()
    return any(marker in lowered for marker in _LOG_RANGE_TOO_LARGE_MARKERS)


def is_transient_http_status(status_code: int) -> bool:
    return status_code in _TRANSIENT_HTTP_STATUSES or status_code >= 500


def is_transient_rpc_message(message: str) -> bool:
    lowered = message.lower()
    return any(marker in lowered for marker in _TRANSIENT_RPC_MARKERS)


def endpoint_label(url: str) -> str:
    """Return the host of an RPC URL; paths and queries can hold API keys."""
    return urlsplit(url).hostname or "rpc"
