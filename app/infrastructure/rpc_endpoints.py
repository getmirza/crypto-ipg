from __future__ import annotations

import logging
import time
from collections.abc import Awaitable, Callable, Sequence
from typing import TypeVar

from app.infrastructure.rpc_errors import (
    EndpointMisconfiguredError,
    HistoryUnavailableError,
    RpcError,
    RpcResponseError,
    endpoint_label,
)

T = TypeVar("T")

_SEVERE_ERRORS: tuple[type[RpcError], ...] = (
    HistoryUnavailableError,
    EndpointMisconfiguredError,
    RpcResponseError,
)


def parse_rpc_urls(value: str | Sequence[str]) -> tuple[str, ...]:
    """Split a comma/space separated URL list (or a sequence), keeping order."""
    items = value.replace(",", " ").split() if isinstance(value, str) else value
    urls = tuple(dict.fromkeys(item.strip() for item in items if item.strip()))
    if not urls:
        raise ValueError("at least one RPC URL is required")
    return urls


class RpcEndpointPool:
    """
    Ordered RPC endpoints for one network.

    Every operation runs against a single endpoint so the answers it combines
    (head, blocks, logs) come from one provider. When it fails with any RPC
    error (transient, history, unclassified or misconfigured) the next endpoint
    is tried, and the failed one is skipped for ``cooldown_seconds`` so the
    primary is preferred again afterwards. Non-RPC exceptions (bugs, bad data)
    are not retried elsewhere.
    """

    def __init__(
        self,
        urls: str | Sequence[str],
        *,
        name: str,
        cooldown_seconds: float = 60.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.urls = parse_rpc_urls(urls)
        self.name = name
        self.cooldown_seconds = cooldown_seconds
        self._clock = clock
        self._failed_until: dict[str, float] = {}
        self.last_endpoint: str | None = None

    @property
    def primary(self) -> str:
        return self.urls[0]

    def ordered(self) -> list[str]:
        now = self._clock()
        healthy = [url for url in self.urls if self._failed_until.get(url, 0.0) <= now]
        return healthy + [url for url in self.urls if url not in healthy]

    async def call(self, operation: Callable[[str], Awaitable[T]]) -> T:
        candidates = self.ordered()
        failures: list[tuple[str, RpcError]] = []
        for index, url in enumerate(candidates):
            try:
                result = await operation(url)
            except RpcError as exc:
                self._failed_until[url] = self._clock() + self.cooldown_seconds
                failures.append((url, exc))
                if index + 1 < len(candidates):
                    logging.warning(
                        "%s RPC endpoint %s failed (%s: %s); failing over to %s",
                        self.name,
                        endpoint_label(url),
                        type(exc).__name__,
                        exc,
                        endpoint_label(candidates[index + 1]),
                    )
                continue
            self._failed_until.pop(url, None)
            self.last_endpoint = endpoint_label(url)
            return result
        raise self._combined_error(failures)

    def _combined_error(self, failures: list[tuple[str, RpcError]]) -> RpcError:
        # A pruned, misconfigured or failing endpoint must stay visible even if
        # a fallback was only rate limited, so those errors win over transient
        # ones, in this order.
        url, chosen = next(
            (
                (url, exc)
                for severe in _SEVERE_ERRORS
                for url, exc in failures
                if isinstance(exc, severe)
            ),
            failures[-1],
        )
        self.last_endpoint = endpoint_label(url)
        if len(failures) == 1:
            return chosen
        summary = ", ".join(
            f"{endpoint_label(item_url)}: {type(exc).__name__}" for item_url, exc in failures
        )
        combined = type(chosen)(f"{chosen} [all {len(failures)} endpoints failed: {summary}]")
        combined.__cause__ = chosen
        return combined
