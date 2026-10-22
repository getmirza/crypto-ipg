"""
Sentry isolation for the chain watchers.

All watchers run in one process. Without their own isolation scope, HTTP
breadcrumbs from BSC, Ethereum and Polygon end up in the same buffer, so an
event for one chain shows another chain's RPC calls. Each watcher gets its own
scope tagged with its network, and each scan starts with empty breadcrumbs and
its scan id.
"""

from __future__ import annotations

import contextlib
from collections.abc import Iterator

import sentry_sdk


@contextlib.contextmanager
def watcher_scope(network: str) -> Iterator[None]:
    """Run a watcher loop in its own Sentry isolation scope."""
    with sentry_sdk.isolation_scope() as scope:
        scope.set_tag("network", network)
        scope.set_tag("component", "watcher")
        yield


def start_scan(scan_id: str) -> None:
    """Reset breadcrumbs and tag events with the scan that produced them."""
    scope = sentry_sdk.get_isolation_scope()
    scope.clear_breadcrumbs()
    scope.set_tag("scan_id", scan_id)
