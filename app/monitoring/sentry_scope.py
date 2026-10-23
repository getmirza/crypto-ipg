"""
Sentry isolation for the chain watchers.

All watchers run in one process. Without their own isolation scope, HTTP
breadcrumbs from BSC, Ethereum and Polygon end up in the same buffer, so an
event for one chain shows another chain's RPC calls. Each watcher gets its own
scope tagged with its network, and each scan starts with empty breadcrumbs and
its scan id.

Watcher alerts carry changing numbers (cursor, head, lag, age) in their
message. GlitchTip groups log events by that message, so every repeat of a
stall alert opened a new issue. ``alert_scope`` gives them a stable
fingerprint: one issue per condition and network, numbers as extra data.
"""

from __future__ import annotations

import contextlib
from collections.abc import Iterator, Mapping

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


@contextlib.contextmanager
def alert_scope(
    condition: str,
    network: str,
    *detail: str,
    tags: Mapping[str, object] | None = None,
    extra: Mapping[str, object] | None = None,
) -> Iterator[None]:
    """
    Group events logged inside into one issue per condition and network.

    ``detail`` narrows the group further (for example an error class). Tags
    should have few distinct values; changing numbers belong in ``extra``.
    """
    with sentry_sdk.new_scope() as scope:
        scope.fingerprint = [condition, network, *detail]
        scope.set_tag("alert", condition)
        for key, value in (tags or {}).items():
            scope.set_tag(key, str(value))
        for key, value in (extra or {}).items():
            scope.set_extra(key, value)
        yield
