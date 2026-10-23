"""
Keep RPC credentials out of Sentry events.

Paid RPC providers often put the API key in the URL path or query
(``https://bsc-mainnet.nodereal.io/v1/<key>``). Our error messages carry only
the host, but Sentry also records frame locals (the ``url`` variables of the
RPC gateways, the endpoint lists) and httpx breadcrumbs and spans (the request
URL and its query). This processor removes the secret parts of every
configured RPC URL from an event before it is sent.
"""

from __future__ import annotations

from collections.abc import Iterable
from typing import TYPE_CHECKING, Any, cast
from urllib.parse import parse_qsl, unquote, urlsplit

if TYPE_CHECKING:
    from sentry_sdk.types import Event, Hint

REDACTED = "[redacted]"

# Path segments at least this long are treated as keys (Infura, Alchemy,
# NodeReal, Ankr and QuickNode keys are 32+ characters); shorter ones such as
# "v1", "bsc" or "mainnet" are kept so events stay readable.
_MIN_PATH_SECRET_LENGTH = 16
_MIN_QUERY_SECRET_LENGTH = 6


def url_secrets(urls: Iterable[str], extra: Iterable[str | None] = ()) -> list[str]:
    """Return the parts of ``urls`` that may be credentials, plus ``extra``, longest first."""
    secrets: set[str] = {value for value in extra if value}
    for url in urls:
        parts = urlsplit(url)
        for segment in parts.path.split("/"):
            if len(segment) >= _MIN_PATH_SECRET_LENGTH:
                secrets.update({segment, unquote(segment)})
        for _, value in parse_qsl(parts.query, keep_blank_values=False):
            if len(value) >= _MIN_QUERY_SECRET_LENGTH:
                secrets.add(value)
        if parts.password:
            secrets.update({parts.password, unquote(parts.password)})
    return sorted(secrets, key=len, reverse=True)


def scrub(value: Any, secrets: list[str]) -> Any:
    """Replace every secret in the strings of a JSON-like structure."""
    if isinstance(value, str):
        for secret in secrets:
            if secret in value:
                value = value.replace(secret, REDACTED)
        return value
    if isinstance(value, dict):
        return {key: scrub(item, secrets) for key, item in value.items()}
    if isinstance(value, list | tuple):
        return [scrub(item, secrets) for item in value]
    return value


def configure_sentry_secret_scrubber(
    urls: Iterable[str], extra: Iterable[str | None] = ()
) -> None:
    """Install the scrubber for RPC URLs and other secrets (e.g. TRON_API_KEY)."""
    secrets = url_secrets(urls, extra)
    if not secrets:
        return
    from sentry_sdk.scope import add_global_event_processor

    def process_event(event: Event, hint: Hint) -> Event | None:
        del hint
        return cast("Event", scrub(event, secrets))

    add_global_event_processor(process_event)
