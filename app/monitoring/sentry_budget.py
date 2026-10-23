from __future__ import annotations

import threading
import time
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from sentry_sdk.types import Event, Hint


class SentryEventBudget:
    def __init__(self, *, cooldown_seconds: float) -> None:
        self.cooldown_seconds = cooldown_seconds
        self._last_sent_at: dict[str, float] = {}
        self._lock = threading.Lock()

    def should_send(self, fingerprint: str, *, now: float | None = None) -> bool:
        current = time.monotonic() if now is None else now
        with self._lock:
            last = self._last_sent_at.get(fingerprint)
            if last is not None and current - last < self.cooldown_seconds:
                return False
            self._last_sent_at[fingerprint] = current
            return True


def event_fingerprint(event: Event) -> str:
    # An explicit fingerprint is how GlitchTip groups the event into an issue,
    # so it is also the budget key: one budget per issue, not per message.
    fingerprint = event.get("fingerprint")
    if (
        isinstance(fingerprint, list)
        and fingerprint
        and "{{ default }}" not in fingerprint
    ):
        return "fingerprint:" + ":".join(str(part) for part in fingerprint)
    exception = event.get("exception")
    if isinstance(exception, dict):
        values = exception.get("values")
        if isinstance(values, list) and values and isinstance(values[0], dict):
            first = values[0]
            return f"{first.get('type', 'unknown')}:{first.get('value', '')}"
    # Events from logging.error() carry no top-level "message", only a
    # logentry. Without it every such event shared one "unknown" budget, so a
    # watcher stall alert could be dropped because another error was sent.
    logentry = event.get("logentry")
    template = logentry.get("message") if isinstance(logentry, dict) else None
    message = template or event.get("message") or "unknown"
    tags = event.get("tags")
    network = tags.get("network", "") if isinstance(tags, dict) else ""
    return f"{event.get('logger', '')}:{message}:{network}"


def configure_sentry_event_budget(cooldown_seconds: float) -> None:
    from sentry_sdk.scope import add_global_event_processor

    budget = SentryEventBudget(cooldown_seconds=cooldown_seconds)

    def process_event(event: Event, hint: Hint) -> Event | None:
        del hint
        return event if budget.should_send(event_fingerprint(event)) else None

    add_global_event_processor(process_event)
