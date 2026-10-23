from typing import Any

from app.monitoring.sentry_budget import SentryEventBudget, event_fingerprint


def test_repeated_event_is_suppressed_until_cooldown_expires() -> None:
    budget = SentryEventBudget(cooldown_seconds=300)

    assert budget.should_send("rpc:403", now=100.0)
    assert not budget.should_send("rpc:403", now=200.0)
    assert budget.should_send("rpc:403", now=400.0)


def test_different_event_fingerprints_have_independent_budgets() -> None:
    budget = SentryEventBudget(cooldown_seconds=300)

    assert budget.should_send("rpc:403", now=100.0)
    assert budget.should_send("rpc:429", now=100.0)


def _log_event(template: str, network: str, *params: object) -> Any:
    # Shape of an event produced by sentry_sdk's LoggingIntegration: no
    # top-level "message", only a logentry, plus the scope's tags.
    return {
        "logger": "root",
        "logentry": {"message": template, "formatted": template % params, "params": params},
        "tags": {"network": network},
    }


def test_log_errors_are_budgeted_by_template_and_network() -> None:
    stalled_bsc = _log_event("watcher for %s is stalled at %s", "BSC", "BSC", 1)
    stalled_bsc_later = _log_event("watcher for %s is stalled at %s", "BSC", "BSC", 2)
    stalled_eth = _log_event("watcher for %s is stalled at %s", "ETHEREUM", "ETHEREUM", 1)
    rejected_bsc = _log_event("Rejected %s transfer %s", "BSC", "BSC", "0xabc")

    assert event_fingerprint(stalled_bsc) == event_fingerprint(stalled_bsc_later)
    assert len({
        event_fingerprint(stalled_bsc),
        event_fingerprint(stalled_eth),
        event_fingerprint(rejected_bsc),
    }) == 3


def test_exception_events_keep_type_and_value_fingerprint() -> None:
    event: Any = {"exception": {"values": [{"type": "RuntimeError", "value": "boom"}]}}

    assert event_fingerprint(event) == "RuntimeError:boom"


def test_an_explicit_fingerprint_is_the_budget_key() -> None:
    # The stall alert sets fingerprint ["watcher-stalled", network] so that
    # GlitchTip keeps one issue; the budget must follow the same grouping.
    stalled = _log_event("watcher for %s is stalled at %s", "BSC", "BSC", 1)
    stalled["fingerprint"] = ["watcher-stalled", "BSC"]
    reworded = _log_event("watcher for %s stalled; cursor %s", "BSC", "BSC", 2)
    reworded["fingerprint"] = ["watcher-stalled", "BSC"]
    other_chain = _log_event("watcher for %s is stalled at %s", "ETHEREUM", "ETHEREUM", 1)
    other_chain["fingerprint"] = ["watcher-stalled", "ETHEREUM"]

    assert event_fingerprint(stalled) == event_fingerprint(reworded)
    assert event_fingerprint(stalled) != event_fingerprint(other_chain)


def test_default_fingerprint_keeps_the_message_budget() -> None:
    event = _log_event("watcher for %s is stalled at %s", "BSC", "BSC", 1)
    plain = event_fingerprint(event)
    event["fingerprint"] = ["{{ default }}"]

    assert event_fingerprint(event) == plain
