from app.monitoring.sentry_budget import SentryEventBudget


def test_repeated_event_is_suppressed_until_cooldown_expires() -> None:
    budget = SentryEventBudget(cooldown_seconds=300)

    assert budget.should_send("rpc:403", now=100.0)
    assert not budget.should_send("rpc:403", now=200.0)
    assert budget.should_send("rpc:403", now=400.0)


def test_different_event_fingerprints_have_independent_budgets() -> None:
    budget = SentryEventBudget(cooldown_seconds=300)

    assert budget.should_send("rpc:403", now=100.0)
    assert budget.should_send("rpc:429", now=100.0)
