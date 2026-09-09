from datetime import UTC, datetime

from app.domain.callback import callback_signature, retry_delay


def test_callback_signature_is_stable_and_payload_sensitive() -> None:
    timestamp = datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC)
    payload = b'{"id":"pay_123","status":"paid"}'

    first = callback_signature("secret", timestamp, payload)
    second = callback_signature("secret", timestamp, payload)

    assert first == second
    assert first != callback_signature("secret", timestamp, payload + b" ")


def test_retry_delay_uses_capped_exponential_backoff() -> None:
    assert [retry_delay(attempt).total_seconds() for attempt in range(1, 8)] == [
        1,
        2,
        4,
        8,
        16,
        32,
        60,
    ]
