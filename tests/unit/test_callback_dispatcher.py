import json
from datetime import UTC, datetime
from uuid import uuid4

from app.application.callbacks import (
    CallbackDelivery,
    CallbackDispatcher,
    DeliveryStatus,
)


class RecordingSender:
    def __init__(self, statuses: list[int]) -> None:
        self.statuses = statuses
        self.requests: list[tuple[str, bytes, dict[str, str]]] = []

    async def post(self, url: str, body: bytes, headers: dict[str, str]) -> int:
        self.requests.append((url, body, headers))
        return self.statuses.pop(0)


async def test_callback_has_security_headers_and_is_not_resent_after_success() -> None:
    sender = RecordingSender([200])
    dispatcher = CallbackDispatcher(sender, max_attempts=3)
    delivery = CallbackDelivery(
        id=uuid4(),
        event_id=uuid4(),
        payment_id=uuid4(),
        callback_url="https://merchant.example/callback",
        payload={"id": "pay_123", "status": "paid"},
        next_attempt_at=datetime.now(UTC),
    )

    await dispatcher.deliver(delivery, secret="callback-secret")
    await dispatcher.deliver(delivery, secret="callback-secret")

    assert delivery.status is DeliveryStatus.DELIVERED
    assert len(sender.requests) == 1
    _, body, headers = sender.requests[0]
    assert json.loads(body) == delivery.payload
    assert headers["X-Callback-Request-ID"] == str(delivery.id)
    assert headers["X-Callback-Signature"]
    assert headers["X-Callback-Timestamp"]


async def test_callback_failure_is_scheduled_then_becomes_terminal() -> None:
    sender = RecordingSender([500, 500])
    dispatcher = CallbackDispatcher(sender, max_attempts=2)
    delivery = CallbackDelivery(
        id=uuid4(),
        event_id=uuid4(),
        payment_id=uuid4(),
        callback_url="https://merchant.example/callback",
        payload={"id": "pay_123", "status": "paid"},
        next_attempt_at=datetime.now(UTC),
    )

    first_attempt_at = delivery.next_attempt_at
    await dispatcher.deliver(delivery, secret="secret")
    assert delivery.status is DeliveryStatus.PENDING
    assert delivery.next_attempt_at > first_attempt_at

    await dispatcher.deliver(delivery, secret="secret")
    assert delivery.status is DeliveryStatus.FAILED
    assert delivery.attempts == 2
