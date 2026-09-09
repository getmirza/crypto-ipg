from __future__ import annotations

import json
from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any, Protocol
from uuid import UUID

from app.domain.callback import callback_signature, retry_delay


class DeliveryStatus(StrEnum):
    PENDING = "PENDING"
    DELIVERED = "DELIVERED"
    FAILED = "FAILED"


@dataclass(slots=True)
class CallbackDelivery:
    id: UUID
    event_id: UUID
    payment_id: UUID
    callback_url: str
    payload: dict[str, Any]
    next_attempt_at: datetime
    status: DeliveryStatus = DeliveryStatus.PENDING
    attempts: int = 0
    last_status_code: int | None = None
    last_error: str | None = None
    delivered_at: datetime | None = None
    created_at: datetime = field(default_factory=lambda: datetime.now(UTC))


class CallbackSender(Protocol):
    async def post(self, url: str, body: bytes, headers: dict[str, str]) -> int: ...


class CallbackDispatcher:
    def __init__(self, sender: CallbackSender, *, max_attempts: int = 8) -> None:
        self.sender = sender
        self.max_attempts = max_attempts

    async def deliver(
        self,
        delivery: CallbackDelivery,
        *,
        secret: str,
        now: datetime | None = None,
    ) -> None:
        if delivery.status is not DeliveryStatus.PENDING:
            return
        current = now or datetime.now(UTC)
        body = json.dumps(
            delivery.payload, sort_keys=True, separators=(",", ":")
        ).encode()
        headers = {
            "Content-Type": "application/json",
            "X-Callback-Request-ID": str(delivery.id),
            "X-Callback-Timestamp": str(int(current.timestamp())),
            "X-Callback-Signature": callback_signature(secret, current, body),
        }
        delivery.attempts += 1
        try:
            status_code = await self.sender.post(delivery.callback_url, body, headers)
            delivery.last_status_code = status_code
            if 200 <= status_code < 300:
                delivery.status = DeliveryStatus.DELIVERED
                delivery.delivered_at = current
                delivery.last_error = None
                return
            delivery.last_error = f"HTTP {status_code}"
        except Exception as exc:
            delivery.last_error = str(exc)
        if delivery.attempts >= self.max_attempts:
            delivery.status = DeliveryStatus.FAILED
            return
        delivery.next_attempt_at = current + retry_delay(delivery.attempts)

