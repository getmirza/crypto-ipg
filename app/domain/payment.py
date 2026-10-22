from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from decimal import Decimal
from enum import StrEnum
from typing import Any
from uuid import UUID


class Network(StrEnum):
    ETHEREUM = "ETHEREUM"
    BSC = "BSC"
    POLYGON = "POLYGON"
    TRON = "TRON"


class PaymentStatus(StrEnum):
    CREATED = "CREATED"
    WAITING_PAYMENT = "WAITING_PAYMENT"
    PAYMENT_DETECTED = "PAYMENT_DETECTED"
    CONFIRMING = "CONFIRMING"
    PAID = "PAID"
    EXPIRED = "EXPIRED"
    FAILED = "FAILED"


class InvalidPaymentTransition(ValueError):
    pass


@dataclass(frozen=True, slots=True)
class BlockchainTransaction:
    id: UUID
    tx_hash: str
    network: Network
    from_address: str
    to_address: str
    amount: Decimal
    currency: str
    confirmations: int
    block_number: int | None
    observed_at: datetime

    def __post_init__(self) -> None:
        if self.amount <= 0:
            raise ValueError("transaction amount must be positive")
        if self.confirmations < 0:
            raise ValueError("confirmations cannot be negative")


@dataclass(frozen=True, slots=True)
class StateTransition:
    from_status: PaymentStatus | None
    to_status: PaymentStatus
    reason: str
    occurred_at: datetime
    metadata: dict[str, Any] = field(default_factory=dict)


@dataclass(slots=True)
class PaymentIntent:
    id: UUID
    merchant_id: UUID
    idempotency_key: str
    amount: Decimal
    currency: str
    network: Network
    wallet_address: str
    callback_url: str
    status: PaymentStatus
    expires_at: datetime
    created_at: datetime
    updated_at: datetime
    transaction: BlockchainTransaction | None = None
    transitions: list[StateTransition] = field(default_factory=list)

    @classmethod
    def create(
        cls,
        *,
        payment_id: UUID,
        merchant_id: UUID,
        idempotency_key: str,
        amount: Decimal,
        currency: str,
        network: Network,
        wallet_address: str,
        callback_url: str,
        now: datetime,
        expires_at: datetime,
    ) -> PaymentIntent:
        if amount <= 0:
            raise ValueError("amount must be positive")
        if expires_at <= now:
            raise ValueError("expiry must be in the future")
        if not wallet_address:
            raise ValueError("wallet address is required")
        payment = cls(
            id=payment_id,
            merchant_id=merchant_id,
            idempotency_key=idempotency_key,
            amount=amount,
            currency=currency.upper(),
            network=network,
            wallet_address=wallet_address,
            callback_url=callback_url,
            status=PaymentStatus.CREATED,
            expires_at=expires_at,
            created_at=now,
            updated_at=now,
        )
        payment.transitions.append(
            StateTransition(None, PaymentStatus.CREATED, "payment_created", now)
        )
        payment._transition(PaymentStatus.WAITING_PAYMENT, "payment_target_created", now)
        return payment

    def detect_transaction(
        self, transaction: BlockchainTransaction, *, required_confirmations: int
    ) -> None:
        if self.status is not PaymentStatus.WAITING_PAYMENT:
            raise InvalidPaymentTransition(f"cannot detect payment in {self.status}")
        checks = (
            transaction.network is self.network,
            transaction.to_address.lower() == self.wallet_address.lower(),
            transaction.amount == self.amount,
            transaction.currency.upper() == self.currency,
        )
        if not all(checks):
            raise ValueError("transaction does not match payment")
        self.transaction = transaction
        self._transition(
            PaymentStatus.PAYMENT_DETECTED,
            "matching_transaction_detected",
            transaction.observed_at,
            {"tx_hash": transaction.tx_hash},
        )
        if transaction.confirmations >= required_confirmations:
            self._transition(
                PaymentStatus.PAID,
                "confirmation_threshold_reached",
                transaction.observed_at,
                {"confirmations": transaction.confirmations},
            )
        else:
            self._transition(
                PaymentStatus.CONFIRMING,
                "awaiting_confirmations",
                transaction.observed_at,
                {"confirmations": transaction.confirmations},
            )

    def update_confirmations(
        self, confirmations: int, *, required_confirmations: int, now: datetime | None = None
    ) -> bool:
        if self.status is PaymentStatus.PAID:
            return False
        if self.status is not PaymentStatus.CONFIRMING or self.transaction is None:
            raise InvalidPaymentTransition(f"cannot confirm payment in {self.status}")
        if confirmations < 0:
            raise ValueError("confirmations cannot be negative")
        if confirmations < self.transaction.confirmations:
            # Load-balanced RPC backends disagree on the head; a lower reading
            # is stale data, not a state change. Keep the highest one seen.
            return False
        object.__setattr__(self.transaction, "confirmations", confirmations)
        at = now or self.transaction.observed_at
        self.updated_at = at
        if confirmations < required_confirmations:
            return False
        self._transition(
            PaymentStatus.PAID,
            "confirmation_threshold_reached",
            at,
            {"confirmations": confirmations},
        )
        return True

    def expire(self, now: datetime) -> bool:
        if self.status not in {PaymentStatus.CREATED, PaymentStatus.WAITING_PAYMENT}:
            return False
        if now < self.expires_at:
            return False
        self._transition(PaymentStatus.EXPIRED, "payment_expired", now)
        return True

    def fail(self, reason: str, now: datetime) -> None:
        if self.status in {PaymentStatus.PAID, PaymentStatus.EXPIRED, PaymentStatus.FAILED}:
            raise InvalidPaymentTransition(f"cannot fail payment in {self.status}")
        self._transition(PaymentStatus.FAILED, reason, now)

    def _transition(
        self,
        to_status: PaymentStatus,
        reason: str,
        occurred_at: datetime,
        metadata: dict[str, Any] | None = None,
    ) -> None:
        previous = self.status
        self.status = to_status
        self.updated_at = occurred_at
        self.transitions.append(
            StateTransition(previous, to_status, reason, occurred_at, metadata or {})
        )

