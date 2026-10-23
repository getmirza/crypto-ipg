from datetime import UTC, datetime, timedelta
from decimal import Decimal
from uuid import uuid4

import pytest
from app.domain.payment import (
    BlockchainTransaction,
    InvalidPaymentTransition,
    Network,
    PaymentIntent,
    PaymentStatus,
)


def payment() -> PaymentIntent:
    now = datetime.now(UTC)
    return PaymentIntent.create(
        payment_id=uuid4(),
        merchant_id=uuid4(),
        idempotency_key="order-42",
        amount=Decimal("100"),
        currency="USDT",
        network=Network.TRON,
        wallet_address="TTarget",
        callback_url="https://merchant.example/callback",
        now=now,
        expires_at=now + timedelta(minutes=30),
    )


def transaction(confirmations: int = 0, amount: str = "100") -> BlockchainTransaction:
    return BlockchainTransaction(
        id=uuid4(),
        tx_hash="abc123",
        network=Network.TRON,
        from_address="TSender",
        to_address="TTarget",
        amount=Decimal(amount),
        currency="USDT",
        confirmations=confirmations,
        block_number=10,
        observed_at=datetime.now(UTC),
    )


def test_creation_moves_to_waiting_and_audits_both_states() -> None:
    subject = payment()

    assert subject.status is PaymentStatus.WAITING_PAYMENT
    assert [event.to_status for event in subject.transitions] == [
        PaymentStatus.CREATED,
        PaymentStatus.WAITING_PAYMENT,
    ]


def test_matching_transaction_moves_to_confirming() -> None:
    subject = payment()

    subject.detect_transaction(transaction(), required_confirmations=20)

    assert subject.status is PaymentStatus.CONFIRMING
    assert subject.transaction is not None
    assert [event.to_status for event in subject.transitions[-2:]] == [
        PaymentStatus.PAYMENT_DETECTED,
        PaymentStatus.CONFIRMING,
    ]


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("to_address", "TOther"),
        ("amount", Decimal("99.99")),
        ("currency", "USDC"),
        ("network", Network.ETHEREUM),
    ],
)
def test_mismatched_transaction_is_rejected(field: str, value: object) -> None:
    subject = payment()
    tx = transaction()
    object.__setattr__(tx, field, value)

    with pytest.raises(ValueError, match="does not match"):
        subject.detect_transaction(tx, required_confirmations=20)


def test_confirmation_threshold_marks_payment_paid_once() -> None:
    subject = payment()
    subject.detect_transaction(transaction(), required_confirmations=20)

    became_paid = subject.update_confirmations(20, required_confirmations=20)

    assert became_paid is True
    assert subject.status is PaymentStatus.PAID
    assert subject.update_confirmations(21, required_confirmations=20) is False
    assert len([e for e in subject.transitions if e.to_status is PaymentStatus.PAID]) == 1


def test_expired_payment_cannot_accept_a_transaction() -> None:
    subject = payment()
    subject.expire(datetime.now(UTC) + timedelta(hours=1))

    with pytest.raises(InvalidPaymentTransition):
        subject.detect_transaction(transaction(), required_confirmations=20)


def test_lower_confirmation_reading_is_ignored_not_an_error() -> None:
    subject = payment()
    subject.detect_transaction(transaction(confirmations=10), required_confirmations=20)

    assert subject.update_confirmations(4, required_confirmations=20) is False
    assert subject.transaction is not None
    assert subject.transaction.confirmations == 10
    assert subject.status is PaymentStatus.CONFIRMING
    assert subject.update_confirmations(20, required_confirmations=20) is True
    assert subject.status is PaymentStatus.PAID
