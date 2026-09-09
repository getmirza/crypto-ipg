from datetime import UTC, datetime
from decimal import Decimal
from uuid import uuid4

from app.application.callbacks import CallbackDelivery, CallbackDispatcher
from app.application.payments import CreatePaymentCommand, PaymentService
from app.domain.payment import BlockchainTransaction, Network
from app.infrastructure.memory import (
    InMemoryEventPublisher,
    InMemoryPaymentRepository,
    StaticProvider,
)


class SuccessfulMerchant:
    def __init__(self) -> None:
        self.payloads: list[bytes] = []

    async def post(self, url: str, body: bytes, headers: dict[str, str]) -> int:
        self.payloads.append(body)
        return 204


async def test_create_detect_confirm_and_callback() -> None:
    repository = InMemoryPaymentRepository()
    events = InMemoryEventPublisher()
    service = PaymentService(
        repository=repository,
        providers={Network.TRON: StaticProvider(Network.TRON, confirmations=20)},
        events=events,
        payment_base_url="https://gateway.example/pay",
    )
    payment = await service.create(
        CreatePaymentCommand(
            merchant_id=uuid4(),
            idempotency_key="merchant-order-9",
            amount=Decimal("100"),
            currency="USDT",
            network=Network.TRON,
            callback_url="https://merchant.example/callback",
        )
    )
    await service.observe_transaction(
        BlockchainTransaction(
            id=uuid4(),
            tx_hash="confirmed-tx",
            network=Network.TRON,
            from_address="sender",
            to_address=payment.wallet_address,
            amount=Decimal("100"),
            currency="USDT",
            confirmations=20,
            block_number=42,
            observed_at=datetime.now(UTC),
        )
    )
    paid_event = next(event for event in events.items if event.event_type == "payment.paid")
    merchant = SuccessfulMerchant()
    delivery = CallbackDelivery(
        id=uuid4(),
        event_id=paid_event.id,
        payment_id=payment.id,
        callback_url=payment.callback_url,
        payload=paid_event.payload,
        next_attempt_at=datetime.now(UTC),
    )

    await CallbackDispatcher(merchant).deliver(delivery, secret="merchant-secret")

    assert delivery.delivered_at is not None
    assert len(merchant.payloads) == 1
