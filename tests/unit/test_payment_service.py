from datetime import UTC, datetime
from decimal import Decimal
from uuid import UUID, uuid4

import pytest
from app.application.payments import (
    CreatePaymentCommand,
    PaymentNotFound,
    PaymentService,
)
from app.domain.payment import BlockchainTransaction, Network, PaymentStatus
from app.infrastructure.memory import (
    InMemoryEventPublisher,
    InMemoryPaymentRepository,
    StaticProvider,
)


@pytest.fixture
def repository() -> InMemoryPaymentRepository:
    return InMemoryPaymentRepository()


@pytest.fixture
def events() -> InMemoryEventPublisher:
    return InMemoryEventPublisher()


@pytest.fixture
def service(
    repository: InMemoryPaymentRepository, events: InMemoryEventPublisher
) -> PaymentService:
    return PaymentService(
        repository=repository,
        providers={Network.TRON: StaticProvider(Network.TRON, confirmations=20)},
        events=events,
        payment_base_url="https://gateway.example/pay",
    )


async def test_create_payment_is_idempotent_per_merchant(
    service: PaymentService, repository: InMemoryPaymentRepository
) -> None:
    merchant_id = uuid4()
    command = CreatePaymentCommand(
        merchant_id=merchant_id,
        idempotency_key="order-1",
        amount=Decimal("12.50"),
        currency="USDT",
        network=Network.TRON,
        callback_url="https://merchant.example/callback",
    )

    first = await service.create(command)
    second = await service.create(command)

    assert first.id == second.id
    assert first.wallet_address == second.wallet_address
    assert len(repository.items) == 1


async def test_reusing_key_with_different_request_is_rejected(service: PaymentService) -> None:
    merchant_id = uuid4()
    base = CreatePaymentCommand(
        merchant_id=merchant_id,
        idempotency_key="order-1",
        amount=Decimal("10"),
        currency="USDT",
        network=Network.TRON,
        callback_url="https://merchant.example/callback",
    )
    await service.create(base)

    with pytest.raises(ValueError, match="idempotency"):
        await service.create(
            CreatePaymentCommand(
                merchant_id=merchant_id,
                idempotency_key="order-1",
                amount=Decimal("11"),
                currency="USDT",
                network=Network.TRON,
                callback_url=base.callback_url,
            )
        )


async def test_observation_then_confirmation_emits_paid_once(
    service: PaymentService, events: InMemoryEventPublisher
) -> None:
    merchant_id = uuid4()
    created = await service.create(
        CreatePaymentCommand(
            merchant_id=merchant_id,
            idempotency_key="order-2",
            amount=Decimal("10"),
            currency="USDT",
            network=Network.TRON,
            callback_url="https://merchant.example/callback",
        )
    )
    tx = BlockchainTransaction(
        id=uuid4(),
        tx_hash="tx-1",
        network=Network.TRON,
        from_address="sender",
        to_address=created.wallet_address,
        amount=Decimal("10"),
        currency="USDT",
        confirmations=0,
        block_number=1,
        observed_at=datetime.now(UTC),
    )

    await service.observe_transaction(tx)
    assert (await service.get(created.id, merchant_id)).status is PaymentStatus.CONFIRMING
    await service.update_confirmations(Network.TRON, "tx-1", 20)
    await service.update_confirmations(Network.TRON, "tx-1", 21)

    paid = [event for event in events.items if event.event_type == "payment.paid"]
    assert len(paid) == 1
    assert paid[0].payload["tx_hash"] == "tx-1"


async def test_merchant_cannot_read_another_merchants_payment(service: PaymentService) -> None:
    with pytest.raises(PaymentNotFound):
        await service.get(UUID(int=1), UUID(int=2))
