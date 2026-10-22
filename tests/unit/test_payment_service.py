from datetime import UTC, datetime, timedelta
from decimal import Decimal
from uuid import UUID, uuid4

import pytest
from app.application.payments import (
    CreatePaymentCommand,
    PaymentNotFound,
    PaymentService,
    TransferRejected,
)
from app.domain.payment import BlockchainTransaction, Network, PaymentIntent, PaymentStatus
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


async def _waiting_payment(service: PaymentService, amount: str = "10") -> PaymentIntent:
    return await service.create(
        CreatePaymentCommand(
            merchant_id=uuid4(),
            idempotency_key=str(uuid4()),
            amount=Decimal(amount),
            currency="USDT",
            network=Network.TRON,
            callback_url="https://merchant.example/callback",
        )
    )


def _transfer(to_address: str, amount: str, tx_hash: str = "tx-in") -> BlockchainTransaction:
    return BlockchainTransaction(
        id=uuid4(),
        tx_hash=tx_hash,
        network=Network.TRON,
        from_address="sender",
        to_address=to_address,
        amount=Decimal(amount),
        currency="USDT",
        confirmations=0,
        block_number=7,
        observed_at=datetime.now(UTC),
    )


@pytest.mark.parametrize(("amount", "reason"), [("9.99", "underpaid"), ("10.01", "overpaid")])
async def test_mismatched_transfer_is_recorded_once_and_payment_stays_open(
    service: PaymentService,
    repository: InMemoryPaymentRepository,
    events: InMemoryEventPublisher,
    amount: str,
    reason: str,
) -> None:
    created = await _waiting_payment(service)
    transfer = _transfer(created.wallet_address, amount)

    for _ in range(2):  # a rescan of the same range must not duplicate it
        with pytest.raises(TransferRejected) as raised:
            await service.observe_transaction(transfer)
        assert raised.value.reason == reason

    rejected = [e for e in events.items if e.event_type == "payment.transfer_rejected"]
    assert len(rejected) == 1
    assert rejected[0].aggregate_id == created.id
    assert rejected[0].payload["expected_amount"] == "10"
    assert rejected[0].payload["amount"] == amount
    assert repository.items[created.id].status is PaymentStatus.WAITING_PAYMENT


async def test_transfer_to_an_expired_payment_is_recorded_not_matched(
    service: PaymentService,
    repository: InMemoryPaymentRepository,
    events: InMemoryEventPublisher,
) -> None:
    created = await _waiting_payment(service)
    assert await service.expire(now=created.expires_at) == 1

    with pytest.raises(TransferRejected, match="payment is EXPIRED"):
        await service.observe_transaction(_transfer(created.wallet_address, "10"))

    assert repository.items[created.id].status is PaymentStatus.EXPIRED
    rejected = [e for e in events.items if e.event_type == "payment.transfer_rejected"]
    assert [e.payload["reason"] for e in rejected] == ["payment_not_waiting"]


async def test_expire_only_touches_overdue_unpaid_payments(
    service: PaymentService, repository: InMemoryPaymentRepository
) -> None:
    overdue = await _waiting_payment(service)
    paid = await _waiting_payment(service, amount="5")
    await service.observe_transaction(_transfer(paid.wallet_address, "5", tx_hash="tx-paid"))

    assert await service.expire(now=overdue.expires_at - timedelta(seconds=1)) == 0
    assert await service.expire(now=overdue.expires_at + timedelta(seconds=1)) == 1

    assert repository.items[overdue.id].status is PaymentStatus.EXPIRED
    assert repository.items[paid.id].status is PaymentStatus.CONFIRMING


async def test_lower_confirmation_reading_is_ignored_without_an_event(
    service: PaymentService, events: InMemoryEventPublisher
) -> None:
    created = await _waiting_payment(service)
    detected = _transfer(created.wallet_address, "10", tx_hash="tx-conf")
    object.__setattr__(detected, "confirmations", 9)
    await service.observe_transaction(detected)
    before = len(events.items)

    payment = await service.update_confirmations(Network.TRON, "tx-conf", 3)

    assert payment.transaction is not None
    assert payment.transaction.confirmations == 9
    assert len(events.items) == before
