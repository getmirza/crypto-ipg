import logging
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from uuid import NAMESPACE_URL, UUID, uuid4, uuid5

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


async def test_second_deposit_in_a_batch_transaction_is_recorded_not_dropped(
    service: PaymentService,
    repository: InMemoryPaymentRepository,
    events: InMemoryEventPublisher,
) -> None:
    # One exchange withdrawal transaction paying two of our deposit addresses.
    first = await _waiting_payment(service)
    second = await _waiting_payment(service, amount="5")
    to_first = _transfer(first.wallet_address, "10", tx_hash="tx-batch")
    to_second = _transfer(second.wallet_address, "5", tx_hash="tx-batch")

    await service.observe_transaction(to_first)
    with pytest.raises(TransferRejected) as raised:
        await service.observe_transaction(to_second)

    assert raised.value.reason == "shared_transaction"
    assert str(first.id) in raised.value.detail
    assert repository.items[first.id].status is PaymentStatus.CONFIRMING
    assert repository.items[second.id].status is PaymentStatus.WAITING_PAYMENT
    rejected = [e for e in events.items if e.event_type == "payment.transfer_rejected"]
    assert [(e.aggregate_id, e.payload["reason"]) for e in rejected] == [
        (second.id, "shared_transaction")
    ]
    # A rescan of the matched transfer is still a plain duplicate.
    before = len(events.items)
    assert (await service.observe_transaction(to_first)).id == first.id
    assert len(events.items) == before


async def test_other_transfers_in_a_matched_transaction_are_not_counted_as_ours(
    service: PaymentService,
) -> None:
    paid = await _waiting_payment(service)
    await service.observe_transaction(_transfer(paid.wallet_address, "10", tx_hash="tx-b"))

    with pytest.raises(PaymentNotFound):
        await service.observe_transaction(_transfer("someone-else", "3", tx_hash="tx-b"))


async def test_two_transfers_of_one_transaction_are_recorded_separately(
    service: PaymentService, events: InMemoryEventPublisher
) -> None:
    created = await _waiting_payment(service)
    # The gateways derive the id from (network, tx_hash, currency) only.
    shared_id = uuid5(NAMESPACE_URL, "TRON:tx-split:USDT")
    parts = [
        BlockchainTransaction(
            id=shared_id,
            tx_hash="tx-split",
            network=Network.TRON,
            from_address="sender",
            to_address=created.wallet_address,
            amount=Decimal(amount),
            currency="USDT",
            confirmations=0,
            block_number=7,
            observed_at=datetime.now(UTC),
        )
        for amount in ("4", "5")
    ]

    for part in parts:
        with pytest.raises(TransferRejected, match="underpaid"):
            await service.observe_transaction(part)

    rejected = [e for e in events.items if e.event_type == "payment.transfer_rejected"]
    assert sorted(e.payload["amount"] for e in rejected) == ["4", "5"]


async def test_lower_confirmation_reading_escalates_when_it_persists(
    repository: InMemoryPaymentRepository,
    events: InMemoryEventPublisher,
    caplog: pytest.LogCaptureFixture,
) -> None:
    now = datetime(2026, 10, 22, 12, 0, tzinfo=UTC)
    service = PaymentService(
        repository=repository,
        providers={Network.TRON: StaticProvider(Network.TRON, confirmations=20)},
        events=events,
        payment_base_url="https://gateway.example/pay",
        confirmation_regression_alert=timedelta(minutes=10),
        clock=lambda: now,
    )
    created = await _waiting_payment(service)
    detected = _transfer(created.wallet_address, "10", tx_hash="tx-gone")
    object.__setattr__(detected, "confirmations", 9)
    await service.observe_transaction(detected)

    def errors() -> list[str]:
        return [r.getMessage() for r in caplog.records if r.levelno == logging.ERROR]

    with caplog.at_level(logging.INFO):
        await service.update_confirmations(Network.TRON, "tx-gone", 0)
        now += timedelta(minutes=9)
        await service.update_confirmations(Network.TRON, "tx-gone", 0)
        assert errors() == []

        now += timedelta(minutes=1)
        await service.update_confirmations(Network.TRON, "tx-gone", 0)
        assert len(errors()) == 1
        assert "tx-gone" in errors()[0] and "dropped or reorged out" in errors()[0]

        now += timedelta(minutes=5)  # repeated at most once per period
        await service.update_confirmations(Network.TRON, "tx-gone", 0)
        assert len(errors()) == 1

        # A normal reading clears it; a new lower reading starts over.
        await service.update_confirmations(Network.TRON, "tx-gone", 10)
        now += timedelta(minutes=1)
        await service.update_confirmations(Network.TRON, "tx-gone", 2)
        assert len(errors()) == 1

    payment = repository.items[created.id]
    assert payment.status is PaymentStatus.CONFIRMING
    assert payment.transaction is not None
    assert payment.transaction.confirmations == 10
