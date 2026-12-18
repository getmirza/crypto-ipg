from datetime import UTC, datetime, timedelta
from decimal import Decimal
from uuid import uuid4

from app.application.ports import ApplicationEvent
from app.domain.payment import Network, PaymentIntent, PaymentStatus
from app.infrastructure.mongodb import (
    AddressCounterDocument,
    CallbackDeliveryDocument,
    ChainCursorDocument,
    MerchantDocument,
    MongoOutboxPublisher,
    MongoPaymentRepository,
    OutboxDocument,
    PaymentDocument,
    WalletAddressDocument,
)
from beanie import init_beanie
from mongomock_motor import AsyncMongoMockClient


async def test_payment_and_outbox_persist_with_fastapi_mongo_base_models() -> None:
    client = AsyncMongoMockClient()
    database = client.crypto_ipg_test
    original_list_collection_names = database.list_collection_names

    async def compatible_list_collection_names(**kwargs: object) -> list[str]:
        kwargs.pop("authorizedCollections", None)
        kwargs.pop("nameOnly", None)
        return await original_list_collection_names()

    database.list_collection_names = compatible_list_collection_names
    await init_beanie(
        database=database,
        document_models=[
            MerchantDocument,
            PaymentDocument,
            OutboxDocument,
            CallbackDeliveryDocument,
            WalletAddressDocument,
            AddressCounterDocument,
            ChainCursorDocument,
        ],
        skip_indexes=True,
    )
    now = datetime.now(UTC)
    payment = PaymentIntent.create(
        payment_id=uuid4(),
        merchant_id=uuid4(),
        idempotency_key="mongo-order-1",
        amount=Decimal("15.25"),
        currency="USDT",
        network=Network.TRON,
        wallet_address="TMongoTarget",
        callback_url="https://merchant.example/callback",
        now=now,
        expires_at=now + timedelta(minutes=30),
    )
    repository = MongoPaymentRepository()

    await repository.save(payment)
    restored = await repository.get(payment.id)
    event = ApplicationEvent(
        id=uuid4(),
        aggregate_id=payment.id,
        event_type="payment.created",
        payload={"payment_id": str(payment.id)},
        occurred_at=now,
    )
    await MongoOutboxPublisher().publish(event)
    await MongoOutboxPublisher().publish(event)

    assert restored is not None
    assert restored.status is PaymentStatus.WAITING_PAYMENT
    assert restored.wallet_address == "TMongoTarget"
    assert len(restored.transitions) == 2
    assert await OutboxDocument.find().count() == 1


async def _init_mongomock() -> None:
    client = AsyncMongoMockClient()
    database = client.crypto_ipg_expiry_test
    original_list_collection_names = database.list_collection_names

    async def compatible_list_collection_names(**kwargs: object) -> list[str]:
        kwargs.pop("authorizedCollections", None)
        kwargs.pop("nameOnly", None)
        return await original_list_collection_names()

    database.list_collection_names = compatible_list_collection_names
    await init_beanie(
        database=database,
        document_models=[PaymentDocument, OutboxDocument],
        skip_indexes=True,
    )


def _intent(network: Network, address: str, *, created: datetime) -> PaymentIntent:
    return PaymentIntent.create(
        payment_id=uuid4(),
        merchant_id=uuid4(),
        idempotency_key=str(uuid4()),
        amount=Decimal(1),
        currency="USDT",
        network=network,
        wallet_address=address,
        callback_url="https://merchant.example/callback",
        now=created,
        expires_at=created + timedelta(minutes=30),
    )


async def test_mongo_repository_finds_expirable_and_target_payments() -> None:
    await _init_mongomock()
    repository = MongoPaymentRepository()
    now = datetime.now(UTC).replace(microsecond=0)
    old_tron = _intent(Network.TRON, "TOldTarget", created=now - timedelta(hours=2))
    old_bsc = _intent(Network.BSC, "0xOldTarget", created=now - timedelta(hours=1))
    fresh_tron = _intent(Network.TRON, "TFreshTarget", created=now)
    expired = _intent(Network.TRON, "TExpiredTarget", created=now - timedelta(hours=3))
    expired.expire(now)
    for payment in (old_tron, old_bsc, fresh_tron, expired):
        await repository.save(payment)

    every_network = await repository.find_expirable(now)
    only_tron = await repository.find_expirable(now, network=Network.TRON)
    limited = await repository.find_expirable(now, limit=1)

    assert [p.id for p in every_network] == [old_tron.id, old_bsc.id]
    assert [p.id for p in only_tron] == [old_tron.id]
    assert [p.id for p in limited] == [old_tron.id]

    by_target = await repository.find_by_target(Network.TRON, "texpiredtarget")
    assert by_target is not None
    assert by_target.id == expired.id
    assert by_target.status is PaymentStatus.EXPIRED
    assert await repository.find_waiting_by_target(Network.TRON, "TExpiredTarget") is None
    assert await repository.find_by_target(Network.BSC, "TExpiredTarget") is None


async def test_known_targets_match_checksummed_addresses_in_one_query() -> None:
    # Stored EVM targets are checksummed; node answers are lower case.
    await _init_mongomock()
    now = datetime.now(UTC)
    repository = MongoPaymentRepository()
    checksummed = "0xAbCdEf0123456789aBcDeF0123456789AbCdEf01"
    await repository.save(_intent(Network.BSC, checksummed, created=now))
    await repository.save(_intent(Network.ETHEREUM, "0x" + "1" * 40, created=now))

    known = await repository.find_known_targets(
        Network.BSC, {checksummed.lower(), "0x" + "1" * 40, "0x" + "2" * 40}
    )

    assert known == {checksummed.lower()}
    assert await repository.find_known_targets(Network.BSC, set()) == set()
