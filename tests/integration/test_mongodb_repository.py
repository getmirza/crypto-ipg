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
