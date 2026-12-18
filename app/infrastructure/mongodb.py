from __future__ import annotations

import asyncio
import re
from collections.abc import Collection
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any, ClassVar
from uuid import UUID

from fastapi_mongo_base.models import BaseEntity
from pydantic import BaseModel, Field
from pymongo import ASCENDING, IndexModel, ReturnDocument
from pymongo.errors import DuplicateKeyError

from app.application.ports import ApplicationEvent
from app.domain.payment import (
    BlockchainTransaction,
    Network,
    PaymentIntent,
    PaymentStatus,
    StateTransition,
)
from app.infrastructure.wallets import HDAddressDeriver, SeedSource


class TransactionDocument(BaseModel):
    id: UUID
    tx_hash: str
    network: Network
    from_address: str
    to_address: str
    amount: str
    currency: str
    confirmations: int = Field(ge=0)
    block_number: int | None
    observed_at: datetime


class TransitionDocument(BaseModel):
    from_status: PaymentStatus | None = None
    to_status: PaymentStatus
    reason: str
    metadata: dict[str, Any] = Field(default_factory=dict)
    occurred_at: datetime


class MerchantDocument(BaseEntity):
    name: str
    api_key_hash: str
    callback_secret_ciphertext: str
    active: bool = True

    class Settings(BaseEntity.Settings):
        __abstract__ = False
        name = "merchants"
        indexes: ClassVar[list[IndexModel]] = [
            *BaseEntity.Settings.indexes,
            IndexModel([("api_key_hash", ASCENDING)], unique=True),
        ]


class PaymentDocument(BaseEntity):
    merchant_id: UUID
    idempotency_key: str
    amount: str
    currency: str
    network: Network
    wallet_address: str
    status: PaymentStatus
    callback_url: str
    expires_at: datetime
    transaction: TransactionDocument | None = None
    transitions: list[TransitionDocument] = Field(default_factory=list)

    class Settings(BaseEntity.Settings):
        __abstract__ = False
        name = "payment_intents"
        indexes: ClassVar[list[IndexModel]] = [
            *BaseEntity.Settings.indexes,
            IndexModel(
                [("merchant_id", ASCENDING), ("idempotency_key", ASCENDING)],
                unique=True,
            ),
            IndexModel(
                [("network", ASCENDING), ("wallet_address", ASCENDING)],
                unique=True,
            ),
            IndexModel([("merchant_id", ASCENDING), ("created_at", ASCENDING)]),
            IndexModel([("status", ASCENDING), ("expires_at", ASCENDING)]),
            IndexModel(
                [
                    ("transaction.network", ASCENDING),
                    ("transaction.tx_hash", ASCENDING),
                ],
                unique=True,
                sparse=True,
            ),
        ]


class OutboxDocument(BaseEntity):
    aggregate_type: str = "payment"
    aggregate_id: UUID
    event_type: str
    payload: dict[str, Any]
    published_at: datetime | None = None
    attempts: int = 0
    next_attempt_at: datetime
    last_error: str | None = None

    class Settings(BaseEntity.Settings):
        __abstract__ = False
        name = "outbox_events"
        indexes: ClassVar[list[IndexModel]] = [
            *BaseEntity.Settings.indexes,
            IndexModel([("published_at", ASCENDING), ("next_attempt_at", ASCENDING)]),
        ]


class CallbackDeliveryDocument(BaseEntity):
    payment_id: UUID
    event_id: UUID
    callback_url: str
    payload: dict[str, Any]
    status: str
    attempts: int = 0
    next_attempt_at: datetime
    last_status_code: int | None = None
    last_error: str | None = None
    delivered_at: datetime | None = None

    class Settings(BaseEntity.Settings):
        __abstract__ = False
        name = "callback_deliveries"
        indexes: ClassVar[list[IndexModel]] = [
            *BaseEntity.Settings.indexes,
            IndexModel([("event_id", ASCENDING)], unique=True),
            IndexModel([("status", ASCENDING), ("next_attempt_at", ASCENDING)]),
        ]


class WalletAddressDocument(BaseEntity):
    payment_id: UUID
    network: Network
    derivation_index: int = Field(ge=0)
    address: str

    class Settings(BaseEntity.Settings):
        __abstract__ = False
        name = "wallet_addresses"
        indexes: ClassVar[list[IndexModel]] = [
            *BaseEntity.Settings.indexes,
            IndexModel(
                [("payment_id", ASCENDING), ("network", ASCENDING)], unique=True
            ),
            IndexModel([("network", ASCENDING), ("address", ASCENDING)], unique=True),
        ]


class AddressCounterDocument(BaseEntity):
    network: Network
    next_index: int = 0

    class Settings(BaseEntity.Settings):
        __abstract__ = False
        name = "wallet_address_counters"
        indexes: ClassVar[list[IndexModel]] = [
            *BaseEntity.Settings.indexes,
            IndexModel([("network", ASCENDING)], unique=True),
        ]


class ChainCursorDocument(BaseEntity):
    network: Network
    block_number: int = Field(ge=0)

    class Settings(BaseEntity.Settings):
        __abstract__ = False
        name = "chain_cursors"
        indexes: ClassVar[list[IndexModel]] = [
            *BaseEntity.Settings.indexes,
            IndexModel([("network", ASCENDING)], unique=True),
        ]


class MongoHDAddressAllocator:
    def __init__(self, seed_source: SeedSource) -> None:
        self.seed_source = seed_source
        self._deriver: HDAddressDeriver | None = None
        self._lock = asyncio.Lock()

    async def allocate(self, network: Network, payment_id: UUID) -> str:
        existing = await WalletAddressDocument.find_one(
            WalletAddressDocument.payment_id == payment_id,
            WalletAddressDocument.network == network,
        )
        if existing:
            return existing.address
        deriver = await self._get_deriver()
        for _ in range(5):
            index = await self._next_index(network)
            allocation = WalletAddressDocument(
                payment_id=payment_id,
                network=network,
                derivation_index=index,
                address=deriver.derive(network, index),
            )
            try:
                await allocation.insert()
                return allocation.address
            except DuplicateKeyError:
                existing = await WalletAddressDocument.find_one(
                    WalletAddressDocument.payment_id == payment_id,
                    WalletAddressDocument.network == network,
                )
                if existing:
                    return existing.address
        raise RuntimeError("could not allocate a unique wallet address")

    async def _get_deriver(self) -> HDAddressDeriver:
        if self._deriver is None:
            async with self._lock:
                if self._deriver is None:
                    self._deriver = HDAddressDeriver(
                        await self.seed_source.get_mnemonic()
                    )
        return self._deriver

    @staticmethod
    async def _next_index(network: Network) -> int:
        collection = AddressCounterDocument.get_pymongo_collection()
        previous = await collection.find_one_and_update(
            {"network": network.value},
            {
                "$inc": {"next_index": 1},
                "$setOnInsert": {
                    "uid": f"counter-{network.value.lower()}",
                    "created_at": datetime.now(UTC),
                    "updated_at": datetime.now(UTC),
                    "is_deleted": False,
                },
            },
            upsert=True,
            return_document=ReturnDocument.BEFORE,
        )
        return int(previous["next_index"]) if previous else 0


class MongoChainCursorRepository:
    async def get(self, network: Network) -> int | None:
        cursor = await ChainCursorDocument.find_one(
            ChainCursorDocument.network == network
        )
        return cursor.block_number if cursor else None

    async def save(self, network: Network, block_number: int) -> None:
        cursor = await ChainCursorDocument.find_one(
            ChainCursorDocument.network == network
        )
        if cursor is None:
            await ChainCursorDocument(
                uid=f"cursor-{network.value.lower()}",
                network=network,
                block_number=block_number,
            ).insert()
            return
        if block_number > cursor.block_number:
            cursor.block_number = block_number
            await cursor.save()

    async def reset(self, network: Network, block_number: int | None) -> None:
        cursor = await ChainCursorDocument.find_one(
            ChainCursorDocument.network == network
        )
        if block_number is None:
            if cursor is not None:
                await cursor.delete()
            return
        if cursor is None:
            await ChainCursorDocument(
                uid=f"cursor-{network.value.lower()}",
                network=network,
                block_number=block_number,
            ).insert()
            return
        cursor.block_number = block_number
        await cursor.save()


class MongoPaymentRepository:
    async def get(self, payment_id: UUID) -> PaymentIntent | None:
        return self._to_domain(
            await PaymentDocument.find_one(PaymentDocument.uid == str(payment_id))
        )

    async def find_by_idempotency(
        self, merchant_id: UUID, idempotency_key: str
    ) -> PaymentIntent | None:
        return self._to_domain(
            await PaymentDocument.find_one(
                PaymentDocument.merchant_id == merchant_id,
                PaymentDocument.idempotency_key == idempotency_key,
            )
        )

    async def find_waiting_by_target(
        self, network: Network, address: str
    ) -> PaymentIntent | None:
        document = await PaymentDocument.find_one({
            "network": network.value,
            "wallet_address": {"$regex": f"^{re.escape(address)}$", "$options": "i"},
            "status": PaymentStatus.WAITING_PAYMENT.value,
        })
        return self._to_domain(document)

    async def find_by_target(
        self, network: Network, address: str
    ) -> PaymentIntent | None:
        # (network, wallet_address) is unique, so at most one intent matches.
        document = await PaymentDocument.find_one({
            "network": network.value,
            "wallet_address": {"$regex": f"^{re.escape(address)}$", "$options": "i"},
        })
        return self._to_domain(document)

    async def find_known_targets(
        self, network: Network, addresses: Collection[str]
    ) -> set[str]:
        # Stored EVM addresses are checksummed (mixed case) while nodes answer
        # in lower case, so an exact $in would miss them. Reading this
        # network's deposit addresses is covered by the (network,
        # wallet_address) index and costs one round trip per scan, instead of
        # two lookups for every transfer on the chain.
        wanted = {address.lower() for address in addresses}
        if not wanted:
            return set()
        stored = await PaymentDocument.distinct("wallet_address", {"network": network.value})
        return {address.lower() for address in stored} & wanted

    async def find_expirable(
        self, before: datetime, *, network: Network | None = None, limit: int = 100
    ) -> list[PaymentIntent]:
        query: dict[str, Any] = {
            "status": {
                "$in": [
                    PaymentStatus.CREATED.value,
                    PaymentStatus.WAITING_PAYMENT.value,
                ]
            },
            "expires_at": {"$lte": before},
        }
        if network is not None:
            query["network"] = network.value
        documents = (
            await PaymentDocument.find(query)
            .sort("+expires_at")
            .limit(limit)
            .to_list()
        )
        return [
            payment
            for document in documents
            if (payment := self._to_domain(document)) is not None
        ]

    async def find_by_transaction(
        self, network: Network, tx_hash: str
    ) -> PaymentIntent | None:
        return self._to_domain(
            await PaymentDocument.find_one({
                "transaction.network": network.value,
                "transaction.tx_hash": tx_hash,
            })
        )

    async def save(self, payment: PaymentIntent) -> None:
        existing = await PaymentDocument.find_one(
            PaymentDocument.uid == str(payment.id)
        )
        document = self._from_domain(payment)
        if existing is None:
            await document.insert()
            return
        # The original wallet target is authoritative and immutable.
        document.id = existing.id
        document.wallet_address = existing.wallet_address
        await document.replace()

    async def list_confirming(self, network: Network) -> list[PaymentIntent]:
        documents = await PaymentDocument.find(
            PaymentDocument.network == network,
            PaymentDocument.status == PaymentStatus.CONFIRMING,
        ).to_list()
        return [
            payment
            for document in documents
            if (payment := self._to_domain(document)) is not None
        ]

    @staticmethod
    def _from_domain(payment: PaymentIntent) -> PaymentDocument:
        return PaymentDocument(
            uid=str(payment.id),
            created_at=payment.created_at,
            updated_at=payment.updated_at,
            merchant_id=payment.merchant_id,
            idempotency_key=payment.idempotency_key,
            amount=str(payment.amount),
            currency=payment.currency,
            network=payment.network,
            wallet_address=payment.wallet_address,
            status=payment.status,
            callback_url=payment.callback_url,
            expires_at=payment.expires_at,
            transaction=(
                TransactionDocument(
                    id=payment.transaction.id,
                    tx_hash=payment.transaction.tx_hash,
                    network=payment.transaction.network,
                    from_address=payment.transaction.from_address,
                    to_address=payment.transaction.to_address,
                    amount=str(payment.transaction.amount),
                    currency=payment.transaction.currency,
                    confirmations=payment.transaction.confirmations,
                    block_number=payment.transaction.block_number,
                    observed_at=payment.transaction.observed_at,
                )
                if payment.transaction
                else None
            ),
            transitions=[
                TransitionDocument(
                    from_status=transition.from_status,
                    to_status=transition.to_status,
                    reason=transition.reason,
                    occurred_at=transition.occurred_at,
                    metadata=transition.metadata,
                )
                for transition in payment.transitions
            ],
        )

    @staticmethod
    def _to_domain(document: PaymentDocument | None) -> PaymentIntent | None:
        if document is None:
            return None
        transaction = None
        if document.transaction:
            transaction_data = document.transaction.model_dump()
            transaction_data["amount"] = Decimal(document.transaction.amount)
            transaction = BlockchainTransaction(**transaction_data)
        return PaymentIntent(
            id=UUID(document.uid),
            merchant_id=document.merchant_id,
            idempotency_key=document.idempotency_key,
            amount=Decimal(document.amount),
            currency=document.currency,
            network=document.network,
            wallet_address=document.wallet_address,
            callback_url=document.callback_url,
            status=document.status,
            expires_at=document.expires_at,
            created_at=document.created_at,
            updated_at=document.updated_at,
            transaction=transaction,
            transitions=[
                StateTransition(
                    from_status=item.from_status,
                    to_status=item.to_status,
                    reason=item.reason,
                    occurred_at=item.occurred_at,
                    metadata=item.metadata,
                )
                for item in document.transitions
            ],
        )


class MongoOutboxPublisher:
    async def publish(self, event: ApplicationEvent) -> None:
        if await OutboxDocument.find_one(OutboxDocument.uid == str(event.id)):
            return
        await OutboxDocument(
            uid=str(event.id),
            aggregate_id=event.aggregate_id,
            event_type=event.event_type,
            payload=event.payload,
            created_at=event.occurred_at,
            updated_at=event.occurred_at,
            next_attempt_at=event.occurred_at,
        ).insert()
