from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from typing import Any, Protocol
from uuid import UUID

from app.domain.payment import BlockchainTransaction, Network, PaymentIntent


@dataclass(frozen=True, slots=True)
class PaymentTarget:
    address: str
    network: Network


@dataclass(frozen=True, slots=True)
class ApplicationEvent:
    id: UUID
    aggregate_id: UUID
    event_type: str
    payload: dict[str, Any]
    occurred_at: datetime


class BlockchainProvider(Protocol):
    network: Network
    required_confirmations: int

    @property
    def last_scanned_block(self) -> int | None: ...

    async def create_payment_target(self, payment_id: UUID) -> PaymentTarget: ...

    async def scan_transactions(self, after_block: int | None) -> list[BlockchainTransaction]: ...

    async def validate_transaction(self, transaction: BlockchainTransaction) -> bool: ...

    async def get_transaction_status(self, tx_hash: str) -> int: ...

    async def estimate_fee(self, currency: str, amount: Decimal) -> Decimal: ...

    async def latest_block(self) -> int: ...


class PaymentRepository(Protocol):
    async def get(self, payment_id: UUID) -> PaymentIntent | None: ...

    async def find_by_idempotency(
        self, merchant_id: UUID, idempotency_key: str
    ) -> PaymentIntent | None: ...

    async def find_waiting_by_target(
        self, network: Network, address: str
    ) -> PaymentIntent | None: ...

    async def find_by_transaction(self, network: Network, tx_hash: str) -> PaymentIntent | None: ...

    async def save(self, payment: PaymentIntent) -> None: ...

    async def list_confirming(self, network: Network) -> list[PaymentIntent]: ...


class ChainCursorRepository(Protocol):
    async def get(self, network: Network) -> int | None: ...

    async def save(self, network: Network, block_number: int) -> None: ...

    async def reset(self, network: Network, block_number: int | None) -> None: ...


class EventPublisher(Protocol):
    async def publish(self, event: ApplicationEvent) -> None: ...


@dataclass(frozen=True, slots=True)
class RawMarketQuotes:
    usdt_irt: Decimal
    asset_usdt: dict[str, Decimal]


class MarketFeed(Protocol):
    async def fetch(
        self, assets: tuple[str, ...], *, include_usdt_irt: bool = True
    ) -> RawMarketQuotes: ...
