from __future__ import annotations

from collections.abc import Collection
from datetime import datetime
from decimal import Decimal
from uuid import UUID

from app.application.ports import ApplicationEvent, PaymentTarget, RawMarketQuotes
from app.domain.payment import BlockchainTransaction, Network, PaymentIntent, PaymentStatus


class InMemoryPaymentRepository:
    def __init__(self) -> None:
        self.items: dict[UUID, PaymentIntent] = {}

    async def get(self, payment_id: UUID) -> PaymentIntent | None:
        return self.items.get(payment_id)

    async def find_by_idempotency(
        self, merchant_id: UUID, idempotency_key: str
    ) -> PaymentIntent | None:
        return next(
            (
                payment
                for payment in self.items.values()
                if payment.merchant_id == merchant_id
                and payment.idempotency_key == idempotency_key
            ),
            None,
        )

    async def find_waiting_by_target(
        self, network: Network, address: str
    ) -> PaymentIntent | None:
        return next(
            (
                payment
                for payment in self.items.values()
                if payment.network is network
                and payment.wallet_address.lower() == address.lower()
                and payment.status is PaymentStatus.WAITING_PAYMENT
            ),
            None,
        )

    async def find_by_target(
        self, network: Network, address: str
    ) -> PaymentIntent | None:
        return next(
            (
                payment
                for payment in self.items.values()
                if payment.network is network
                and payment.wallet_address.lower() == address.lower()
            ),
            None,
        )

    async def find_known_targets(
        self, network: Network, addresses: Collection[str]
    ) -> set[str]:
        wanted = {address.lower() for address in addresses}
        return {
            payment.wallet_address.lower()
            for payment in self.items.values()
            if payment.network is network and payment.wallet_address.lower() in wanted
        }

    async def find_expirable(
        self, before: datetime, *, network: Network | None = None, limit: int = 100
    ) -> list[PaymentIntent]:
        candidates = sorted(
            (
                payment
                for payment in self.items.values()
                if payment.status in {PaymentStatus.CREATED, PaymentStatus.WAITING_PAYMENT}
                and payment.expires_at <= before
                and (network is None or payment.network is network)
            ),
            key=lambda payment: payment.expires_at,
        )
        return candidates[:limit]

    async def find_by_transaction(
        self, network: Network, tx_hash: str
    ) -> PaymentIntent | None:
        return next(
            (
                payment
                for payment in self.items.values()
                if payment.network is network
                and payment.transaction is not None
                and payment.transaction.tx_hash == tx_hash
            ),
            None,
        )

    async def save(self, payment: PaymentIntent) -> None:
        self.items[payment.id] = payment

    async def list_confirming(self, network: Network) -> list[PaymentIntent]:
        return [
            payment
            for payment in self.items.values()
            if payment.network is network and payment.status is PaymentStatus.CONFIRMING
        ]

    def all(self) -> list[PaymentIntent]:
        return list(self.items.values())


class InMemoryEventPublisher:
    def __init__(self) -> None:
        self.items: list[ApplicationEvent] = []

    async def publish(self, event: ApplicationEvent) -> None:
        if all(existing.id != event.id for existing in self.items):
            self.items.append(event)


class StaticProvider:
    def __init__(self, network: Network, *, confirmations: int) -> None:
        self.network = network
        self.required_confirmations = confirmations
        self.last_scanned_block: int | None = None
        self.last_scanned_block_time: datetime | None = None
        self.last_head_block: int | None = None
        self.last_safe_head_block: int | None = None
        self.max_blocks_per_scan = 100
        self.last_rpc_endpoint: str | None = None

    async def create_payment_target(self, payment_id: UUID) -> PaymentTarget:
        prefix = "T" if self.network is Network.TRON else "0x"
        return PaymentTarget(f"{prefix}{payment_id.hex}", self.network)

    async def scan_transactions(self, after_block: int | None) -> list[BlockchainTransaction]:
        return []

    async def validate_transaction(self, transaction: BlockchainTransaction) -> bool:
        return transaction.network is self.network

    async def get_transaction_status(self, tx_hash: str) -> int:
        raise LookupError(tx_hash)

    async def estimate_fee(self, currency: str, amount: Decimal) -> Decimal:
        return Decimal("0")

    async def latest_block(self) -> int:
        return 0


class StaticMarketFeed:
    def __init__(
        self,
        *,
        usdt_per_irt: Decimal,
        asset_usdt: dict[str, Decimal],
    ) -> None:
        self.usdt_per_irt = usdt_per_irt
        self.asset_usdt = asset_usdt
        self.fetch_calls = 0

    async def fetch(
        self, assets: tuple[str, ...], *, include_usdt_irt: bool = True
    ) -> RawMarketQuotes:
        self.fetch_calls += 1
        return RawMarketQuotes(
            usdt_irt=self.usdt_per_irt if include_usdt_irt else Decimal("0"),
            asset_usdt={asset: self.asset_usdt[asset] for asset in assets},
        )
