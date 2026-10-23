from __future__ import annotations

from datetime import datetime
from decimal import Decimal
from typing import Protocol
from uuid import UUID

from app.application.ports import PaymentTarget
from app.domain.payment import BlockchainTransaction, Network


class AddressAllocator(Protocol):
    """Allocates public addresses through Vault/KMS/HSM-backed wallet management."""

    async def allocate(self, network: Network, payment_id: UUID) -> str: ...


class ChainGateway(Protocol):
    """Low-level RPC/indexer boundary implemented by a deployment."""

    async def scan(
        self, network: Network, after_block: int | None
    ) -> list[BlockchainTransaction]: ...

    async def confirmations(self, network: Network, tx_hash: str) -> int: ...

    async def estimate_fee(
        self, network: Network, currency: str, amount: Decimal
    ) -> Decimal: ...

    async def transaction_exists(
        self, network: Network, transaction: BlockchainTransaction
    ) -> bool: ...

    async def latest_block(self) -> int: ...

    last_scanned_block: int | None
    last_scanned_block_time: datetime | None
    last_head_block: int | None
    last_safe_head_block: int | None
    max_blocks_per_scan: int

    @property
    def last_rpc_endpoint(self) -> str | None: ...


class EvmProvider:
    REQUIRED_CONFIRMATIONS = {
        Network.ETHEREUM: 12,
        Network.BSC: 15,
        Network.POLYGON: 128,
    }

    def __init__(
        self, network: Network, allocator: AddressAllocator, gateway: ChainGateway
    ) -> None:
        if network not in self.REQUIRED_CONFIRMATIONS:
            raise ValueError("EvmProvider requires an EVM network")
        self.network = network
        self.required_confirmations = self.REQUIRED_CONFIRMATIONS[network]
        self.allocator = allocator
        self.gateway = gateway

    @property
    def last_scanned_block(self) -> int | None:
        return self.gateway.last_scanned_block

    @property
    def last_scanned_block_time(self) -> datetime | None:
        return self.gateway.last_scanned_block_time

    @property
    def last_head_block(self) -> int | None:
        return self.gateway.last_head_block

    @property
    def last_safe_head_block(self) -> int | None:
        return self.gateway.last_safe_head_block

    @property
    def max_blocks_per_scan(self) -> int:
        return self.gateway.max_blocks_per_scan

    @property
    def last_rpc_endpoint(self) -> str | None:
        return self.gateway.last_rpc_endpoint

    async def create_payment_target(self, payment_id: UUID) -> PaymentTarget:
        return PaymentTarget(
            await self.allocator.allocate(self.network, payment_id), self.network
        )

    async def scan_transactions(
        self, after_block: int | None
    ) -> list[BlockchainTransaction]:
        return await self.gateway.scan(self.network, after_block)

    async def validate_transaction(self, transaction: BlockchainTransaction) -> bool:
        return transaction.network is self.network and await self.gateway.transaction_exists(
            self.network, transaction
        )

    async def get_transaction_status(self, tx_hash: str) -> int:
        return await self.gateway.confirmations(self.network, tx_hash)

    async def estimate_fee(self, currency: str, amount: Decimal) -> Decimal:
        return await self.gateway.estimate_fee(self.network, currency, amount)

    async def latest_block(self) -> int:
        return await self.gateway.latest_block()


class TronProvider(EvmProvider):
    def __init__(self, allocator: AddressAllocator, gateway: ChainGateway) -> None:
        self.network = Network.TRON
        self.required_confirmations = 20
        self.allocator = allocator
        self.gateway = gateway
