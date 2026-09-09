from __future__ import annotations

import asyncio
import logging

from app.application.payments import PaymentNotFound, PaymentService
from app.application.ports import BlockchainProvider, ChainCursorRepository


class TransactionWatcher:
    """Chain-agnostic block scanner; cursor persistence belongs to the worker."""

    def __init__(
        self,
        service: PaymentService,
        provider: BlockchainProvider,
        cursor_repository: ChainCursorRepository | None = None,
    ) -> None:
        self.service = service
        self.provider = provider
        self.cursor_repository = cursor_repository

    async def scan_once(self, after_block: int | None = None) -> int:
        cursor = (
            await self.cursor_repository.get(self.provider.network)
            if self.cursor_repository and after_block is None
            else after_block
        )
        handled = 0
        for transaction in await self.provider.scan_transactions(cursor):
            try:
                await self.service.observe_transaction(transaction)
            except PaymentNotFound:
                continue
            handled += 1
        if (
            self.cursor_repository
            and self.provider.last_scanned_block is not None
        ):
            await self.cursor_repository.save(
                self.provider.network, self.provider.last_scanned_block
            )
        for payment in await self.service.repository.list_confirming(
            self.provider.network
        ):
            if payment.transaction is None:
                continue
            confirmations = await self.provider.get_transaction_status(
                payment.transaction.tx_hash
            )
            await self.service.update_confirmations(
                self.provider.network,
                payment.transaction.tx_hash,
                confirmations,
            )
        return handled


class WatcherWorker:
    def __init__(
        self, watchers: list[TransactionWatcher], *, interval_seconds: float = 5
    ) -> None:
        self.watchers = watchers
        self.interval_seconds = interval_seconds

    async def run(self) -> None:
        await asyncio.gather(
            *(self._run_watcher(watcher) for watcher in self.watchers)
        )

    async def _run_watcher(self, watcher: TransactionWatcher) -> None:
        while True:
            try:
                await watcher.scan_once()
            except asyncio.CancelledError:
                raise
            except Exception:
                logging.exception(
                    "Blockchain watcher failed for %s",
                    watcher.provider.network.value,
                )
            await asyncio.sleep(self.interval_seconds)
