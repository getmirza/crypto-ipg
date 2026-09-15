from __future__ import annotations

import asyncio
import logging
import time

from app.application.payments import PaymentNotFound, PaymentService
from app.application.ports import BlockchainProvider, ChainCursorRepository
from app.domain.payment import Network
from app.infrastructure.rpc_errors import CursorStaleError, TransientRpcError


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

    async def reset_cursor_near_tip(self, *, safety_blocks: int) -> int:
        latest = await self.provider.latest_block()
        reset_to = max(0, latest - safety_blocks)
        if self.cursor_repository is not None:
            await self.cursor_repository.reset(self.provider.network, reset_to)
        return reset_to


class WatcherWorker:
    def __init__(
        self,
        watchers: list[TransactionWatcher],
        *,
        interval_seconds: float = 5,
        backoff_initial_seconds: float = 15,
        backoff_factor: float = 2,
        backoff_max_seconds: float = 300,
        cursor_reorg_safety_blocks: int = 32,
        error_log_cooldown_seconds: float = 300,
    ) -> None:
        self.watchers = watchers
        self.interval_seconds = interval_seconds
        self.backoff_initial_seconds = backoff_initial_seconds
        self.backoff_factor = backoff_factor
        self.backoff_max_seconds = backoff_max_seconds
        self.cursor_reorg_safety_blocks = cursor_reorg_safety_blocks
        self.error_log_cooldown_seconds = error_log_cooldown_seconds
        self._backoffs: dict[Network, float] = {}
        self._last_error_log_at: dict[str, float] = {}

    async def run(self) -> None:
        await asyncio.gather(
            *(self._run_watcher(watcher) for watcher in self.watchers)
        )

    async def _run_watcher(self, watcher: TransactionWatcher) -> None:
        network = watcher.provider.network
        while True:
            try:
                await watcher.scan_once()
            except asyncio.CancelledError:
                raise
            except CursorStaleError as exc:
                await self._handle_stale_cursor(watcher, exc)
                await asyncio.sleep(self.interval_seconds)
                continue
            except TransientRpcError as exc:
                logging.warning(
                    "Transient RPC failure for %s: %s",
                    network.value,
                    exc,
                )
                await asyncio.sleep(self._consume_backoff(network))
                continue
            except Exception as exc:
                self._log_unexpected(network, exc)
                await asyncio.sleep(self.interval_seconds)
                continue
            self._backoffs.pop(network, None)
            await asyncio.sleep(self.interval_seconds)

    async def _handle_stale_cursor(
        self, watcher: TransactionWatcher, exc: CursorStaleError
    ) -> None:
        network = watcher.provider.network
        try:
            reset_to = await watcher.reset_cursor_near_tip(
                safety_blocks=self.cursor_reorg_safety_blocks
            )
        except Exception as reset_exc:
            self._log_unexpected(network, reset_exc)
            return
        fingerprint = f"cursor-stale:{network.value}"
        if self._should_log(fingerprint):
            logging.warning(
                "Reset stale %s cursor to %s after: %s",
                network.value,
                reset_to,
                exc,
            )

    def _consume_backoff(self, network: Network) -> float:
        delay = self._backoffs.get(network, self.backoff_initial_seconds)
        self._backoffs[network] = min(
            delay * self.backoff_factor, self.backoff_max_seconds
        )
        return delay

    def _log_unexpected(self, network: Network, exc: BaseException) -> None:
        fingerprint = f"unexpected:{network.value}:{type(exc).__name__}:{exc}"
        if not self._should_log(fingerprint):
            return
        logging.exception(
            "Blockchain watcher failed for %s",
            network.value,
        )

    def _should_log(self, fingerprint: str) -> bool:
        now = time.monotonic()
        last = self._last_error_log_at.get(fingerprint)
        if last is not None and now - last < self.error_log_cooldown_seconds:
            return False
        self._last_error_log_at[fingerprint] = now
        return True
