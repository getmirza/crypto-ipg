from __future__ import annotations

import asyncio
import logging
import time
from collections import deque
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta

from app.application.payments import PaymentNotFound, PaymentService, TransferRejected
from app.application.ports import BlockchainProvider, ChainCursorRepository
from app.domain.payment import Network, PaymentStatus
from app.infrastructure.rpc_errors import (
    CursorStaleError,
    HistoryUnavailableError,
    TransientRpcError,
)
from app.monitoring.sentry_scope import alert_scope, start_scan, watcher_scope
from app.tracing import get_trace_id, new_trace_id, trace_scope

# Lag samples this old are compared with the newest one to tell a watcher that
# is catching up (lag shrinking) from one that is stuck.
LAG_TREND_WINDOW_SECONDS = 120.0


def _utcnow() -> datetime:
    return datetime.now(UTC)


def _iso(value: datetime | None) -> str | None:
    return value.isoformat() if value is not None else None


class CursorMoveRefused(RuntimeError):
    """An automatic cursor move would skip blocks that were never scanned."""


@dataclass(slots=True)
class WatcherState:
    """Progress of one chain watcher, exposed on ``/health/watchers``."""

    network: Network
    started_at: datetime = field(default_factory=_utcnow)
    cursor: int | None = None
    head: int | None = None
    last_block_time: datetime | None = None
    last_scan_at: datetime | None = None
    last_success_at: datetime | None = None
    last_advance_at: datetime | None = None
    consecutive_failures: int = 0
    last_error_type: str | None = None
    rpc_endpoint: str | None = None
    # Newest block the last scan could read, and how many blocks one scan reads.
    safe_head: int | None = None
    max_blocks_per_scan: int | None = None
    last_scan_advanced: bool = False
    lag_samples: deque[tuple[datetime, int]] = field(default_factory=deque)

    @property
    def lag_blocks(self) -> int | None:
        if self.head is None or self.cursor is None:
            return None
        return max(0, self.head - self.cursor)

    @property
    def has_backlog(self) -> bool:
        """At least one full scan of settled blocks is waiting below the safe head."""
        if self.safe_head is None or self.cursor is None or not self.max_blocks_per_scan:
            return False
        return self.safe_head - self.cursor >= self.max_blocks_per_scan

    def record_lag(self, now: datetime) -> None:
        lag = self.lag_blocks
        if lag is None:
            return
        samples = self.lag_samples
        samples.append((now, lag))
        # Keep as reference the newest sample that is at least a window old.
        horizon = now - timedelta(seconds=LAG_TREND_WINDOW_SECONDS)
        while len(samples) > 1 and samples[1][0] <= horizon:
            samples.popleft()

    def lag_change_per_minute(self) -> float | None:
        """How fast the lag grew (positive) or shrank (negative) recently."""
        if len(self.lag_samples) < 2:
            return None
        (since, old_lag), (latest, lag) = self.lag_samples[0], self.lag_samples[-1]
        minutes = (latest - since).total_seconds() / 60
        if minutes <= 0:
            return None
        return (lag - old_lag) / minutes

    @property
    def catching_up(self) -> bool:
        """Behind by at least a full scan, scanning fine, and the lag is shrinking."""
        change = self.lag_change_per_minute()
        return (
            self.has_backlog
            and self.consecutive_failures == 0
            and change is not None
            and change < 0
        )

    def behind_seconds(self, now: datetime) -> float:
        """Age of the newest scanned block (or of the watcher, before any)."""
        reference = self.last_block_time or self.started_at
        return max(0.0, (now - reference).total_seconds())

    def snapshot(self, now: datetime, *, stall_after_seconds: float) -> dict[str, object]:
        behind = self.behind_seconds(now)
        change = self.lag_change_per_minute()
        return {
            "network": self.network.value,
            "status": "stalled" if behind >= stall_after_seconds else "ok",
            # A stalled watcher that is catching up needs time, not an operator.
            "catching_up": self.catching_up,
            "lag_change_per_minute": round(change) if change is not None else None,
            "cursor": self.cursor,
            "head": self.head,
            "safe_head": self.safe_head,
            "lag_blocks": self.lag_blocks,
            "behind_seconds": round(behind),
            "last_block_time": _iso(self.last_block_time),
            "last_scan_at": _iso(self.last_scan_at),
            "last_success_at": _iso(self.last_success_at),
            "last_advance_at": _iso(self.last_advance_at),
            "consecutive_failures": self.consecutive_failures,
            "last_error_type": self.last_error_type,
            "rpc_endpoint": self.rpc_endpoint,
        }


@dataclass(slots=True)
class ScanReport:
    """One audit record per scan: proves which blocks were scanned and when."""

    network: Network
    scan_id: str | None
    outcome: str = "error"
    cursor_before: int | None = None
    to_block: int | None = None
    head: int | None = None
    txs_seen: int = 0
    matched_count: int = 0
    rejected_count: int = 0
    expired_count: int = 0
    duration_ms: int = 0
    rpc_endpoint: str | None = None
    error_type: str | None = None

    @property
    def from_block(self) -> int | None:
        if self.cursor_before is not None:
            return self.cursor_before + 1
        return self.to_block

    def log_line(self) -> str:
        start, end = self.from_block, self.to_block
        blocks = end - start + 1 if start is not None and end is not None and end >= start else 0
        fields: dict[str, object] = {
            "network": self.network.value,
            "scan_id": self.scan_id,
            "outcome": self.outcome,
            "cursor_before": self.cursor_before,
            "from_block": start,
            "to_block": end,
            "blocks": blocks,
            "head": self.head,
            "txs_seen": self.txs_seen,
            "matched_count": self.matched_count,
            "rejected_count": self.rejected_count,
            "expired_count": self.expired_count,
            "duration_ms": self.duration_ms,
            "rpc": self.rpc_endpoint,
            "error_type": self.error_type,
        }
        return "watcher.scan " + " ".join(
            f"{key}={'-' if value is None else value}" for key, value in fields.items()
        )


class TransactionWatcher:
    """Chain-agnostic block scanner; cursor persistence belongs to the worker."""

    def __init__(
        self,
        service: PaymentService,
        provider: BlockchainProvider,
        cursor_repository: ChainCursorRepository | None = None,
        *,
        expire_payments: bool = False,
        clock: Callable[[], datetime] = _utcnow,
    ) -> None:
        self.service = service
        self.provider = provider
        self.cursor_repository = cursor_repository
        self.expire_payments = expire_payments
        self._clock = clock
        self.state = WatcherState(provider.network)

    async def scan_once(self, after_block: int | None = None) -> int:
        report = ScanReport(network=self.provider.network, scan_id=get_trace_id())
        started = time.perf_counter()
        try:
            handled = await self._scan(after_block, report)
            report.outcome = "ok"
            return handled
        except asyncio.CancelledError:
            report.outcome = "cancelled"
            raise
        except Exception as exc:
            report.error_type = type(exc).__name__
            raise
        finally:
            report.duration_ms = round((time.perf_counter() - started) * 1000)
            report.head = self.provider.last_head_block
            report.rpc_endpoint = self.provider.last_rpc_endpoint
            self._record(report)
            logging.info("%s", report.log_line())

    async def _scan(self, after_block: int | None, report: ScanReport) -> int:
        network = self.provider.network
        cursor = (
            await self.cursor_repository.get(network)
            if self.cursor_repository and after_block is None
            else after_block
        )
        report.cursor_before = cursor
        if self.state.cursor is None:
            self.state.cursor = cursor
        transactions = await self.provider.scan_transactions(cursor)
        report.txs_seen = len(transactions)
        # A busy chain (BSC: ~10,000 transfers per 100 blocks) almost never
        # pays one of our addresses. Asking the database about every transfer
        # made a scan slower than the chain itself, so first find, in one
        # query, the transfers that reach a deposit address of ours. For any
        # other transfer observe_transaction can only end in PaymentNotFound.
        known_targets = await self.service.repository.find_known_targets(
            network, {transaction.to_address for transaction in transactions}
        )
        handled = 0
        for transaction in transactions:
            if transaction.to_address.lower() not in known_targets:
                continue
            try:
                await self.service.observe_transaction(transaction)
            except PaymentNotFound:
                continue
            except TransferRejected as exc:
                # Already recorded as an outbox event by the service. Keep
                # scanning: one bad transfer must not wedge the whole chain.
                report.rejected_count += 1
                self._log_rejected(exc)
                continue
            handled += 1
        report.matched_count = handled
        scanned_to = self.provider.last_scanned_block
        report.to_block = scanned_to
        if self.cursor_repository and scanned_to is not None:
            await self.cursor_repository.save(network, scanned_to)
        self._record_progress(scanned_to)
        scanned_through = self.provider.last_scanned_block_time
        if self.expire_payments and scanned_through is not None:
            report.expired_count = await self.service.expire(
                network=network, scanned_through=scanned_through
            )
        for payment in await self.service.repository.list_confirming(network):
            if payment.transaction is None:
                continue
            confirmations = await self.provider.get_transaction_status(
                payment.transaction.tx_hash
            )
            await self.service.update_confirmations(
                network,
                payment.transaction.tx_hash,
                confirmations,
            )
        return handled

    def _record_progress(self, scanned_to: int | None) -> None:
        state = self.state
        if scanned_to is not None:
            if state.cursor is None or scanned_to > state.cursor:
                state.last_advance_at = self._clock()
            state.cursor = scanned_to
        state.last_block_time = self.provider.last_scanned_block_time or state.last_block_time

    def _record(self, report: ScanReport) -> None:
        state = self.state
        now = self._clock()
        state.last_scan_at = now
        if report.head is not None:
            state.head = report.head
        if self.provider.last_safe_head_block is not None:
            state.safe_head = self.provider.last_safe_head_block
        state.max_blocks_per_scan = self.provider.max_blocks_per_scan
        state.last_scan_advanced = (
            report.outcome == "ok"
            and report.to_block is not None
            and (report.cursor_before is None or report.to_block > report.cursor_before)
        )
        state.rpc_endpoint = report.rpc_endpoint or state.rpc_endpoint
        if report.outcome == "ok":
            state.last_success_at = now
            state.consecutive_failures = 0
            state.last_error_type = None
        elif report.outcome == "error":
            state.consecutive_failures += 1
            state.last_error_type = report.error_type
        state.record_lag(now)

    @staticmethod
    def _log_rejected(exc: TransferRejected) -> None:
        transaction = exc.transaction
        # A failed on-chain transaction moved no funds. Another asset sent to
        # an address whose payment is already PAID is usually the gas top-up
        # for a manual sweep. Both are recorded but are not alerts.
        routine = exc.reason == "transaction_failed" or (
            exc.reason == "payment_not_waiting"
            and exc.payment_status is PaymentStatus.PAID
            and transaction.currency.upper() != exc.expected_currency
        )
        level = logging.WARNING if routine else logging.ERROR
        logging.log(
            level,
            "Rejected %s transfer %s to payment %s (%s: %s): received %s %s, "
            "expected %s %s; recorded as payment.transfer_rejected",
            transaction.network.value,
            transaction.tx_hash,
            exc.payment_id,
            exc.reason,
            exc.detail,
            transaction.amount,
            transaction.currency,
            exc.expected_amount,
            exc.expected_currency,
        )

    async def reset_cursor_near_tip(self, *, safety_blocks: int) -> int:
        """
        Move the cursor back to ``safety_blocks`` below the tip.

        Only reached through CursorStaleError, which no gateway raises any
        more; it stays as the guarded operator path and never moves forward.
        """
        latest = await self.provider.latest_block()
        reset_to = max(0, latest - safety_blocks)
        if self.cursor_repository is not None:
            network = self.provider.network
            current = await self.cursor_repository.get(network)
            if current is not None and reset_to > current:
                # Moving forward would silently skip deposits in the gap.
                raise CursorMoveRefused(
                    f"refusing to move the {network.value} cursor forward from "
                    f"{current} to {reset_to}: blocks {current + 1}..{reset_to} "
                    "were never scanned"
                )
            await self.cursor_repository.reset(network, reset_to)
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
        stall_alert_seconds: float = 600,
        clock: Callable[[], datetime] = _utcnow,
    ) -> None:
        self.watchers = watchers
        self.interval_seconds = interval_seconds
        self.backoff_initial_seconds = backoff_initial_seconds
        self.backoff_factor = backoff_factor
        self.backoff_max_seconds = backoff_max_seconds
        self.cursor_reorg_safety_blocks = cursor_reorg_safety_blocks
        self.error_log_cooldown_seconds = error_log_cooldown_seconds
        self.stall_alert_seconds = stall_alert_seconds
        self._clock = clock
        self._backoffs: dict[Network, float] = {}
        self._last_error_log_at: dict[str, float] = {}
        self._stalled: set[Network] = set()

    async def run(self) -> None:
        await asyncio.gather(
            *(self._run_watcher(watcher) for watcher in self.watchers)
        )

    def status(self) -> list[dict[str, object]]:
        now = self._clock()
        return [
            watcher.state.snapshot(now, stall_after_seconds=self.stall_alert_seconds)
            for watcher in self.watchers
        ]

    async def _run_watcher(self, watcher: TransactionWatcher) -> None:
        # Own Sentry scope per chain, so breadcrumbs and tags never mix.
        with watcher_scope(watcher.provider.network.value):
            while True:
                delay = await self._run_scan(watcher)
                await asyncio.sleep(delay)

    async def _run_scan(self, watcher: TransactionWatcher) -> float:
        """Run one scan under its own trace id; return the delay before the next."""
        network = watcher.provider.network
        with trace_scope(new_trace_id()) as scan_id:
            start_scan(scan_id)
            try:
                await watcher.scan_once()
            except asyncio.CancelledError:
                raise
            except CursorStaleError as exc:
                await self._handle_stale_cursor(watcher, exc)
                delay = self.interval_seconds
            except HistoryUnavailableError as exc:
                self._log_history_unavailable(watcher, exc)
                delay = self._consume_backoff(network)
            except TransientRpcError as exc:
                with alert_scope(
                    "watcher-rpc-transient",
                    network.value,
                    type(exc).__name__,
                    extra=self._alert_numbers(watcher.state),
                ):
                    logging.warning(
                        "Transient RPC failure for %s: %s",
                        network.value,
                        exc,
                    )
                delay = self._consume_backoff(network)
            except Exception as exc:
                self._log_unexpected(network, exc)
                delay = self.interval_seconds
            else:
                self._backoffs.pop(network, None)
                # Sleeping after every scan capped a watcher at one scan per
                # interval, slower than BSC makes blocks. A scan that advanced
                # and still left a full scan of settled blocks waiting goes
                # again at once; a caught-up watcher keeps its pace, and
                # errors keep their backoff.
                state = watcher.state
                behind = state.last_scan_advanced and state.has_backlog
                delay = 0.0 if behind else self.interval_seconds
            self._check_progress(watcher)
        return delay

    @staticmethod
    def _alert_numbers(state: WatcherState) -> dict[str, object]:
        return {
            "cursor": state.cursor,
            "head": state.head,
            "safe_head": state.safe_head,
            "lag_blocks": state.lag_blocks,
            "lag_change_per_minute": state.lag_change_per_minute(),
            "consecutive_failures": state.consecutive_failures,
            "rpc_endpoint": state.rpc_endpoint,
        }

    def _check_progress(self, watcher: TransactionWatcher) -> None:
        """Make a cursor that stopped following the chain loud."""
        state = watcher.state
        network = state.network
        behind = state.behind_seconds(self._clock())
        fingerprint = f"stalled:{network.value}"
        # Throttled apart from the error, so a watcher that stops catching up
        # alerts at once instead of after a cooldown its warnings started.
        catching_up_key = f"stalled-catching-up:{network.value}"
        if behind >= self.stall_alert_seconds:
            self._stalled.add(network)
            if self._stall_is_catching_up(state):
                # Behind, but shrinking its lag on its own: it needs time, not
                # an operator. A WARNING, so no GlitchTip event; /health/watchers
                # still answers 503 with catching_up=true.
                if self._should_log(catching_up_key):
                    self._log_stall(state, behind, logging.WARNING)
            elif self._should_log(fingerprint):
                self._log_stall(state, behind, logging.ERROR)
        elif network in self._stalled:
            self._stalled.discard(network)
            self._last_error_log_at.pop(fingerprint, None)
            self._last_error_log_at.pop(catching_up_key, None)
            with alert_scope(
                "watcher-recovered", network.value, extra=self._alert_numbers(state)
            ):
                logging.warning(
                    "Blockchain watcher for %s recovered: cursor %s, head %s, lag %s blocks",
                    network.value,
                    state.cursor,
                    state.head,
                    state.lag_blocks,
                )

    @staticmethod
    def _stall_is_catching_up(state: WatcherState) -> bool:
        """
        Catching up, or scanning fine through a backlog whose trend is unknown.

        The trend needs two scans. Right after a restart behind the chain the
        first scan has none yet and the next one follows at once (no sleep
        while behind), so holding the alert for that one scan avoids a false
        error on every deploy made while a watcher is behind.
        """
        if state.catching_up:
            return True
        return (
            state.has_backlog
            and state.consecutive_failures == 0
            and state.lag_change_per_minute() is None
        )

    def _log_stall(self, state: WatcherState, behind: float, level: int) -> None:
        catching_up = level < logging.ERROR
        change = state.lag_change_per_minute()
        if not catching_up:
            progress = "not catching up"
        elif change is None:
            progress = "catching up, lag trend not known yet"
        else:
            progress = f"catching up, lag shrinking {-round(change)} blocks/min"
        with alert_scope(
            "watcher-stalled",
            state.network.value,
            tags={
                "catching_up": catching_up,
                "last_error_type": state.last_error_type or "none",
            },
            extra={**self._alert_numbers(state), "behind_seconds": round(behind)},
        ):
            logging.log(
                level,
                "Blockchain watcher for %s is stalled: cursor %s, head %s, "
                "lag %s blocks, newest scanned block is %ss old, "
                "%s consecutive failures (last error: %s); %s",
                state.network.value,
                state.cursor,
                state.head,
                state.lag_blocks,
                round(behind),
                state.consecutive_failures,
                state.last_error_type or "none",
                progress,
            )

    async def _handle_stale_cursor(
        self, watcher: TransactionWatcher, exc: CursorStaleError
    ) -> None:
        network = watcher.provider.network
        try:
            reset_to = await watcher.reset_cursor_near_tip(
                safety_blocks=self.cursor_reorg_safety_blocks
            )
        except CursorMoveRefused as refused:
            if self._should_log(f"cursor-refused:{network.value}"):
                with alert_scope(
                    "watcher-cursor-refused",
                    network.value,
                    extra=self._alert_numbers(watcher.state),
                ):
                    logging.error(
                        "Not resetting %s cursor after %s: %s",
                        network.value,
                        exc,
                        refused,
                    )
            return
        except Exception as reset_exc:
            self._log_unexpected(network, reset_exc)
            return
        fingerprint = f"cursor-stale:{network.value}"
        if self._should_log(fingerprint):
            with alert_scope(
                "watcher-cursor-reset",
                network.value,
                extra={"reset_to": reset_to},
            ):
                logging.warning(
                    "Reset stale %s cursor to %s after: %s",
                    network.value,
                    reset_to,
                    exc,
                )

    def _log_history_unavailable(
        self, watcher: TransactionWatcher, exc: HistoryUnavailableError
    ) -> None:
        network = watcher.provider.network
        if not self._should_log(f"history:{network.value}"):
            return
        with alert_scope(
            "watcher-history-unavailable",
            network.value,
            extra=self._alert_numbers(watcher.state),
        ):
            logging.error(
                "RPC cannot serve %s history at cursor %s (head %s): %s. The cursor "
                "stays put; configure an RPC that keeps this history or have an "
                "operator move the cursor deliberately.",
                network.value,
                watcher.state.cursor,
                watcher.state.head,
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
