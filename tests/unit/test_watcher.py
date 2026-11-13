import asyncio
import logging
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest
import sentry_sdk
from app.application.payments import CreatePaymentCommand, PaymentService
from app.application.ports import PaymentTarget
from app.application.watcher import TransactionWatcher, WatcherState, WatcherWorker
from app.domain.payment import BlockchainTransaction, Network, PaymentStatus
from app.infrastructure.memory import (
    InMemoryEventPublisher,
    InMemoryPaymentRepository,
    StaticProvider,
)
from app.infrastructure.rpc_errors import (
    CursorStaleError,
    HistoryUnavailableError,
    NodeBehindError,
    TransientRpcError,
)
from app.monitoring.sentry_budget import event_fingerprint
from app.monitoring.sentry_scope import watcher_scope
from sentry_sdk.integrations.logging import LoggingIntegration
from sentry_sdk.transport import Transport


class _Provider:
    def __init__(self, network: Network) -> None:
        self.network = network
        self.required_confirmations = 20
        self.last_scanned_block: int | None = None
        self.last_scanned_block_time: datetime | None = None
        self.last_head_block: int | None = None
        self.last_safe_head_block: int | None = None
        self.max_blocks_per_scan = 20
        self.last_rpc_endpoint: str | None = "rpc.example"
        self.latest = 1_000
        self.error: Exception | None = None
        self.transactions: list[BlockchainTransaction] = []
        self.scan_to: int | None = None
        self.block_time: datetime | None = None
        # When set, scans read at most max_blocks_per_scan up to latest - safety.
        self.head_safety: int | None = None

    async def latest_block(self) -> int:
        return self.latest

    async def create_payment_target(self, payment_id: UUID) -> PaymentTarget:
        return PaymentTarget(f"T{payment_id.hex}", self.network)

    async def scan_transactions(self, after_block: int | None) -> list[BlockchainTransaction]:
        self.last_head_block = self.latest
        if self.head_safety is not None:
            self.last_safe_head_block = self.latest - self.head_safety
        if self.error is not None:
            raise self.error
        if self.head_safety is not None and after_block is not None:
            assert self.last_safe_head_block is not None
            self.scan_to = min(self.last_safe_head_block, after_block + self.max_blocks_per_scan)
        self.last_scanned_block = self.scan_to if self.scan_to is not None else after_block
        self.last_scanned_block_time = self.block_time or datetime.now(UTC)
        return list(self.transactions)

    async def validate_transaction(self, transaction: BlockchainTransaction) -> bool:
        return transaction.network is self.network

    async def get_transaction_status(self, tx_hash: str) -> int:
        return 0


class _BlockedWatcher:
    def __init__(self) -> None:
        self.provider = _Provider(Network.ETHEREUM)
        self.state = WatcherState(Network.ETHEREUM)

    async def scan_once(self) -> int:
        await asyncio.Event().wait()
        return 0


class _ObservableWatcher:
    def __init__(self) -> None:
        self.provider = _Provider(Network.BSC)
        self.state = WatcherState(Network.BSC)
        self.scanned = asyncio.Event()

    async def scan_once(self) -> int:
        self.scanned.set()
        return 0


class _FakeCursorRepository:
    def __init__(self) -> None:
        self.cursors: dict[Network, int | None] = {}
        self.saves: list[tuple[Network, int]] = []
        self.resets: list[tuple[Network, int | None]] = []

    async def get(self, network: Network) -> int | None:
        return self.cursors.get(network)

    async def save(self, network: Network, block_number: int) -> None:
        self.saves.append((network, block_number))
        current = self.cursors.get(network)
        if current is None or block_number > current:
            self.cursors[network] = block_number

    async def reset(self, network: Network, block_number: int | None) -> None:
        self.resets.append((network, block_number))
        if block_number is None:
            self.cursors.pop(network, None)
        else:
            self.cursors[network] = block_number


class _FailingWatcher:
    def __init__(self, network: Network, error: Exception) -> None:
        self.provider = _Provider(network)
        self.state = WatcherState(network)
        self.error = error
        self.calls = 0
        self.cursor_repository = _FakeCursorRepository()

    async def scan_once(self) -> int:
        self.calls += 1
        raise self.error


def _cancel_after(sleeps: list[float], count: int) -> Any:
    async def fake_sleep(delay: float) -> None:
        sleeps.append(delay)
        if len(sleeps) >= count:
            raise asyncio.CancelledError

    return fake_sleep


async def _run_until_cancelled(worker: WatcherWorker) -> None:
    task = asyncio.create_task(worker.run())
    with pytest.raises(asyncio.CancelledError):
        await task


def _service(provider: Any) -> tuple[PaymentService, InMemoryEventPublisher]:
    events = InMemoryEventPublisher()
    service = PaymentService(
        repository=InMemoryPaymentRepository(),
        providers={provider.network: provider},
        events=events,
        payment_base_url="https://gateway.example/pay",
    )
    return service, events


async def _create_payment(service: PaymentService, network: Network, amount: str) -> Any:
    return await service.create(
        CreatePaymentCommand(
            merchant_id=uuid4(),
            idempotency_key=str(uuid4()),
            amount=Decimal(amount),
            currency="USDT",
            network=network,
            callback_url="https://merchant.example/callback",
        )
    )


def _transfer(
    network: Network, to_address: str, amount: str, tx_hash: str
) -> BlockchainTransaction:
    return BlockchainTransaction(
        id=uuid4(),
        tx_hash=tx_hash,
        network=network,
        from_address="sender",
        to_address=to_address,
        amount=Decimal(amount),
        currency="USDT",
        confirmations=1,
        block_number=150,
        observed_at=datetime.now(UTC),
    )


async def test_each_chain_runs_independently() -> None:
    observable = _ObservableWatcher()
    worker = WatcherWorker(  # type: ignore[list-item]
        [_BlockedWatcher(), observable],
        interval_seconds=60,
    )

    task = asyncio.create_task(worker.run())
    try:
        await asyncio.wait_for(observable.scanned.wait(), timeout=0.2)
    finally:
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task


async def test_transient_rpc_uses_backoff_without_exception_log(
    caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    sleeps: list[float] = []
    monkeypatch.setattr(asyncio, "sleep", _cancel_after(sleeps, 2))
    watcher = _FailingWatcher(
        Network.BSC, TransientRpcError("BSC RPC HTTP 403")
    )
    worker = WatcherWorker(  # type: ignore[list-item]
        [watcher],
        interval_seconds=5,
        backoff_initial_seconds=15,
        backoff_factor=2,
        backoff_max_seconds=300,
    )

    with caplog.at_level(logging.WARNING):
        await _run_until_cancelled(worker)

    assert sleeps[:2] == [15, 30]
    assert any("Transient RPC failure" in message for message in caplog.messages)
    assert not any(
        record.exc_info for record in caplog.records if record.levelno >= logging.ERROR
    )


async def test_node_behind_keeps_cursor_and_backs_off(
    caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    sleeps: list[float] = []
    monkeypatch.setattr(asyncio, "sleep", _cancel_after(sleeps, 2))
    provider = _Provider(Network.POLYGON)
    provider.error = NodeBehindError(
        "POLYGON RPC error from polygon-bor.publicnode.com (eth_getLogs): invalid "
        "block range params [eth_getLogs 100..119, head 131, 3 attempts]"
    )
    cursors = _FakeCursorRepository()
    cursors.cursors[Network.POLYGON] = 99
    watcher = TransactionWatcher(
        service=AsyncMock(),  # type: ignore[arg-type]
        provider=provider,  # type: ignore[arg-type]
        cursor_repository=cursors,
    )
    worker = WatcherWorker([watcher], backoff_initial_seconds=15)

    with caplog.at_level(logging.INFO):
        await _run_until_cancelled(worker)

    assert cursors.saves == []
    assert cursors.resets == []
    assert cursors.cursors[Network.POLYGON] == 99
    assert sleeps == [15, 30]
    warnings = [r.getMessage() for r in caplog.records if r.levelno == logging.WARNING]
    assert any("100..119, head 131" in message for message in warnings)
    assert not any(record.levelno >= logging.ERROR for record in caplog.records)
    assert watcher.state.consecutive_failures == 2
    assert watcher.state.last_error_type == "NodeBehindError"


async def test_history_unavailable_is_an_error_once_per_cooldown_and_never_skips(
    caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    sleeps: list[float] = []
    monkeypatch.setattr(asyncio, "sleep", _cancel_after(sleeps, 3))
    provider = _Provider(Network.BSC)
    provider.error = HistoryUnavailableError("BSC RPC cannot serve block 113776356")
    cursors = _FakeCursorRepository()
    cursors.cursors[Network.BSC] = 113_776_355
    watcher = TransactionWatcher(
        service=AsyncMock(),  # type: ignore[arg-type]
        provider=provider,  # type: ignore[arg-type]
        cursor_repository=cursors,
    )
    worker = WatcherWorker([watcher], backoff_initial_seconds=15)

    with caplog.at_level(logging.WARNING):
        await _run_until_cancelled(worker)

    errors = [r.getMessage() for r in caplog.records if r.levelno == logging.ERROR]
    assert len(errors) == 1
    assert "cannot serve BSC history at cursor 113776355" in errors[0]
    assert cursors.saves == []
    assert cursors.resets == []
    assert sleeps == [15, 30, 60]


async def test_cursor_stale_never_moves_the_cursor_forward(
    caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    sleeps: list[float] = []
    monkeypatch.setattr(asyncio, "sleep", _cancel_after(sleeps, 1))
    provider = _Provider(Network.ETHEREUM)
    provider.error = CursorStaleError("cursor ahead of head")
    cursors = _FakeCursorRepository()
    cursors.cursors[Network.ETHEREUM] = 50
    watcher = TransactionWatcher(
        service=AsyncMock(),  # type: ignore[arg-type]
        provider=provider,  # type: ignore[arg-type]
        cursor_repository=cursors,
    )
    worker = WatcherWorker([watcher], interval_seconds=5, cursor_reorg_safety_blocks=32)

    with caplog.at_level(logging.WARNING):
        await _run_until_cancelled(worker)

    assert cursors.resets == []
    assert cursors.cursors[Network.ETHEREUM] == 50
    errors = [r.getMessage() for r in caplog.records if r.levelno == logging.ERROR]
    assert any("forward from 50 to 968" in message for message in errors)
    assert sleeps == [5]


async def test_cursor_ahead_of_tip_is_moved_back(
    caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    sleeps: list[float] = []
    monkeypatch.setattr(asyncio, "sleep", _cancel_after(sleeps, 1))
    provider = _Provider(Network.ETHEREUM)
    provider.error = CursorStaleError("cursor ahead of head")
    cursors = _FakeCursorRepository()
    cursors.cursors[Network.ETHEREUM] = 999_999
    watcher = TransactionWatcher(
        service=AsyncMock(),  # type: ignore[arg-type]
        provider=provider,  # type: ignore[arg-type]
        cursor_repository=cursors,
    )
    worker = WatcherWorker([watcher], interval_seconds=5, cursor_reorg_safety_blocks=32)

    with caplog.at_level(logging.WARNING):
        await _run_until_cancelled(worker)

    assert cursors.resets == [(Network.ETHEREUM, 968)]
    assert any("Reset stale ETHEREUM cursor" in message for message in caplog.messages)


async def test_reset_cursor_near_tip_uses_provider_latest() -> None:
    cursor_repository = _FakeCursorRepository()
    cursor_repository.cursors[Network.POLYGON] = 999_999
    provider = _Provider(Network.POLYGON)
    provider.latest = 500
    watcher = TransactionWatcher(
        service=AsyncMock(),  # type: ignore[arg-type]
        provider=provider,  # type: ignore[arg-type]
        cursor_repository=cursor_repository,
    )

    reset_to = await watcher.reset_cursor_near_tip(safety_blocks=32)

    assert reset_to == 468
    assert cursor_repository.cursors[Network.POLYGON] == 468


async def test_mismatched_transfer_is_recorded_and_scan_continues(
    caplog: pytest.LogCaptureFixture,
) -> None:
    provider = _Provider(Network.TRON)
    service, events = _service(provider)
    underpaid = await _create_payment(service, Network.TRON, "10")
    exact = await _create_payment(service, Network.TRON, "5")
    provider.transactions = [
        _transfer(Network.TRON, underpaid.wallet_address, "9.5", "tx-short"),
        _transfer(Network.TRON, exact.wallet_address, "5", "tx-good"),
    ]
    provider.scan_to = 150
    cursors = _FakeCursorRepository()
    cursors.cursors[Network.TRON] = 130
    watcher = TransactionWatcher(service, provider, cursors)  # type: ignore[arg-type]

    with caplog.at_level(logging.INFO):
        handled = await watcher.scan_once()

    assert handled == 1
    assert cursors.cursors[Network.TRON] == 150
    confirming = await service.repository.get(exact.id)
    assert confirming is not None
    assert confirming.status is PaymentStatus.CONFIRMING
    still_waiting = await service.repository.get(underpaid.id)
    assert still_waiting is not None
    assert still_waiting.status is PaymentStatus.WAITING_PAYMENT
    rejected = [e for e in events.items if e.event_type == "payment.transfer_rejected"]
    assert len(rejected) == 1
    assert rejected[0].payload["reason"] == "underpaid"
    assert rejected[0].payload["tx_hash"] == "tx-short"
    assert rejected[0].payload["amount"] == "9.5"
    errors = [r.getMessage() for r in caplog.records if r.levelno == logging.ERROR]
    assert any("tx-short" in message and "underpaid" in message for message in errors)
    audit = [m for m in caplog.messages if m.startswith("watcher.scan ")]
    assert len(audit) == 1
    assert "matched_count=1 rejected_count=1" in audit[0]


async def test_failed_transaction_and_late_payment_do_not_wedge_the_cursor(
    caplog: pytest.LogCaptureFixture,
) -> None:
    provider = StaticProvider(Network.TRON, confirmations=20)
    service, events = _service(provider)
    expired = await _create_payment(service, Network.TRON, "7")
    expired.expire(expired.expires_at + timedelta(seconds=1))
    await service.repository.save(expired)
    rejected_by_chain = await _create_payment(service, Network.TRON, "3")

    async def validate(transaction: BlockchainTransaction) -> bool:
        return transaction.tx_hash != "tx-reverted"

    provider.validate_transaction = validate  # type: ignore[method-assign]

    async def scan(after_block: int | None) -> list[BlockchainTransaction]:
        provider.last_scanned_block = 200
        return [
            _transfer(Network.TRON, expired.wallet_address, "7", "tx-late"),
            _transfer(Network.TRON, rejected_by_chain.wallet_address, "3", "tx-reverted"),
        ]

    provider.scan_transactions = scan  # type: ignore[method-assign]
    cursors = _FakeCursorRepository()
    watcher = TransactionWatcher(service, provider, cursors)

    with caplog.at_level(logging.WARNING):
        await watcher.scan_once()

    assert cursors.cursors[Network.TRON] == 200
    reasons = {
        e.payload["tx_hash"]: e.payload["reason"]
        for e in events.items
        if e.event_type == "payment.transfer_rejected"
    }
    assert reasons == {"tx-late": "payment_not_waiting", "tx-reverted": "transaction_failed"}
    levels = {
        r.getMessage().split()[3]: r.levelno
        for r in caplog.records
        if r.getMessage().startswith("Rejected ")
    }
    assert levels["tx-late"] == logging.ERROR
    assert levels["tx-reverted"] == logging.WARNING


async def test_gas_top_up_to_a_paid_address_is_a_warning_but_double_payment_an_error(
    caplog: pytest.LogCaptureFixture,
) -> None:
    provider = StaticProvider(Network.TRON, confirmations=1)
    service, events = _service(provider)
    paid = await _create_payment(service, Network.TRON, "7")
    payment = _transfer(Network.TRON, paid.wallet_address, "7", "tx-paid")
    await service.observe_transaction(payment)
    stored = await service.repository.get(paid.id)
    assert stored is not None and stored.status is PaymentStatus.PAID
    gas = replace(
        _transfer(Network.TRON, paid.wallet_address, "30", "tx-gas"), currency="TRX", id=uuid4()
    )
    double = _transfer(Network.TRON, paid.wallet_address, "7", "tx-double")

    async def scan(after_block: int | None) -> list[BlockchainTransaction]:
        provider.last_scanned_block = 300
        return [gas, double]

    provider.scan_transactions = scan  # type: ignore[method-assign]
    cursors = _FakeCursorRepository()
    watcher = TransactionWatcher(service, provider, cursors)

    with caplog.at_level(logging.WARNING):
        await watcher.scan_once()

    assert cursors.cursors[Network.TRON] == 300
    reasons = {
        e.payload["tx_hash"]: e.payload["reason"]
        for e in events.items
        if e.event_type == "payment.transfer_rejected"
    }
    assert reasons == {"tx-gas": "payment_not_waiting", "tx-double": "payment_not_waiting"}
    levels = {
        r.getMessage().split()[3]: r.levelno
        for r in caplog.records
        if r.getMessage().startswith("Rejected ")
    }
    assert levels == {"tx-gas": logging.WARNING, "tx-double": logging.ERROR}


async def test_scan_audit_record_is_emitted_on_failure(
    caplog: pytest.LogCaptureFixture,
) -> None:
    provider = _Provider(Network.ETHEREUM)
    provider.error = NodeBehindError("lagging")
    cursors = _FakeCursorRepository()
    cursors.cursors[Network.ETHEREUM] = 41
    watcher = TransactionWatcher(
        service=AsyncMock(),  # type: ignore[arg-type]
        provider=provider,  # type: ignore[arg-type]
        cursor_repository=cursors,
    )

    with caplog.at_level(logging.INFO), pytest.raises(NodeBehindError):
        await watcher.scan_once()

    audit = [m for m in caplog.messages if m.startswith("watcher.scan ")]
    assert len(audit) == 1
    for field in (
        "network=ETHEREUM",
        "outcome=error",
        "cursor_before=41",
        "from_block=42",
        "to_block=-",
        "head=1000",
        "matched_count=0",
        "rpc=rpc.example",
        "error_type=NodeBehindError",
    ):
        assert field in audit[0]
    assert "duration_ms=" in audit[0]


async def test_scan_audit_record_proves_the_scanned_range(
    caplog: pytest.LogCaptureFixture,
) -> None:
    provider = _Provider(Network.POLYGON)
    provider.scan_to = 60
    cursors = _FakeCursorRepository()
    cursors.cursors[Network.POLYGON] = 41
    service, _ = _service(provider)
    watcher = TransactionWatcher(service, provider, cursors)  # type: ignore[arg-type]

    with caplog.at_level(logging.INFO):
        await watcher.scan_once()

    audit = [m for m in caplog.messages if m.startswith("watcher.scan ")]
    assert len(audit) == 1
    assert "outcome=ok cursor_before=41 from_block=42 to_block=60 blocks=19 head=1000" in (
        audit[0]
    )
    assert watcher.state.cursor == 60
    assert watcher.state.lag_blocks == 940


async def test_stalled_cursor_is_an_error_with_lag_then_recovers(
    caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    now = datetime(2026, 10, 22, 12, 0, tzinfo=UTC)
    provider = _Provider(Network.BSC)
    provider.error = HistoryUnavailableError("pruned")
    cursors = _FakeCursorRepository()
    cursors.cursors[Network.BSC] = 113_776_355
    provider.latest = 129_153_165
    watcher = TransactionWatcher(
        service=AsyncMock(),  # type: ignore[arg-type]
        provider=provider,  # type: ignore[arg-type]
        cursor_repository=cursors,
    )
    watcher.state.started_at = now - timedelta(minutes=30)
    worker = WatcherWorker(
        [watcher], stall_alert_seconds=600, error_log_cooldown_seconds=300, clock=lambda: now
    )
    sleeps: list[float] = []
    monkeypatch.setattr(asyncio, "sleep", _cancel_after(sleeps, 2))

    with caplog.at_level(logging.WARNING):
        await _run_until_cancelled(worker)

    stall_errors = [m for m in caplog.messages if "is stalled" in m]
    assert len(stall_errors) == 1
    assert "lag 15376810 blocks" in stall_errors[0]
    assert "2 consecutive failures" not in stall_errors[0]
    status = worker.status()[0]
    assert status["status"] == "stalled"
    assert status["lag_blocks"] == 15_376_810
    assert status["last_error_type"] == "HistoryUnavailableError"

    caplog.clear()
    provider.error = None
    provider.scan_to = 113_776_375
    provider.block_time = now - timedelta(seconds=5)
    sleeps.clear()
    monkeypatch.setattr(asyncio, "sleep", _cancel_after(sleeps, 1))
    with caplog.at_level(logging.WARNING):
        await _run_until_cancelled(worker)

    assert any("recovered" in message for message in caplog.messages)
    assert worker.status()[0]["status"] == "ok"


async def test_confirmation_reading_from_a_lagging_backend_does_not_break_the_loop() -> None:
    provider = _Provider(Network.TRON)
    service, events = _service(provider)
    payment = await _create_payment(service, Network.TRON, "4")
    detected = _transfer(Network.TRON, payment.wallet_address, "4", "tx-confirming")
    object.__setattr__(detected, "confirmations", 12)
    await service.observe_transaction(detected)
    readings = iter([5, 21])

    async def status(tx_hash: str) -> int:
        return next(readings)

    provider.get_transaction_status = status  # type: ignore[method-assign]
    watcher = TransactionWatcher(
        service, provider, _FakeCursorRepository()  # type: ignore[arg-type]
    )

    await watcher.scan_once()
    confirming = await service.repository.get(payment.id)
    assert confirming is not None
    assert confirming.status is PaymentStatus.CONFIRMING
    assert confirming.transaction is not None
    assert confirming.transaction.confirmations == 12

    await watcher.scan_once()
    paid = await service.repository.get(payment.id)
    assert paid is not None
    assert paid.status is PaymentStatus.PAID
    assert len([e for e in events.items if e.event_type == "payment.paid"]) == 1


async def test_expiry_waits_until_the_chain_was_scanned_past_expires_at() -> None:
    provider = _Provider(Network.TRON)
    service, events = _service(provider)
    payment = await _create_payment(service, Network.TRON, "8")
    wall_clock = payment.expires_at + timedelta(minutes=5)

    # The watcher lags: a payment mined before expires_at may still be ahead
    # of the cursor, so the intent must stay open.
    lagging = await service.expire(
        now=wall_clock,
        network=Network.TRON,
        scanned_through=payment.expires_at - timedelta(seconds=1),
    )
    assert lagging == 0
    still_open = await service.repository.get(payment.id)
    assert still_open is not None
    assert still_open.status is PaymentStatus.WAITING_PAYMENT

    caught_up = await service.expire(
        now=wall_clock,
        network=Network.TRON,
        scanned_through=payment.expires_at + timedelta(seconds=1),
    )
    assert caught_up == 1
    expired = await service.repository.get(payment.id)
    assert expired is not None
    assert expired.status is PaymentStatus.EXPIRED
    assert [e.event_type for e in events.items].count("payment.expired") == 1


@pytest.mark.parametrize("enabled", [True, False])
async def test_watcher_expires_with_the_scanned_block_time_only_when_enabled(
    enabled: bool, caplog: pytest.LogCaptureFixture
) -> None:
    block_time = datetime(2026, 10, 22, 12, 0, tzinfo=UTC)
    provider = _Provider(Network.TRON)
    provider.scan_to = 10
    provider.block_time = block_time
    service = AsyncMock()
    service.expire.return_value = 2
    service.repository.list_confirming.return_value = []
    watcher = TransactionWatcher(
        service,
        provider,  # type: ignore[arg-type]
        _FakeCursorRepository(),
        expire_payments=enabled,
    )

    with caplog.at_level(logging.INFO):
        await watcher.scan_once()

    if enabled:
        service.expire.assert_awaited_once_with(
            network=Network.TRON, scanned_through=block_time
        )
        assert any("expired_count=2" in message for message in caplog.messages)
    else:
        service.expire.assert_not_awaited()


async def test_each_watcher_gets_its_own_sentry_scope() -> None:
    captured: list[dict[str, Any]] = []

    class _Discard(Transport):
        def capture_envelope(self, envelope: Any) -> None:
            del envelope

    def keep(event: Any, hint: Any) -> None:
        # Returning None drops the event after recording it.
        captured.append(event)

    barrier = asyncio.Barrier(2)

    class _SentryWatcher:
        def __init__(self, network: Network) -> None:
            self.provider = _Provider(network)
            self.state = WatcherState(network)

        async def scan_once(self) -> int:
            sentry_sdk.add_breadcrumb(category="rpc", message=f"call {self.provider.network}")
            await barrier.wait()
            sentry_sdk.capture_message(f"failure on {self.provider.network}")
            await asyncio.Event().wait()
            return 0

    sentry_sdk.init(
        dsn="https://public@sentry.invalid/1",
        transport=_Discard,
        default_integrations=False,
        send_client_reports=False,
        before_send=keep,
    )
    try:
        worker = WatcherWorker(  # type: ignore[list-item]
            [_SentryWatcher(Network.BSC), _SentryWatcher(Network.POLYGON)],
            interval_seconds=60,
        )
        task = asyncio.create_task(worker.run())
        for _ in range(100):
            if len(captured) == 2:
                break
            await asyncio.sleep(0.01)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    finally:
        sentry_sdk.get_client().close()
        sentry_sdk.get_global_scope().set_client(None)

    assert len(captured) == 2
    for event in captured:
        network = event["tags"]["network"]
        crumbs = [crumb["message"] for crumb in event["breadcrumbs"]["values"]]
        assert crumbs == [f"call {network}"]
        assert event["message"] == f"failure on {network}"
        assert event["tags"]["scan_id"]


def _behind_watcher(cursor: int) -> tuple[TransactionWatcher, _Provider, _FakeCursorRepository]:
    """A BSC watcher whose provider scans real ranges below a moving safe head."""
    provider = _Provider(Network.BSC)
    provider.head_safety = 12
    provider.max_blocks_per_scan = 20
    cursors = _FakeCursorRepository()
    cursors.cursors[Network.BSC] = cursor
    service = AsyncMock()
    service.repository.list_confirming.return_value = []
    watcher = TransactionWatcher(
        service,
        provider,  # type: ignore[arg-type]
        cursors,
    )
    return watcher, provider, cursors


async def test_watcher_behind_scans_again_at_once_until_caught_up(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # BSC makes ~133 blocks a minute. Sleeping 5 s after every 20-block scan
    # let the cursor fall ~10 blocks a minute further behind (lag ~2300).
    sleeps: list[float] = []
    monkeypatch.setattr(asyncio, "sleep", _cancel_after(sleeps, 4))
    watcher, provider, cursors = _behind_watcher(cursor=900)
    worker = WatcherWorker([watcher], interval_seconds=5)

    await _run_until_cancelled(worker)

    # Safe head 988: 900 -> 920 -> 940 -> 960 still leave a full scan waiting;
    # 980 leaves 8 blocks, so the watcher is caught up and sleeps again.
    assert [save for _, save in cursors.saves] == [920, 940, 960, 980]
    assert sleeps == [0, 0, 0, 5]


async def test_errors_keep_their_backoff_while_behind(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sleeps: list[float] = []
    monkeypatch.setattr(asyncio, "sleep", _cancel_after(sleeps, 3))
    watcher, provider, _ = _behind_watcher(cursor=100)
    provider.error = TransientRpcError("BSC RPC HTTP 429 from rpc.example (eth_getBlockByNumber)")
    worker = WatcherWorker([watcher], interval_seconds=5, backoff_initial_seconds=15)

    await _run_until_cancelled(worker)

    assert sleeps == [15, 30, 60]


async def test_scan_that_did_not_advance_never_skips_the_sleep(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    sleeps: list[float] = []
    monkeypatch.setattr(asyncio, "sleep", _cancel_after(sleeps, 2))
    watcher, provider, _ = _behind_watcher(cursor=100)
    provider.head_safety = None  # reports a backlog, but scans nothing
    provider.last_safe_head_block = 988
    worker = WatcherWorker([watcher], interval_seconds=5)

    await _run_until_cancelled(worker)

    assert sleeps == [5, 5]


class _Clock:
    def __init__(self, now: datetime) -> None:
        self.now = now

    def __call__(self) -> datetime:
        return self.now


async def test_health_tells_a_watcher_catching_up_from_a_stuck_one() -> None:
    clock = _Clock(datetime(2026, 10, 23, 6, 0, tzinfo=UTC))
    watcher, provider, _ = _behind_watcher(cursor=10_000)
    watcher._clock = clock
    provider.max_blocks_per_scan = 100
    provider.latest = 12_000
    provider.block_time = clock.now - timedelta(hours=1)  # still stalled
    worker = WatcherWorker([watcher], stall_alert_seconds=600, clock=clock)

    async def scan_after(seconds: float) -> None:
        clock.now += timedelta(seconds=seconds)
        provider.latest += round(seconds * 133 / 60)
        await worker._run_scan(watcher)

    for _ in range(6):
        await scan_after(10)

    status = worker.status()[0]
    assert status["status"] == "stalled"
    assert status["catching_up"] is True
    lag_change = status["lag_change_per_minute"]
    assert isinstance(lag_change, int) and lag_change < 0

    # The RPC starts failing: the cursor stops while the head moves on.
    provider.error = HistoryUnavailableError("pruned")
    for _ in range(3):
        await scan_after(60)

    status = worker.status()[0]
    assert status["status"] == "stalled"
    assert status["catching_up"] is False
    lag_change = status["lag_change_per_minute"]
    assert isinstance(lag_change, int) and lag_change > 0


async def test_a_caught_up_watcher_is_not_catching_up() -> None:
    clock = _Clock(datetime(2026, 10, 23, 6, 0, tzinfo=UTC))
    watcher, provider, _ = _behind_watcher(cursor=975)
    watcher._clock = clock
    worker = WatcherWorker([watcher], clock=clock)

    for _ in range(3):
        clock.now += timedelta(seconds=5)
        provider.latest += 11
        provider.block_time = clock.now
        await worker._run_scan(watcher)

    status = worker.status()[0]
    assert status["status"] == "ok"
    assert status["catching_up"] is False


async def test_watcher_alerts_group_by_condition_and_network_not_by_numbers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Production: the stall alert embedded cursor, head, lag and age, so
    # GlitchTip opened a new issue every 5 minutes (CRYPTO-IPG-3..R).
    captured: list[dict[str, Any]] = []

    class _Discard(Transport):
        def capture_envelope(self, envelope: Any) -> None:
            del envelope

    def keep(event: Any, hint: Any) -> None:
        captured.append(event)

    now = datetime(2026, 10, 23, 6, 0, tzinfo=UTC)
    provider = _Provider(Network.BSC)
    provider.error = HistoryUnavailableError("BSC RPC cannot serve block 129265487")
    provider.latest = 129_267_427
    cursors = _FakeCursorRepository()
    cursors.cursors[Network.BSC] = 129_265_486
    watcher = TransactionWatcher(
        service=AsyncMock(),  # type: ignore[arg-type]
        provider=provider,  # type: ignore[arg-type]
        cursor_repository=cursors,
    )
    watcher.state.started_at = now - timedelta(minutes=30)
    clock = _Clock(now)
    worker = WatcherWorker(
        [watcher], stall_alert_seconds=600, error_log_cooldown_seconds=0, clock=clock
    )

    sentry_sdk.init(
        dsn="https://public@sentry.invalid/1",
        transport=_Discard,
        default_integrations=False,
        integrations=[LoggingIntegration(level=None, event_level=logging.WARNING)],
        send_client_reports=False,
        before_send=keep,
    )
    try:
        with watcher_scope("BSC"):
            for _ in range(2):
                clock.now += timedelta(minutes=5)
                provider.latest += 665
                await worker._run_scan(watcher)
            provider.error = None
            provider.scan_to = 129_267_000
            provider.block_time = clock.now
            await worker._run_scan(watcher)
    finally:
        sentry_sdk.get_client().close()
        sentry_sdk.get_global_scope().set_client(None)

    def events(alert: str) -> list[dict[str, Any]]:
        return [event for event in captured if event["tags"].get("alert") == alert]

    stalled = events("watcher-stalled")
    assert len(stalled) == 2
    assert [event["fingerprint"] for event in stalled] == [["watcher-stalled", "BSC"]] * 2
    messages = [event["logentry"]["formatted"] for event in stalled]
    assert messages[0] != messages[1]
    assert "lag 2606 blocks" in messages[0] and "lag 3271 blocks" in messages[1]
    assert [event["extra"]["head"] for event in stalled] == [129_268_092, 129_268_757]
    assert all(event["extra"]["cursor"] == 129_265_486 for event in stalled)
    assert all(event["tags"]["network"] == "BSC" for event in stalled)
    assert all(event["tags"]["catching_up"] == "False" for event in stalled)
    # The Sentry budget keys on the same fingerprint, not on the numbers.
    assert len({event_fingerprint(event) for event in stalled}) == 1

    history = events("watcher-history-unavailable")
    assert len(history) == 2
    assert all(event["fingerprint"] == ["watcher-history-unavailable", "BSC"] for event in history)
    assert event_fingerprint(history[0]) != event_fingerprint(stalled[0])

    recovered = events("watcher-recovered")
    assert len(recovered) == 1
    assert recovered[0]["fingerprint"] == ["watcher-recovered", "BSC"]


class _CapturedEvents:
    """Sentry with its default logging levels: ERROR records become events."""

    def __init__(self) -> None:
        self.events: list[dict[str, Any]] = []

    def __enter__(self) -> "_CapturedEvents":
        class _Discard(Transport):
            def capture_envelope(self, envelope: Any) -> None:
                del envelope

        def keep(event: Any, hint: Any) -> None:
            self.events.append(event)

        sentry_sdk.init(
            dsn="https://public@sentry.invalid/1",
            transport=_Discard,
            default_integrations=False,
            integrations=[LoggingIntegration()],
            send_client_reports=False,
            before_send=keep,
        )
        return self

    def __exit__(self, *exc: object) -> None:
        sentry_sdk.get_client().close()
        sentry_sdk.get_global_scope().set_client(None)

    def stalled(self) -> list[dict[str, Any]]:
        return [e for e in self.events if e.get("tags", {}).get("alert") == "watcher-stalled"]


def _catching_up_worker() -> tuple[TransactionWatcher, _Provider, WatcherWorker, _Clock]:
    clock = _Clock(datetime(2026, 10, 23, 6, 0, tzinfo=UTC))
    watcher, provider, _ = _behind_watcher(cursor=10_000)
    watcher._clock = clock
    provider.max_blocks_per_scan = 100
    provider.latest = 12_000
    provider.block_time = clock.now - timedelta(hours=1)  # stalled the whole time
    worker = WatcherWorker(
        [watcher], stall_alert_seconds=600, error_log_cooldown_seconds=300, clock=clock
    )
    return watcher, provider, worker, clock


async def _scan_after(
    worker: WatcherWorker,
    watcher: TransactionWatcher,
    provider: _Provider,
    clock: _Clock,
    seconds: float,
) -> None:
    clock.now += timedelta(seconds=seconds)
    provider.latest += round(seconds * 133 / 60)
    await worker._run_scan(watcher)


async def test_stall_while_catching_up_is_a_warning_without_a_sentry_event(
    caplog: pytest.LogCaptureFixture,
) -> None:
    # Owner decision: a watcher shrinking its lag on its own needs time, not an
    # operator, so it must not open a GlitchTip issue; health still says 503.
    watcher, provider, worker, clock = _catching_up_worker()

    with _CapturedEvents() as sentry, caplog.at_level(logging.WARNING), watcher_scope("BSC"):
        for _ in range(6):
            await _scan_after(worker, watcher, provider, clock, 10)

    stall_logs = [r for r in caplog.records if "is stalled" in r.getMessage()]
    assert stall_logs, "the stall is still logged"
    assert all(r.levelno == logging.WARNING and r.exc_info is None for r in stall_logs)
    assert len(stall_logs) == 1  # throttled like the error
    assert sentry.stalled() == []
    status = worker.status()[0]
    assert status["status"] == "stalled"
    assert status["catching_up"] is True


async def test_watcher_that_stops_catching_up_alerts_at_once(
    caplog: pytest.LogCaptureFixture,
) -> None:
    # The warnings while catching up must not start the error's cooldown.
    watcher, provider, worker, clock = _catching_up_worker()

    with _CapturedEvents() as sentry, caplog.at_level(logging.WARNING), watcher_scope("BSC"):
        for _ in range(6):
            await _scan_after(worker, watcher, provider, clock, 10)
        assert sentry.stalled() == []
        provider.error = TransientRpcError("BSC RPC HTTP 503 from rpc.example")
        await _scan_after(worker, watcher, provider, clock, 10)

    errors = [
        r.getMessage()
        for r in caplog.records
        if r.levelno == logging.ERROR and "is stalled" in r.getMessage()
    ]
    assert len(errors) == 1
    assert "not catching up" in errors[0]
    events = sentry.stalled()
    assert len(events) == 1
    assert events[0]["fingerprint"] == ["watcher-stalled", "BSC"]
    assert events[0]["tags"]["catching_up"] == "False"
    assert worker.status()[0]["catching_up"] is False


async def test_watcher_whose_lag_grows_without_failures_is_an_error(
    caplog: pytest.LogCaptureFixture,
) -> None:
    watcher, provider, worker, clock = _catching_up_worker()
    provider.max_blocks_per_scan = 5  # scans fine but slower than the chain

    with _CapturedEvents() as sentry, caplog.at_level(logging.WARNING), watcher_scope("BSC"):
        for _ in range(3):
            await _scan_after(worker, watcher, provider, clock, 10)

    errors = [r for r in caplog.records if r.levelno == logging.ERROR]
    assert len(errors) == 1 and "not catching up" in errors[0].getMessage()
    assert len(sentry.stalled()) == 1
    assert worker.status()[0]["consecutive_failures"] == 0


async def test_first_scan_after_a_restart_behind_the_chain_does_not_alert(
    caplog: pytest.LogCaptureFixture,
) -> None:
    # One scan gives no lag trend yet; the next follows at once while behind.
    watcher, provider, worker, clock = _catching_up_worker()

    with _CapturedEvents() as sentry, caplog.at_level(logging.WARNING), watcher_scope("BSC"):
        delay = await worker._run_scan(watcher)

    assert delay == 0
    assert not any(r.levelno >= logging.ERROR for r in caplog.records)
    assert any("lag trend not known yet" in m for m in caplog.messages)
    assert sentry.stalled() == []


class _CountingRepository(InMemoryPaymentRepository):
    """Counts the per-transfer lookups a scan makes."""

    def __init__(self) -> None:
        super().__init__()
        self.per_transfer_lookups = 0

    async def find_by_target(self, network: Network, address: str) -> Any:
        self.per_transfer_lookups += 1
        return await super().find_by_target(network, address)

    async def find_by_transaction(self, network: Network, tx_hash: str) -> Any:
        self.per_transfer_lookups += 1
        return await super().find_by_transaction(network, tx_hash)


async def test_scan_does_not_query_the_database_once_per_unrelated_transfer() -> None:
    # CRYPTO-IPG-13: a 100-block BSC scan carries ~10,000 transfers. Two
    # database lookups for each of them took longer than BSC needs to make
    # those blocks, so the watcher fell further behind the chain on every scan.
    provider = _Provider(Network.BSC)
    repository = _CountingRepository()
    service = PaymentService(
        repository=repository,
        providers={provider.network: provider},
        events=InMemoryEventPublisher(),
        payment_base_url="https://gateway.example/pay",
    )
    payment = await _create_payment(service, Network.BSC, "5")
    unrelated = [
        _transfer(Network.BSC, f"0x{index:040x}", "1", f"0x{index:064x}") for index in range(1_000)
    ]
    # Node answers carry lower-case addresses; the stored target is checksummed.
    paid = _transfer(Network.BSC, payment.wallet_address.lower(), "5", "tx-paid")
    provider.transactions = [*unrelated, paid]
    provider.scan_to = 150
    watcher = TransactionWatcher(service, provider)  # type: ignore[arg-type]

    handled = await watcher.scan_once(after_block=130)

    assert handled == 1
    stored = await repository.get(payment.id)
    assert stored is not None
    assert stored.status is PaymentStatus.CONFIRMING
    # Only the transfer to our own deposit address is looked up one by one
    # (a few lookups while it is recorded), not the 1,000 unrelated ones.
    assert repository.per_transfer_lookups < 10
