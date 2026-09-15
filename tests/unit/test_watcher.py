import asyncio
import logging
from unittest.mock import AsyncMock

import pytest
from app.application.watcher import TransactionWatcher, WatcherWorker
from app.domain.payment import Network
from app.infrastructure.rpc_errors import CursorStaleError, TransientRpcError


class _Provider:
    def __init__(self, network: Network) -> None:
        self.network = network
        self.last_scanned_block: int | None = None
        self.latest = 1_000

    async def latest_block(self) -> int:
        return self.latest


class _BlockedWatcher:
    provider = _Provider(Network.ETHEREUM)

    async def scan_once(self) -> int:
        await asyncio.Event().wait()
        return 0


class _ObservableWatcher:
    provider = _Provider(Network.BSC)

    def __init__(self) -> None:
        self.scanned = asyncio.Event()

    async def scan_once(self) -> int:
        self.scanned.set()
        return 0


class _FakeCursorRepository:
    def __init__(self) -> None:
        self.cursors: dict[Network, int | None] = {}
        self.resets: list[tuple[Network, int | None]] = []

    async def get(self, network: Network) -> int | None:
        return self.cursors.get(network)

    async def save(self, network: Network, block_number: int) -> None:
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
        self.error = error
        self.calls = 0
        self.cursor_repository = _FakeCursorRepository()

    async def scan_once(self) -> int:
        self.calls += 1
        raise self.error

    async def reset_cursor_near_tip(self, *, safety_blocks: int) -> int:
        reset_to = max(0, self.provider.latest - safety_blocks)
        await self.cursor_repository.reset(self.provider.network, reset_to)
        return reset_to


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

    async def fake_sleep(delay: float) -> None:
        sleeps.append(delay)
        if len(sleeps) >= 2:
            raise asyncio.CancelledError

    monkeypatch.setattr(asyncio, "sleep", fake_sleep)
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
        task = asyncio.create_task(worker.run())
        with pytest.raises(asyncio.CancelledError):
            await task

    assert sleeps[:2] == [15, 30]
    assert any("Transient RPC failure" in message for message in caplog.messages)
    assert not any(
        record.exc_info for record in caplog.records if record.levelno >= logging.ERROR
    )


async def test_cursor_stale_resets_near_tip(
    caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    sleeps: list[float] = []

    async def fake_sleep(delay: float) -> None:
        sleeps.append(delay)
        raise asyncio.CancelledError

    monkeypatch.setattr(asyncio, "sleep", fake_sleep)
    watcher = _FailingWatcher(
        Network.ETHEREUM,
        CursorStaleError("block range extends beyond current head"),
    )
    watcher.cursor_repository.cursors[Network.ETHEREUM] = 50
    worker = WatcherWorker(  # type: ignore[list-item]
        [watcher],
        interval_seconds=5,
        cursor_reorg_safety_blocks=32,
    )

    with caplog.at_level(logging.WARNING):
        task = asyncio.create_task(worker.run())
        with pytest.raises(asyncio.CancelledError):
            await task

    assert watcher.cursor_repository.resets == [(Network.ETHEREUM, 968)]
    assert watcher.cursor_repository.cursors[Network.ETHEREUM] == 968
    assert any("Reset stale ETHEREUM cursor" in message for message in caplog.messages)
    assert sleeps == [5]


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
