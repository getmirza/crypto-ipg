import asyncio

import pytest
from app.application.watcher import WatcherWorker
from app.domain.payment import Network


class _Provider:
    def __init__(self, network: Network) -> None:
        self.network = network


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
