import pytest
from app.config import _watcher_int


def test_per_network_scan_size_overrides_the_global_setting(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("WATCHER_MAX_BLOCKS_PER_SCAN", "30")
    monkeypatch.setenv("BSC_MAX_BLOCKS_PER_SCAN", "100")
    monkeypatch.setenv("POLYGON_MAX_BLOCKS_PER_SCAN", "")  # empty in .env = unset

    assert _watcher_int("BSC", "MAX_BLOCKS_PER_SCAN", "20") == 100
    assert _watcher_int("POLYGON", "MAX_BLOCKS_PER_SCAN", "20") == 30
    assert _watcher_int("ETHEREUM", "MAX_BLOCKS_PER_SCAN", "20") == 30


def test_watcher_setting_falls_back_to_the_default(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("WATCHER_BLOCK_FETCH_CONCURRENCY", raising=False)
    monkeypatch.delenv("BSC_BLOCK_FETCH_CONCURRENCY", raising=False)

    assert _watcher_int("BSC", "BLOCK_FETCH_CONCURRENCY", "8") == 8


def test_bsc_scans_100_blocks_unless_told_otherwise(monkeypatch: pytest.MonkeyPatch) -> None:
    # Owner decision: BSC needs 100-block scans even when the global value is
    # set back to 20 for the other chains.
    monkeypatch.setenv("WATCHER_MAX_BLOCKS_PER_SCAN", "20")
    monkeypatch.delenv("BSC_MAX_BLOCKS_PER_SCAN", raising=False)
    assert _watcher_int("BSC", "MAX_BLOCKS_PER_SCAN", "20", chain_default="100") == 100

    monkeypatch.setenv("BSC_MAX_BLOCKS_PER_SCAN", "50")
    assert _watcher_int("BSC", "MAX_BLOCKS_PER_SCAN", "20", chain_default="100") == 50
