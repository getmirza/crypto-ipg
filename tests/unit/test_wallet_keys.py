import os
from pathlib import Path

import pytest
from app.domain.payment import Network
from app.infrastructure.wallets import (
    FileSeedSource,
    HDAddressDeriver,
    PreferVaultSeedSource,
)


class SeedSource:
    def __init__(self, value: str | None = None, error: Exception | None = None) -> None:
        self.value = value
        self.error = error
        self.calls = 0

    async def get_mnemonic(self) -> str:
        self.calls += 1
        if self.error:
            raise self.error
        assert self.value is not None
        return self.value


async def test_file_seed_is_created_once_with_private_permissions(tmp_path: Path) -> None:
    path = tmp_path / "wallet" / "mnemonic"
    source = FileSeedSource(path)

    first = await source.get_mnemonic()
    second = await source.get_mnemonic()

    assert first == second
    assert len(first.split()) in {12, 15, 18, 21, 24}
    assert os.stat(path).st_mode & 0o077 == 0


async def test_vault_is_preferred_and_file_fallback_is_available() -> None:
    vault = SeedSource(error=ConnectionError("vault unavailable"))
    fallback = SeedSource(value="fallback seed")
    source = PreferVaultSeedSource(vault=vault, fallback=fallback)

    assert await source.get_mnemonic() == "fallback seed"
    assert vault.calls == 1
    assert fallback.calls == 1


def test_hd_derivation_creates_real_chain_addresses() -> None:
    mnemonic = (
        "abandon abandon abandon abandon abandon abandon abandon abandon "
        "abandon abandon abandon about"
    )
    deriver = HDAddressDeriver(mnemonic)

    ethereum = deriver.derive(Network.ETHEREUM, 0)
    bsc = deriver.derive(Network.BSC, 0)
    tron = deriver.derive(Network.TRON, 0)

    assert ethereum == "0x9858EfFD232B4033E47d90003D41EC34EcaEda94"
    assert bsc == ethereum
    assert tron.startswith("T")
    assert len(tron) == 34


def test_negative_derivation_index_is_rejected() -> None:
    deriver = HDAddressDeriver(
        "abandon abandon abandon abandon abandon abandon abandon abandon "
        "abandon abandon abandon about"
    )
    with pytest.raises(ValueError, match="index"):
        deriver.derive(Network.TRON, -1)
