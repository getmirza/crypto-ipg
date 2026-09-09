from __future__ import annotations

import os
from pathlib import Path
from typing import Protocol, cast

import hvac
from bip_utils import (
    Bip39MnemonicGenerator,
    Bip39MnemonicValidator,
    Bip39SeedGenerator,
    Bip39WordsNum,
    Bip44,
    Bip44Changes,
    Bip44Coins,
)

from app.domain.payment import Network


class SeedSource(Protocol):
    async def get_mnemonic(self) -> str: ...


class FileSeedSource:
    """Protected local seed fallback; suitable for a persistent Docker volume."""

    def __init__(self, path: Path) -> None:
        self.path = path

    async def get_mnemonic(self) -> str:
        return self._load_or_create()

    def _load_or_create(self) -> str:
        self.path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        try:
            descriptor = os.open(
                self.path,
                os.O_WRONLY | os.O_CREAT | os.O_EXCL,
                0o600,
            )
        except FileExistsError:
            mnemonic = self.path.read_text(encoding="utf-8").strip()
        else:
            mnemonic = str(Bip39MnemonicGenerator().FromWordsNumber(Bip39WordsNum.WORDS_NUM_24))
            with os.fdopen(descriptor, "w", encoding="utf-8") as seed_file:
                seed_file.write(mnemonic)
                seed_file.write("\n")
            os.chmod(self.path, 0o600)
        if not Bip39MnemonicValidator().IsValid(mnemonic):
            raise ValueError("wallet seed file does not contain a valid BIP-39 mnemonic")
        if os.stat(self.path).st_mode & 0o077:
            raise PermissionError("wallet seed file must not be accessible by group or others")
        return mnemonic


class VaultSeedSource:
    def __init__(
        self,
        *,
        address: str,
        secret_path: str,
        secret_key: str = "mnemonic",
        mount_point: str = "secret",
        token: str | None = None,
        token_file: Path | None = None,
    ) -> None:
        self.address = address
        self.secret_path = secret_path
        self.secret_key = secret_key
        self.mount_point = mount_point
        self.token = token
        self.token_file = token_file

    async def get_mnemonic(self) -> str:
        return self._read()

    def _read(self) -> str:
        token = self.token
        if token is None and self.token_file:
            token = self.token_file.read_text(encoding="utf-8").strip()
        client = hvac.Client(url=self.address, token=token)
        if not client.is_authenticated():
            raise PermissionError("Vault authentication failed")
        response = client.secrets.kv.v2.read_secret_version(
            path=self.secret_path,
            mount_point=self.mount_point,
            raise_on_deleted_version=True,
        )
        mnemonic = str(response["data"]["data"][self.secret_key]).strip()
        if not Bip39MnemonicValidator().IsValid(mnemonic):
            raise ValueError("Vault wallet secret is not a valid BIP-39 mnemonic")
        return mnemonic


class PreferVaultSeedSource:
    def __init__(
        self,
        *,
        vault: SeedSource | None,
        fallback: SeedSource,
        allow_fallback: bool = True,
    ) -> None:
        self.vault = vault
        self.fallback = fallback
        self.allow_fallback = allow_fallback

    async def get_mnemonic(self) -> str:
        if self.vault is not None:
            try:
                return await self.vault.get_mnemonic()
            except Exception:
                if not self.allow_fallback:
                    raise
        return await self.fallback.get_mnemonic()


class HDAddressDeriver:
    def __init__(self, mnemonic: str) -> None:
        if not Bip39MnemonicValidator().IsValid(mnemonic):
            raise ValueError("invalid BIP-39 mnemonic")
        self.seed = Bip39SeedGenerator(mnemonic).Generate()

    def derive(self, network: Network, index: int) -> str:
        if index < 0 or index >= 2**31:
            raise ValueError("derivation index is out of range")
        coin = Bip44Coins.TRON if network is Network.TRON else Bip44Coins.ETHEREUM
        wallet = (
            Bip44.FromSeed(self.seed, coin)
            .Purpose()
            .Coin()
            .Account(0)
            .Change(Bip44Changes.CHAIN_EXT)
            .AddressIndex(index)
        )
        return cast(str, wallet.PublicKey().ToAddress())
