from __future__ import annotations

import hashlib
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any, NoReturn, cast
from uuid import NAMESPACE_URL, uuid5

import httpx
from bip_utils import TrxAddrDecoder

from app.domain.payment import BlockchainTransaction, Network
from app.infrastructure.evm_rpc import TRANSFER_TOPIC
from app.infrastructure.rpc_endpoints import RpcEndpointPool, parse_rpc_urls
from app.infrastructure.rpc_errors import (
    HistoryUnavailableError,
    NodeBehindError,
    RpcResponseError,
    TransientRpcError,
    endpoint_label,
    is_history_unavailable_message,
    is_transient_http_status,
    is_transient_rpc_message,
)

_BASE58_ALPHABET = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"


@dataclass(frozen=True, slots=True)
class TronTokenContract:
    address: str
    decimals: int


def _tron_address_from_topic(topic: str) -> str:
    payload = bytes.fromhex("41" + topic.removeprefix("0x")[-40:])
    checksum = hashlib.sha256(hashlib.sha256(payload).digest()).digest()[:4]
    number = int.from_bytes(payload + checksum)
    encoded = ""
    while number:
        number, remainder = divmod(number, 58)
        encoded = _BASE58_ALPHABET[remainder] + encoded
    leading_zeroes = len(payload + checksum) - len((payload + checksum).lstrip(b"\0"))
    return "1" * leading_zeroes + encoded


class TronRpcGateway:
    def __init__(
        self,
        *,
        rpc_url: str | Sequence[str],
        tokens: dict[str, TronTokenContract],
        api_key: str | None = None,
        client: httpx.AsyncClient | None = None,
        max_blocks_per_scan: int = 100,
        history_unavailable_after_blocks: int = 1000,
        failover_cooldown_seconds: float = 60.0,
    ) -> None:
        self.endpoints = RpcEndpointPool(
            [url.rstrip("/") for url in parse_rpc_urls(rpc_url)],
            name=Network.TRON.value,
            cooldown_seconds=failover_cooldown_seconds,
        )
        self.api_key = api_key
        self.client = client or httpx.AsyncClient(timeout=20)
        self.tokens = {
            symbol.upper(): TronTokenContract(config.address, config.decimals)
            for symbol, config in tokens.items()
        }
        self.contracts_by_hex = {
            TrxAddrDecoder.DecodeAddr(config.address).hex().lower(): (
                symbol.upper(),
                config,
            )
            for symbol, config in tokens.items()
        }
        self.supported_contract_addresses = {
            config.address for config in tokens.values()
        } | {
            f"41{contract_hex}" for contract_hex in self.contracts_by_hex
        }
        self.max_blocks_per_scan = max_blocks_per_scan
        self.history_unavailable_after_blocks = history_unavailable_after_blocks
        self.last_scanned_block: int | None = None
        self.last_scanned_block_time: datetime | None = None
        self.last_head_block: int | None = None
        # Newest solid block the last scan was allowed to read.
        self.last_safe_head_block: int | None = None

    @property
    def rpc_url(self) -> str:
        return self.endpoints.primary

    @property
    def last_rpc_endpoint(self) -> str | None:
        return self.endpoints.last_endpoint

    def _headers(self, url: str) -> dict[str, str] | None:
        # The API key belongs to the primary provider; fallbacks never see it.
        if self.api_key and url == self.endpoints.primary:
            return {"TRON-PRO-API-KEY": self.api_key}
        return None

    async def _post(self, url: str, path: str, payload: dict[str, Any]) -> dict[str, Any]:
        host = endpoint_label(url)
        try:
            response = await self.client.post(
                f"{url}{path}", json=payload, headers=self._headers(url)
            )
            response.raise_for_status()
        except httpx.HTTPStatusError as exc:
            status_code = exc.response.status_code
            message = f"TRON RPC HTTP {status_code} from {host} ({path})"
            # Not chained: httpx puts the full URL, which can hold an API key,
            # in its message.
            if is_transient_http_status(status_code):
                raise TransientRpcError(message) from None
            raise RpcResponseError(message) from None
        except httpx.RequestError as exc:
            raise TransientRpcError(
                f"TRON RPC request failed ({host}, {path}): {type(exc).__name__}: {exc}"
            ) from exc
        try:
            body = cast(dict[str, Any], response.json())
        except ValueError as exc:
            raise TransientRpcError(
                f"TRON RPC {host} returned a non-JSON response ({path})"
            ) from exc
        error = body.get("Error") or body.get("error")
        if error:
            message = f"TRON RPC error from {host} ({path}): {error}"
            if is_history_unavailable_message(str(error)):
                raise HistoryUnavailableError(message)
            if is_transient_rpc_message(str(error)):
                raise TransientRpcError(message)
            raise RpcResponseError(message)
        return body

    async def _latest_block_on(self, url: str) -> int:
        block = await self._post(url, "/wallet/getnowblock", {})
        return int(block["block_header"]["raw_data"]["number"])

    async def _latest_solid_block_on(self, url: str) -> int:
        block = await self._post(url, "/walletsolidity/getnowblock", {})
        return int(block["block_header"]["raw_data"]["number"])

    async def latest_block(self) -> int:
        return await self.endpoints.call(self._latest_block_on)

    async def latest_solid_block(self) -> int:
        return await self.endpoints.call(self._latest_solid_block_on)

    async def scan(
        self, network: Network, after_block: int | None
    ) -> list[BlockchainTransaction]:
        if network is not Network.TRON:
            raise ValueError("network does not match TRON gateway")

        async def scan_on(url: str) -> list[BlockchainTransaction]:
            return await self._scan_on(url, after_block)

        return await self.endpoints.call(scan_on)

    async def _scan_on(
        self, url: str, after_block: int | None
    ) -> list[BlockchainTransaction]:
        latest = await self._latest_block_on(url)
        solid = await self._latest_solid_block_on(url)
        # Load-balanced public endpoints can answer the two head calls from
        # different backends, so the head may come back below the solid head.
        # A solid block is never ahead of the real head; trust the solid head
        # as a floor so confirmations stay positive (CRYPTO-IPG-12).
        latest = max(latest, solid)
        self.last_head_block = latest
        self.last_safe_head_block = solid
        start = solid if after_block is None else after_block + 1
        end = min(solid, start + self.max_blocks_per_scan - 1)
        found: list[BlockchainTransaction] = []
        last_processed = after_block
        last_block_time: datetime | None = None
        for block_number in range(start, end + 1):
            block = await self._post(
                url,
                "/walletsolidity/getblockbynum",
                {"num": block_number, "visible": True},
            )
            if not block.get("block_header"):
                if block_number == start:
                    self._raise_missing_block(url, block_number, solid)
                break
            timestamp = datetime.fromtimestamp(
                int(block["block_header"]["raw_data"]["timestamp"]) / 1000, UTC
            )
            confirmations = latest - block_number + 1
            for transaction in block.get("transactions", []):
                found.extend(
                    await self._decode_transaction(
                        url,
                        transaction,
                        block_number=block_number,
                        confirmations=confirmations,
                        observed_at=timestamp,
                    )
                )
            last_processed = block_number
            last_block_time = timestamp
        self.last_scanned_block = last_processed
        if last_block_time is not None:
            self.last_scanned_block_time = last_block_time
        return found

    def _raise_missing_block(self, url: str, block_number: int, solid: int) -> NoReturn:
        # The endpoint reported this block as solid, so an empty answer is a
        # lagging or pruned node; returning nothing would freeze the cursor.
        message = (
            f"TRON RPC {endpoint_label(url)} returned no block {block_number} "
            f"although its solid head is {solid}"
        )
        if solid - block_number > self.history_unavailable_after_blocks:
            raise HistoryUnavailableError(message)
        raise NodeBehindError(message)

    async def _decode_transaction(
        self,
        url: str,
        transaction: dict[str, Any],
        *,
        block_number: int,
        confirmations: int,
        observed_at: datetime,
    ) -> list[BlockchainTransaction]:
        tx_hash = transaction["txID"]
        decoded: list[BlockchainTransaction] = []
        for contract in transaction.get("raw_data", {}).get("contract", []):
            if contract.get("type") != "TransferContract":
                continue
            value = contract["parameter"]["value"]
            decoded.append(
                self._transaction(
                    tx_hash=tx_hash,
                    from_address=value["owner_address"],
                    to_address=value["to_address"],
                    amount=Decimal(value["amount"]) / Decimal(10**6),
                    currency="TRX",
                    confirmations=confirmations,
                    block_number=block_number,
                    observed_at=observed_at,
                )
            )
        if not self.tokens or not self._calls_supported_token(transaction):
            return decoded
        info = await self._transaction_info_on(url, tx_hash, block_number)
        for log in info.get("log", []):
            topics = log.get("topics", [])
            event_topic = topics[0].lower().removeprefix("0x") if topics else ""
            if event_topic != TRANSFER_TOPIC.removeprefix("0x"):
                continue
            contract_hex = log.get("address", "").lower().removeprefix("41")
            contract_data = self.contracts_by_hex.get(contract_hex)
            if contract_data is None or len(topics) < 3:
                continue
            symbol, token = contract_data
            decoded.append(
                self._transaction(
                    tx_hash=tx_hash,
                    from_address=_tron_address_from_topic(topics[1]),
                    to_address=_tron_address_from_topic(topics[2]),
                    amount=Decimal(int(log["data"], 16))
                    / Decimal(10**token.decimals),
                    currency=symbol,
                    confirmations=confirmations,
                    block_number=block_number,
                    observed_at=observed_at,
                )
            )
        return decoded

    def _calls_supported_token(self, transaction: dict[str, Any]) -> bool:
        for contract in transaction.get("raw_data", {}).get("contract", []):
            if contract.get("type") != "TriggerSmartContract":
                continue
            address = (
                contract.get("parameter", {})
                .get("value", {})
                .get("contract_address", "")
            )
            if address in self.supported_contract_addresses:
                return True
        return False

    async def _transaction_info_on(
        self, url: str, tx_hash: str, block_number: int | None
    ) -> dict[str, Any]:
        info = await self._post(url, "/walletsolidity/gettransactioninfobyid", {"value": tx_hash})
        if not info:
            # The transaction sits in a block this node reported as solid; an
            # empty answer is a lagging node and must not hide a token transfer.
            raise NodeBehindError(
                f"TRON RPC {endpoint_label(url)} has no info for {tx_hash} "
                f"(block {block_number})"
            )
        return info

    async def confirmations(self, network: Network, tx_hash: str) -> int:
        async def confirmations_on(url: str) -> int:
            info = await self._post(
                url, "/walletsolidity/gettransactioninfobyid", {"value": tx_hash}
            )
            if "blockNumber" not in info:
                return 0
            latest = await self._latest_block_on(url)
            return max(0, latest - int(info["blockNumber"]) + 1)

        return await self.endpoints.call(confirmations_on)

    async def estimate_fee(
        self, network: Network, currency: str, amount: Decimal
    ) -> Decimal:
        del network, amount
        # TRON fees depend on the account's bandwidth/energy. This conservative
        # estimate is denominated in TRX and can be overridden by a fee service.
        return Decimal("30") if currency.upper() in self.tokens else Decimal("0.1")

    async def transaction_exists(
        self, network: Network, transaction: BlockchainTransaction
    ) -> bool:
        if network is not Network.TRON:
            return False

        async def info_on(url: str) -> dict[str, Any]:
            return await self._transaction_info_on(
                url, transaction.tx_hash, transaction.block_number
            )

        info = await self.endpoints.call(info_on)
        receipt = info.get("receipt", {})
        return bool(receipt.get("result", "SUCCESS") == "SUCCESS")

    @staticmethod
    def _transaction(
        *,
        tx_hash: str,
        from_address: str,
        to_address: str,
        amount: Decimal,
        currency: str,
        confirmations: int,
        block_number: int,
        observed_at: datetime,
    ) -> BlockchainTransaction:
        return BlockchainTransaction(
            id=uuid5(NAMESPACE_URL, f"TRON:{tx_hash}:{currency}"),
            tx_hash=tx_hash,
            network=Network.TRON,
            from_address=from_address,
            to_address=to_address,
            amount=amount,
            currency=currency,
            confirmations=confirmations,
            block_number=block_number,
            observed_at=observed_at,
        )
