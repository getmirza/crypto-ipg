from __future__ import annotations

import hashlib
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any, cast
from uuid import NAMESPACE_URL, uuid5

import httpx
from bip_utils import TrxAddrDecoder

from app.domain.payment import BlockchainTransaction, Network
from app.infrastructure.evm_rpc import TRANSFER_TOPIC
from app.infrastructure.rpc_errors import (
    CursorStaleError,
    TransientRpcError,
    is_cursor_stale_message,
    is_transient_http_status,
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
        rpc_url: str,
        tokens: dict[str, TronTokenContract],
        api_key: str | None = None,
        client: httpx.AsyncClient | None = None,
        max_blocks_per_scan: int = 100,
    ) -> None:
        headers = {"TRON-PRO-API-KEY": api_key} if api_key else None
        self.rpc_url = rpc_url.rstrip("/")
        self.client = client or httpx.AsyncClient(
            headers=headers, timeout=20
        )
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
        self.last_scanned_block: int | None = None

    async def _post(self, path: str, payload: dict[str, Any]) -> dict[str, Any]:
        try:
            response = await self.client.post(f"{self.rpc_url}{path}", json=payload)
            response.raise_for_status()
        except httpx.HTTPStatusError as exc:
            status_code = exc.response.status_code
            if is_transient_http_status(status_code):
                raise TransientRpcError(f"TRON RPC HTTP {status_code}") from exc
            raise
        except httpx.RequestError as exc:
            raise TransientRpcError(f"TRON RPC request failed: {exc}") from exc
        body = cast(dict[str, Any], response.json())
        error = body.get("Error") or body.get("error")
        if error:
            message = f"TRON RPC error: {error}"
            if is_cursor_stale_message(str(error)):
                raise CursorStaleError(message)
            raise RuntimeError(message)
        return body

    async def latest_block(self) -> int:
        block = await self._post("/wallet/getnowblock", {})
        return int(block["block_header"]["raw_data"]["number"])

    async def latest_solid_block(self) -> int:
        block = await self._post("/walletsolidity/getnowblock", {})
        return int(block["block_header"]["raw_data"]["number"])

    async def scan(
        self, network: Network, after_block: int | None
    ) -> list[BlockchainTransaction]:
        if network is not Network.TRON:
            raise ValueError("network does not match TRON gateway")
        latest = await self.latest_block()
        solid = await self.latest_solid_block()
        start = solid if after_block is None else after_block + 1
        end = min(solid, start + self.max_blocks_per_scan - 1)
        found: list[BlockchainTransaction] = []
        last_processed = after_block
        for block_number in range(start, end + 1):
            block = await self._post(
                "/walletsolidity/getblockbynum",
                {"num": block_number, "visible": True},
            )
            if not block.get("block_header"):
                break
            timestamp = datetime.fromtimestamp(
                int(block["block_header"]["raw_data"]["timestamp"]) / 1000, UTC
            )
            confirmations = latest - block_number + 1
            for transaction in block.get("transactions", []):
                found.extend(
                    await self._decode_transaction(
                        transaction,
                        block_number=block_number,
                        confirmations=confirmations,
                        observed_at=timestamp,
                    )
                )
            last_processed = block_number
        self.last_scanned_block = last_processed
        return found

    async def _decode_transaction(
        self,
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
        info = await self._post(
            "/walletsolidity/gettransactioninfobyid", {"value": tx_hash}
        )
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

    async def confirmations(self, network: Network, tx_hash: str) -> int:
        info = await self._post(
            "/walletsolidity/gettransactioninfobyid", {"value": tx_hash}
        )
        if "blockNumber" not in info:
            return 0
        return await self.latest_block() - int(info["blockNumber"]) + 1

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
        info = await self._post(
            "/walletsolidity/gettransactioninfobyid",
            {"value": transaction.tx_hash},
        )
        receipt = info.get("receipt", {})
        return receipt.get("result", "SUCCESS") == "SUCCESS" and bool(info)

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
