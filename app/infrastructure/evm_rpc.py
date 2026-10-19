from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any
from uuid import NAMESPACE_URL, uuid5

import httpx

from app.domain.payment import BlockchainTransaction, Network
from app.infrastructure.rpc_errors import (
    CursorStaleError,
    TransientRpcError,
    is_cursor_stale_message,
    is_transient_http_status,
    is_transient_rpc_message,
)

TRANSFER_TOPIC = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"


@dataclass(frozen=True, slots=True)
class TokenContract:
    address: str
    decimals: int


class EvmRpcGateway:
    def __init__(
        self,
        *,
        network: Network,
        rpc_url: str,
        tokens: dict[str, TokenContract],
        native_currency: str,
        client: httpx.AsyncClient | None = None,
        max_blocks_per_scan: int = 100,
        head_safety_blocks: int = 12,
    ) -> None:
        if network not in {Network.ETHEREUM, Network.BSC, Network.POLYGON}:
            raise ValueError("EVM gateway requires an EVM network")
        self.network = network
        self.rpc_url = rpc_url
        if head_safety_blocks < 0:
            raise ValueError("head_safety_blocks must be non-negative")
        self.tokens = {
            symbol.upper(): TokenContract(config.address.lower(), config.decimals)
            for symbol, config in tokens.items()
        }
        self.native_currency = native_currency
        self.client = client or httpx.AsyncClient(timeout=20)
        self.max_blocks_per_scan = max_blocks_per_scan
        self.head_safety_blocks = head_safety_blocks
        self.last_scanned_block: int | None = None

    async def _rpc(self, method: str, params: list[Any]) -> Any:
        try:
            response = await self.client.post(
                self.rpc_url,
                json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params},
            )
            response.raise_for_status()
        except httpx.HTTPStatusError as exc:
            status_code = exc.response.status_code
            if is_transient_http_status(status_code):
                raise TransientRpcError(
                    f"{self.network.value} RPC HTTP {status_code}"
                ) from exc
            raise
        except httpx.RequestError as exc:
            raise TransientRpcError(
                f"{self.network.value} RPC request failed: {exc}"
            ) from exc
        payload = response.json()
        error = payload.get("error")
        if error:
            message = f"{self.network.value} RPC error: {error}"
            if is_cursor_stale_message(str(error)):
                raise CursorStaleError(message)
            if is_transient_rpc_message(str(error)):
                raise TransientRpcError(message)
            raise RuntimeError(message)
        return payload.get("result")

    async def latest_block(self) -> int:
        return int(await self._rpc("eth_blockNumber", []), 16)

    async def scan(
        self, network: Network, after_block: int | None
    ) -> list[BlockchainTransaction]:
        if network is not self.network:
            raise ValueError("network does not match gateway")
        latest = await self.latest_block()
        safe_latest = max(0, latest - self.head_safety_blocks)
        start = safe_latest if after_block is None else after_block + 1
        end = min(safe_latest, start + self.max_blocks_per_scan - 1)
        if start > end:
            self.last_scanned_block = after_block
            return []
        blocks: dict[int, dict[str, Any]] = {}
        transactions: list[BlockchainTransaction] = []
        last_processed = after_block
        for block_number in range(start, end + 1):
            block = await self._rpc("eth_getBlockByNumber", [hex(block_number), True])
            if block is None:
                break
            blocks[block_number] = block
            observed_at = datetime.fromtimestamp(int(block["timestamp"], 16), UTC)
            confirmations = latest - block_number + 1
            for item in block.get("transactions", []):
                if not item.get("to") or int(item.get("value", "0x0"), 16) == 0:
                    continue
                transactions.append(
                    self._transaction(
                        tx_hash=item["hash"],
                        from_address=item["from"],
                        to_address=item["to"],
                        amount=Decimal(int(item["value"], 16)) / Decimal(10**18),
                        currency=self.native_currency,
                        confirmations=confirmations,
                        block_number=block_number,
                        observed_at=observed_at,
                    )
                )
            last_processed = block_number
        if self.tokens and last_processed is not None and last_processed >= start:
            logs = await self._get_logs_range(
                start, last_processed,
                [token.address for token in self.tokens.values()],
            )
            contracts = {token.address: (symbol, token) for symbol, token in self.tokens.items()}
            for log in logs:
                contract_data = contracts.get(log["address"].lower())
                if contract_data is None or len(log.get("topics", [])) < 3:
                    continue
                symbol, contract = contract_data
                raw_amount = int(log["data"], 16)
                if raw_amount <= 0:
                    continue
                block_number = int(log["blockNumber"], 16)
                block = blocks.get(block_number)
                if block is None:
                    block = await self._rpc(
                        "eth_getBlockByNumber", [hex(block_number), False]
                    )
                sender = "0x" + log["topics"][1][-40:]
                receiver = "0x" + log["topics"][2][-40:]
                transactions.append(
                    self._transaction(
                        tx_hash=log["transactionHash"],
                        from_address=sender,
                        to_address=receiver,
                        amount=Decimal(raw_amount) / Decimal(10**contract.decimals),
                        currency=symbol,
                        confirmations=latest - block_number + 1,
                        block_number=block_number,
                        observed_at=datetime.fromtimestamp(
                            int(block["timestamp"], 16), UTC
                        ),
                    )
                )
        self.last_scanned_block = last_processed
        return transactions

    async def _get_logs_range(
        self, start: int, end: int, addresses: list[str]
    ) -> list[dict[str, Any]]:
        """Split a provider-rejected event range without advancing the cursor."""
        try:
            return await self._rpc("eth_getLogs", [{
                "fromBlock": hex(start), "toBlock": hex(end),
                "address": addresses, "topics": [TRANSFER_TOPIC],
            }])
        except RuntimeError as exc:
            detail = str(exc).lower()
            range_rejected = (
                any(term in detail for term in ("block range", "range params", "range parameter"))
                and any(word in detail for word in ("invalid", "exceed", "too large", "limit", "params"))
            )
            if not range_rejected or start >= end:
                raise
            midpoint = start + (end - start) // 2
            left = await self._get_logs_range(start, midpoint, addresses)
            right = await self._get_logs_range(midpoint + 1, end, addresses)
            return [*left, *right]

    async def confirmations(self, network: Network, tx_hash: str) -> int:
        transaction = await self._rpc("eth_getTransactionByHash", [tx_hash])
        if not transaction or transaction.get("blockNumber") is None:
            return 0
        return await self.latest_block() - int(transaction["blockNumber"], 16) + 1

    async def estimate_fee(
        self, network: Network, currency: str, amount: Decimal
    ) -> Decimal:
        del amount
        gas_price = int(await self._rpc("eth_gasPrice", []), 16)
        gas = 65_000 if currency.upper() in self.tokens else 21_000
        return Decimal(gas_price * gas) / Decimal(10**18)

    async def transaction_exists(
        self, network: Network, transaction: BlockchainTransaction
    ) -> bool:
        if network is not self.network:
            return False
        receipt = await self._rpc("eth_getTransactionReceipt", [transaction.tx_hash])
        return bool(receipt and int(receipt.get("status", "0x0"), 16) == 1)

    def _transaction(
        self,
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
            id=uuid5(NAMESPACE_URL, f"{self.network.value}:{tx_hash}:{currency}"),
            tx_hash=tx_hash,
            network=self.network,
            from_address=from_address,
            to_address=to_address,
            amount=amount,
            currency=currency,
            confirmations=confirmations,
            block_number=block_number,
            observed_at=observed_at,
        )
