from __future__ import annotations

import asyncio
import logging
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any, NoReturn, TypeVar
from uuid import NAMESPACE_URL, uuid5

import httpx

from app.domain.payment import BlockchainTransaction, Network
from app.infrastructure.rpc_endpoints import RpcEndpointPool
from app.infrastructure.rpc_errors import (
    EndpointMisconfiguredError,
    HistoryUnavailableError,
    LogRangeTooLargeError,
    NodeBehindError,
    RpcError,
    RpcResponseError,
    TransientRpcError,
    endpoint_label,
    is_history_unavailable_message,
    is_log_range_too_large_message,
    is_node_behind_message,
    is_transient_http_status,
    is_transient_rpc_message,
)

TRANSFER_TOPIC = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"

# A block number no backend has reached yet, used to check that an endpoint
# refuses log queries past its head instead of answering them partially.
_PROBE_BLOCKS_PAST_HEAD = 1_000

T = TypeVar("T")


@dataclass(frozen=True, slots=True)
class TokenContract:
    address: str
    decimals: int


class EvmRpcGateway:
    def __init__(
        self,
        *,
        network: Network,
        rpc_url: str | Sequence[str],
        tokens: dict[str, TokenContract],
        native_currency: str,
        client: httpx.AsyncClient | None = None,
        max_blocks_per_scan: int = 100,
        head_safety_blocks: int = 12,
        history_unavailable_after_blocks: int = 1000,
        log_retry_delays: Sequence[float] = (0.5, 1.0),
        failover_cooldown_seconds: float = 60.0,
        chain_id: int | None = None,
        block_fetch_concurrency: int = 8,
    ) -> None:
        if network not in {Network.ETHEREUM, Network.BSC, Network.POLYGON}:
            raise ValueError("EVM gateway requires an EVM network")
        if max_blocks_per_scan < 1:
            raise ValueError("max_blocks_per_scan must be at least 1")
        if block_fetch_concurrency < 1:
            raise ValueError("block_fetch_concurrency must be at least 1")
        self.network = network
        # When set, every endpoint is checked once before first use: it must
        # serve this chain and refuse eth_getLogs ranges past its head.
        self.chain_id = chain_id
        self._verified_endpoints: set[str] = set()
        self._unusable_endpoints: dict[str, str] = {}
        self.endpoints = RpcEndpointPool(
            rpc_url, name=network.value, cooldown_seconds=failover_cooldown_seconds
        )
        if head_safety_blocks < 0:
            raise ValueError("head_safety_blocks must be non-negative")
        self.tokens = {
            symbol.upper(): TokenContract(config.address.lower(), config.decimals)
            for symbol, config in tokens.items()
        }
        self.native_currency = native_currency
        self.client = client or httpx.AsyncClient(timeout=20)
        self.max_blocks_per_scan = max_blocks_per_scan
        # The blocks of one scan are fetched with at most this many requests
        # in flight to the endpoint, so a public RPC's rate limit holds.
        self.block_fetch_concurrency = block_fetch_concurrency
        self.head_safety_blocks = head_safety_blocks
        self.history_unavailable_after_blocks = history_unavailable_after_blocks
        self.log_retry_delays = tuple(log_retry_delays)
        self.last_scanned_block: int | None = None
        self.last_scanned_block_time: datetime | None = None
        self.last_head_block: int | None = None
        # Newest block the last scan was allowed to read (head minus safety).
        self.last_safe_head_block: int | None = None

    @property
    def rpc_url(self) -> str:
        return self.endpoints.primary

    @property
    def last_rpc_endpoint(self) -> str | None:
        return self.endpoints.last_endpoint

    async def _rpc(self, url: str, method: str, params: list[Any]) -> Any:
        host = endpoint_label(url)
        try:
            response = await self.client.post(
                url,
                json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params},
            )
            response.raise_for_status()
        except httpx.HTTPStatusError as exc:
            status_code = exc.response.status_code
            message = f"{self.network.value} RPC HTTP {status_code} from {host} ({method})"
            # Not chained: httpx puts the full URL, which can hold an API key,
            # in its message.
            if is_transient_http_status(status_code):
                raise TransientRpcError(message) from None
            raise RpcResponseError(message) from None
        except httpx.RequestError as exc:
            # str() of timeouts is empty, so the class name carries the cause.
            raise TransientRpcError(
                f"{self.network.value} RPC request failed ({host}, {method}): "
                f"{type(exc).__name__}: {exc}"
            ) from exc
        try:
            payload = response.json()
        except ValueError as exc:
            raise TransientRpcError(
                f"{self.network.value} RPC {host} returned a non-JSON response ({method})"
            ) from exc
        error = payload.get("error")
        if error:
            text = str(error)
            message = f"{self.network.value} RPC error from {host} ({method}): {error}"
            if is_history_unavailable_message(text):
                raise HistoryUnavailableError(message)
            if method == "eth_getLogs" and is_log_range_too_large_message(text):
                raise LogRangeTooLargeError(message)
            if is_node_behind_message(text, method=method):
                raise NodeBehindError(message)
            if is_transient_rpc_message(text):
                raise TransientRpcError(message)
            raise RpcResponseError(message)
        return payload.get("result")

    async def _call(self, operation: Callable[[str], Awaitable[T]]) -> T:
        async def verified(url: str) -> T:
            await self._verify_endpoint(url)
            return await operation(url)

        return await self.endpoints.call(verified)

    async def _verify_endpoint(self, url: str) -> None:
        """
        Refuse an endpoint that would scan the wrong chain or drop logs.

        A fallback on another chain would scan "successfully" and move the
        cursor. An endpoint that answers eth_getLogs for blocks past its head
        (dRPC does) returns a partial answer whenever its backend lags, so
        transfers in the missing blocks would be skipped for good.
        """
        if self.chain_id is None or url in self._verified_endpoints:
            return
        if url in self._unusable_endpoints:
            raise EndpointMisconfiguredError(self._unusable_endpoints[url])
        host = endpoint_label(url)
        raw_chain_id = await self._rpc(url, "eth_chainId", [])
        try:
            reported = int(str(raw_chain_id), 16)
        except ValueError:
            raise TransientRpcError(
                f"{self.network.value} RPC {host} returned no chain id"
            ) from None
        if reported != self.chain_id:
            self._reject_endpoint(
                url,
                f"{self.network.value} RPC {host} reports chain id {reported}, "
                f"expected {self.chain_id}",
            )
        if self.tokens:
            probe = hex(await self._latest_block_on(url) + _PROBE_BLOCKS_PAST_HEAD)
            try:
                answer = await self._rpc(
                    url,
                    "eth_getLogs",
                    [{
                        "fromBlock": probe,
                        "toBlock": probe,
                        "address": [token.address for token in self.tokens.values()],
                        "topics": [TRANSFER_TOPIC],
                    }],
                )
            except NodeBehindError:
                pass  # refuses ranges past its head, as it must
            except TransientRpcError:
                raise  # rate limited or down: decide on a later call
            except RpcError:
                pass  # any other refusal also means it does not answer partially
            else:
                # A list (even empty) is an answer for blocks it does not have.
                # Anything else is rejected by the log checks of every scan.
                if isinstance(answer, list):
                    self._reject_endpoint(
                        url,
                        f"{self.network.value} RPC {host} answered eth_getLogs for block "
                        f"{int(probe, 16)}, past its head, with {len(answer)} logs instead "
                        "of an error; a lagging backend there would silently drop transfers",
                    )
        self._verified_endpoints.add(url)

    def _reject_endpoint(self, url: str, reason: str) -> NoReturn:
        message = f"{reason}; not using this endpoint"
        self._unusable_endpoints[url] = message
        logging.error("%s", message)
        raise EndpointMisconfiguredError(message)

    async def _latest_block_on(self, url: str) -> int:
        return int(await self._rpc(url, "eth_blockNumber", []), 16)

    async def latest_block(self) -> int:
        return await self._call(self._latest_block_on)

    async def scan(
        self, network: Network, after_block: int | None
    ) -> list[BlockchainTransaction]:
        if network is not self.network:
            raise ValueError("network does not match gateway")

        async def scan_on(url: str) -> list[BlockchainTransaction]:
            return await self._scan_on(url, after_block)

        return await self._call(scan_on)

    async def _scan_on(
        self, url: str, after_block: int | None
    ) -> list[BlockchainTransaction]:
        latest = await self._latest_block_on(url)
        self.last_head_block = latest
        safe_latest = max(0, latest - self.head_safety_blocks)
        self.last_safe_head_block = safe_latest
        start = safe_latest if after_block is None else after_block + 1
        end = min(safe_latest, start + self.max_blocks_per_scan - 1)
        if start > end:
            self.last_scanned_block = after_block
            return []
        return await self._scan_range(url, after_block, start, end, latest)

    def _raise_missing_block(self, url: str, block_number: int, latest: int) -> NoReturn:
        # The same endpoint just reported a head past this block, so a null
        # here is a lagging or pruned backend, not the end of the chain.
        # Returning [] would freeze the cursor silently. Only a missing block
        # means pruned history: a lagging eth_getLogs during a normal catch-up
        # stays NodeBehindError however far behind the cursor is.
        host = endpoint_label(url)
        behind = latest - block_number
        if behind > self.history_unavailable_after_blocks:
            raise HistoryUnavailableError(
                f"{self.network.value} RPC {host} cannot serve block {block_number}, "
                f"{behind} blocks behind head {latest}: it returned no block"
            )
        raise NodeBehindError(
            f"{self.network.value} RPC {host} returned no block {block_number} "
            f"although it reported head {latest}"
        )

    async def _scan_range(
        self,
        url: str,
        after_block: int | None,
        start: int,
        end: int,
        latest: int,
    ) -> list[BlockchainTransaction]:
        blocks: dict[int, dict[str, Any]] = {}
        transactions: list[BlockchainTransaction] = []
        last_processed = after_block
        last_block_time: datetime | None = None
        fetched = await self._fetch_blocks(url, start, end)
        for block_number, block in zip(range(start, end + 1), fetched, strict=False):
            if block is None:
                if block_number == start:
                    self._raise_missing_block(url, block_number, latest)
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
            last_block_time = observed_at
        if self.tokens and last_processed is not None and last_processed >= start:
            logs, logged_end = await self._get_logs(
                url, start, last_processed, latest, blocks
            )
            if logged_end < last_processed:
                # Too many logs for the whole range: only the logged prefix
                # counts as scanned, so drop the native transfers past it; the
                # next scan starts right after it.
                transactions = [
                    tx
                    for tx in transactions
                    if tx.block_number is not None and tx.block_number <= logged_end
                ]
                last_processed = logged_end
                last_block_time = datetime.fromtimestamp(
                    int(blocks[logged_end]["timestamp"], 16), UTC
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
                block = blocks[block_number]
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
        if last_block_time is not None:
            self.last_scanned_block_time = last_block_time
        return transactions

    async def _fetch_blocks(
        self, url: str, start: int, end: int
    ) -> list[dict[str, Any] | None]:
        """
        Fetch blocks ``start..end`` from one endpoint concurrently, in order.

        The answer is what fetching them one by one would give: the blocks up
        to and including the first missing one (null), or the error of the
        first block that failed when no null comes before it. No block past a
        missing or failed one is requested any more, so a rate limited
        endpoint never sees more than ``block_fetch_concurrency`` requests in
        flight and the scan fails over (or backs off) instead of piling on.
        """
        count = end - start + 1
        results: list[dict[str, Any] | None] = [None] * count
        errors: dict[int, Exception] = {}
        stop = count  # index of the first missing or failed block seen so far
        next_index = 0

        async def fetch_next_blocks() -> None:
            nonlocal next_index, stop
            while next_index < stop:
                index = next_index
                next_index += 1
                try:
                    block = await self._rpc(
                        url, "eth_getBlockByNumber", [hex(start + index), True]
                    )
                except Exception as exc:
                    errors[index] = exc
                    stop = min(stop, index)
                    return
                results[index] = block
                if block is None:
                    stop = min(stop, index)

        await asyncio.gather(
            *(fetch_next_blocks() for _ in range(min(self.block_fetch_concurrency, count)))
        )
        if stop in errors:
            raise errors[stop]
        return results[: stop + 1]

    async def _get_logs(
        self,
        url: str,
        start: int,
        end: int,
        latest: int,
        blocks: dict[int, dict[str, Any]],
    ) -> tuple[list[dict[str, Any]], int]:
        """
        Fetch token logs for blocks already fetched, retrying a lagging backend.

        Our range never passes the head the endpoint reported, so a range or
        unknown-block error means the load balancer routed this call to a
        backend that is behind. Each retry is balanced again.

        A range with more logs than the provider returns at once is halved
        until it fits. Returns the logs and the last block they cover.
        """
        delays = list(self.log_retry_delays)
        attempts = 0
        while True:
            attempts += 1
            query = {
                "fromBlock": hex(start),
                "toBlock": hex(end),
                "address": [token.address for token in self.tokens.values()],
                "topics": [TRANSFER_TOPIC],
            }
            try:
                logs = await self._rpc(url, "eth_getLogs", [query])
                self._check_logs_match_blocks(url, logs, blocks)
                return list(logs), end
            except LogRangeTooLargeError:
                if end == start:
                    raise
                end = start + (end - start) // 2
            except NodeBehindError as exc:
                if not delays:
                    raise NodeBehindError(
                        f"{exc} [eth_getLogs {start}..{end}, head {latest}, "
                        f"{attempts} attempts]"
                    ) from exc
                await asyncio.sleep(delays.pop(0))

    def _check_logs_match_blocks(
        self, url: str, logs: Any, blocks: dict[int, dict[str, Any]]
    ) -> None:
        host = endpoint_label(url)
        if not isinstance(logs, list):
            raise NodeBehindError(f"{self.network.value} RPC {host} returned no log list")
        for log in logs:
            block_number = int(log["blockNumber"], 16)
            block = blocks.get(block_number)
            log_hash = str(log.get("blockHash") or "").lower()
            block_hash = str((block or {}).get("hash") or "").lower()
            if block is None or (log_hash and block_hash and log_hash != block_hash):
                # Logs from another fork or outside the fetched blocks: the
                # backends disagree, so nothing from this answer is trusted.
                raise NodeBehindError(
                    f"{self.network.value} RPC {host} returned a log for block "
                    f"{block_number} that does not match the fetched block"
                )

    async def confirmations(self, network: Network, tx_hash: str) -> int:
        async def confirmations_on(url: str) -> int:
            transaction = await self._rpc(url, "eth_getTransactionByHash", [tx_hash])
            if not transaction or transaction.get("blockNumber") is None:
                return 0
            latest = await self._latest_block_on(url)
            # A lagging backend can report a head below the transaction block.
            return max(0, latest - int(transaction["blockNumber"], 16) + 1)

        return await self._call(confirmations_on)

    async def estimate_fee(
        self, network: Network, currency: str, amount: Decimal
    ) -> Decimal:
        del amount

        async def gas_price_on(url: str) -> int:
            return int(await self._rpc(url, "eth_gasPrice", []), 16)

        gas_price = await self._call(gas_price_on)
        gas = 65_000 if currency.upper() in self.tokens else 21_000
        return Decimal(gas_price * gas) / Decimal(10**18)

    async def transaction_exists(
        self, network: Network, transaction: BlockchainTransaction
    ) -> bool:
        if network is not self.network:
            return False

        async def receipt_on(url: str) -> dict[str, Any]:
            receipt = await self._rpc(url, "eth_getTransactionReceipt", [transaction.tx_hash])
            if not receipt:
                # The transaction came from a block this provider served, so a
                # missing receipt is a lagging backend, not a rejected transfer.
                raise NodeBehindError(
                    f"{self.network.value} RPC {endpoint_label(url)} has no receipt "
                    f"for {transaction.tx_hash} (block {transaction.block_number})"
                )
            return dict(receipt)

        receipt = await self._call(receipt_on)
        return int(receipt.get("status", "0x0"), 16) == 1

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
