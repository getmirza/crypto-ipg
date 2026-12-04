import asyncio
import json
import logging
import random
from collections.abc import Callable, Sequence
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any
from uuid import uuid4

import httpx
import pytest
from app.domain.payment import BlockchainTransaction, Network
from app.infrastructure.evm_rpc import TRANSFER_TOPIC, EvmRpcGateway, TokenContract
from app.infrastructure.rpc_errors import (
    CursorStaleError,
    EndpointMisconfiguredError,
    HistoryUnavailableError,
    NodeBehindError,
    RpcResponseError,
    TransientRpcError,
)

_CONTRACT = "0x2222222222222222222222222222222222222222"
_TARGET = "0x1111111111111111111111111111111111111111"


def _result(value: object) -> httpx.Response:
    return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": value})


def _error(code: int, message: str) -> httpx.Response:
    return httpx.Response(
        200, json={"jsonrpc": "2.0", "id": 1, "error": {"code": code, "message": message}}
    )


def _block(number: int) -> dict[str, Any]:
    return {
        "number": hex(number),
        "hash": f"0xhash{number}",
        "timestamp": "0x65920080",
        "transactions": [],
    }


def _log(
    *, block: int, tx_hash: str, amount: int, block_hash: str | None = None
) -> dict[str, Any]:
    return {
        "transactionHash": tx_hash,
        "blockNumber": hex(block),
        "blockHash": block_hash or f"0xhash{block}",
        "address": _CONTRACT,
        "topics": [
            TRANSFER_TOPIC,
            "0x" + "0" * 24 + "3333333333333333333333333333333333333333",
            "0x" + "0" * 24 + _TARGET[2:],
        ],
        "data": hex(amount),
    }


def _gateway(
    handler: Callable[[httpx.Request], httpx.Response],
    *,
    network: Network = Network.POLYGON,
    urls: str | Sequence[str] = "https://rpc.example",
    tokens: dict[str, TokenContract] | None = None,
    **options: Any,
) -> EvmRpcGateway:
    options.setdefault("head_safety_blocks", 12)
    return EvmRpcGateway(
        network=network,
        rpc_url=urls,
        tokens={"USDC": TokenContract(_CONTRACT, 6)} if tokens is None else tokens,
        native_currency="POL",
        client=httpx.AsyncClient(transport=httpx.MockTransport(handler)),
        log_retry_delays=(0, 0),
        **options,
    )


def _chain(
    latest: int, queries: list[tuple[int, int]]
) -> Callable[[httpx.Request], httpx.Response]:
    """A healthy chain at ``latest`` that records every eth_getLogs range."""

    def handler(request: httpx.Request) -> httpx.Response:
        payload = json.loads(request.content)
        if payload["method"] == "eth_blockNumber":
            return _result(hex(latest))
        if payload["method"] == "eth_getBlockByNumber":
            return _result(_block(int(payload["params"][0], 16)))
        query = payload["params"][0]
        queries.append((int(query["fromBlock"], 16), int(query["toBlock"], 16)))
        return _result([])

    return handler


def _transaction() -> BlockchainTransaction:
    return BlockchainTransaction(
        id=uuid4(),
        tx_hash="0xtx",
        network=Network.POLYGON,
        from_address="0xsender",
        to_address=_TARGET,
        amount=Decimal(1),
        currency="USDC",
        confirmations=1,
        block_number=100,
        observed_at=datetime.now(UTC),
    )


async def test_scans_native_and_erc20_transfers() -> None:
    target = "0x1111111111111111111111111111111111111111"
    contract = "0x2222222222222222222222222222222222222222"
    transfer_topic = (
        "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
    )

    async def handler(request: httpx.Request) -> httpx.Response:
        payload = json.loads(request.content)
        method = payload["method"]
        if method == "eth_blockNumber":
            result: object = "0x65"
        elif method == "eth_getBlockByNumber":
            result = (
                {
                    "number": "0x64",
                    "timestamp": "0x65920080",
                    "transactions": [
                        {
                            "hash": "0xnative",
                            "from": "0xsender",
                            "to": target,
                            "value": hex(10**18),
                        }
                    ],
                }
                if payload["params"][0] == "0x64"
                else None
            )
        elif method == "eth_getLogs":
            result = [
                {
                    "transactionHash": "0xtoken",
                    "blockNumber": "0x64",
                    "address": contract,
                    "topics": [
                        transfer_topic,
                        "0x" + "0" * 24 + "3333333333333333333333333333333333333333",
                        "0x" + "0" * 24 + target[2:],
                    ],
                    "data": hex(25_000_000),
                },
                {
                    "transactionHash": "0xzero",
                    "blockNumber": "0x64",
                    "address": contract,
                    "topics": [
                        transfer_topic,
                        "0x" + "0" * 24 + "3333333333333333333333333333333333333333",
                        "0x" + "0" * 24 + target[2:],
                    ],
                    "data": "0x0",
                },
            ]
        elif method == "eth_getTransactionByHash":
            result = {"from": "0x3333333333333333333333333333333333333333"}
        else:
            raise AssertionError(method)
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": result})

    gateway = EvmRpcGateway(
        network=Network.ETHEREUM,
        rpc_url="https://rpc.example",
        tokens={"USDC": TokenContract(contract, decimals=6)},
        native_currency="ETH",
        client=httpx.AsyncClient(transport=httpx.MockTransport(handler)),
        head_safety_blocks=0,
    )

    transactions = await gateway.scan(Network.ETHEREUM, after_block=99)

    assert {(tx.tx_hash, tx.currency, tx.amount) for tx in transactions} == {
        ("0xnative", "ETH", Decimal("1")),
        ("0xtoken", "USDC", Decimal("25")),
    }
    assert all(tx.confirmations == 2 for tx in transactions)


async def test_scan_does_not_query_blocks_beyond_safe_head() -> None:
    requested_blocks: list[int] = []

    async def handler(request: httpx.Request) -> httpx.Response:
        payload = json.loads(request.content)
        if payload["method"] == "eth_blockNumber":
            result = "0x75"
        elif payload["method"] == "eth_getBlockByNumber":
            block_number = int(payload["params"][0], 16)
            requested_blocks.append(block_number)
            result = {"number": hex(block_number), "timestamp": "0x65920080", "transactions": []}
        else:
            raise AssertionError(payload["method"])
        return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": result})

    gateway = EvmRpcGateway(
        network=Network.ETHEREUM,
        rpc_url="https://rpc.example",
        tokens={},
        native_currency="ETH",
        client=httpx.AsyncClient(transport=httpx.MockTransport(handler)),
        max_blocks_per_scan=100,
        head_safety_blocks=12,
    )

    await gateway.scan(Network.ETHEREUM, after_block=99)

    assert requested_blocks == list(range(100, 106))


@pytest.mark.parametrize("status_code", [403, 429, 500, 502, 503])
async def test_http_status_maps_to_transient_rpc_error(status_code: int) -> None:
    async def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(status_code, text="denied")

    gateway = EvmRpcGateway(
        network=Network.BSC,
        rpc_url="https://rpc.example",
        tokens={},
        native_currency="BNB",
        client=httpx.AsyncClient(transport=httpx.MockTransport(handler)),
    )

    with pytest.raises(TransientRpcError, match=f"HTTP {status_code}"):
        await gateway.latest_block()


async def test_request_error_maps_to_transient_rpc_error() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("connection refused", request=request)

    gateway = EvmRpcGateway(
        network=Network.POLYGON,
        rpc_url="https://rpc.example",
        tokens={},
        native_currency="POL",
        client=httpx.AsyncClient(transport=httpx.MockTransport(handler)),
    )

    with pytest.raises(TransientRpcError, match="request failed"):
        await gateway.latest_block()


@pytest.mark.parametrize(
    ("code", "message"),
    [
        (-32000, "History has been pruned"),
        # bsc-rpc.publicnode.com for blocks outside its free window
        (-32602, "Archive requests require a personal token. Get one at: ..."),
    ],
)
async def test_pruned_history_maps_to_history_unavailable_not_cursor_reset(
    code: int, message: str
) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return _error(code, message)

    gateway = _gateway(handler, network=Network.ETHEREUM, tokens={})

    with pytest.raises(HistoryUnavailableError) as raised:
        await gateway.latest_block()
    assert not isinstance(raised.value, CursorStaleError)


@pytest.mark.parametrize(
    ("code", "message"),
    [
        # bor (polygon-bor.publicnode.com, rpc-bsc.48.club)
        (-32000, "invalid block range params"),
        # geth 1.17 / reth 2.8 behind ethereum.publicnode.com
        (-32602, "block range extends beyond current head block"),
        (-32000, "cannot query beyond current head"),
        (-32000, "header not found"),
    ],
)
async def test_log_range_errors_mean_node_behind_and_never_advance(
    code: int, message: str
) -> None:
    log_calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal log_calls
        payload = json.loads(request.content)
        if payload["method"] == "eth_blockNumber":
            return _result(hex(120))
        if payload["method"] == "eth_getBlockByNumber":
            return _result(_block(int(payload["params"][0], 16)))
        log_calls += 1
        return _error(code, message)

    gateway = _gateway(handler, max_blocks_per_scan=5)

    with pytest.raises(NodeBehindError) as raised:
        await gateway.scan(Network.POLYGON, after_block=99)

    assert isinstance(raised.value, TransientRpcError)
    assert not isinstance(raised.value, CursorStaleError)
    assert "eth_getLogs 100..104, head 120, 3 attempts" in str(raised.value)
    assert log_calls == 3
    assert gateway.last_scanned_block is None


async def test_lagging_log_backend_is_retried_and_the_range_is_scanned() -> None:
    log_ranges: list[tuple[int, int]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        payload = json.loads(request.content)
        if payload["method"] == "eth_blockNumber":
            return _result(hex(120))
        if payload["method"] == "eth_getBlockByNumber":
            return _result(_block(int(payload["params"][0], 16)))
        query = payload["params"][0]
        log_ranges.append((int(query["fromBlock"], 16), int(query["toBlock"], 16)))
        if len(log_ranges) == 1:
            return _error(-32000, "invalid block range params")
        return _result([_log(block=101, tx_hash="0xtoken", amount=25_000_000)])

    gateway = _gateway(handler, max_blocks_per_scan=5)

    transactions = await gateway.scan(Network.POLYGON, after_block=99)

    assert [(tx.tx_hash, tx.amount) for tx in transactions] == [("0xtoken", Decimal(25))]
    assert log_ranges == [(100, 104), (100, 104)]
    assert gateway.last_scanned_block == 104


async def test_log_from_another_fork_is_retried() -> None:
    answers = [
        [_log(block=101, tx_hash="0xforked", amount=1, block_hash="0xother")],
        [_log(block=101, tx_hash="0xcanonical", amount=1)],
    ]

    def handler(request: httpx.Request) -> httpx.Response:
        payload = json.loads(request.content)
        if payload["method"] == "eth_blockNumber":
            return _result(hex(120))
        if payload["method"] == "eth_getBlockByNumber":
            return _result(_block(int(payload["params"][0], 16)))
        return _result(answers.pop(0))

    gateway = _gateway(handler, max_blocks_per_scan=5)

    transactions = await gateway.scan(Network.POLYGON, after_block=99)

    assert [tx.tx_hash for tx in transactions] == ["0xcanonical"]


async def test_range_error_outside_log_queries_stays_runtime_error() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return _error(-32000, "invalid block range params")

    gateway = _gateway(handler, tokens={})

    with pytest.raises(RuntimeError, match="invalid block range params") as raised:
        await gateway.latest_block()
    assert not isinstance(raised.value, TransientRpcError)


async def test_pruned_block_far_behind_head_is_history_unavailable() -> None:
    # Production BSC stall: rpc-bsc.48.club answers null for block 113776356
    # while reporting head 0x7b2b88d. The old code returned [] silently forever.
    requested: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        payload = json.loads(request.content)
        requested.append(payload["method"])
        if payload["method"] == "eth_blockNumber":
            return _result("0x7b2b88d")
        return _result(None)

    gateway = _gateway(handler, network=Network.BSC, max_blocks_per_scan=20)

    with pytest.raises(HistoryUnavailableError, match="cannot serve block 113776356"):
        await gateway.scan(Network.BSC, after_block=113_776_355)

    assert gateway.last_scanned_block is None
    assert "eth_getLogs" not in requested


async def test_missing_first_block_near_head_is_node_behind() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        payload = json.loads(request.content)
        if payload["method"] == "eth_blockNumber":
            return _result(hex(120))
        return _result(None)

    gateway = _gateway(handler)

    with pytest.raises(NodeBehindError, match="returned no block 100"):
        await gateway.scan(Network.POLYGON, after_block=99)
    assert gateway.last_scanned_block is None


async def test_missing_block_mid_range_keeps_the_contiguous_prefix() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        payload = json.loads(request.content)
        if payload["method"] == "eth_blockNumber":
            return _result(hex(120))
        if payload["method"] == "eth_getBlockByNumber":
            number = int(payload["params"][0], 16)
            return _result(_block(number) if number < 102 else None)
        query = payload["params"][0]
        assert (query["fromBlock"], query["toBlock"]) == (hex(100), hex(101))
        return _result([])

    gateway = _gateway(handler, max_blocks_per_scan=5)

    assert await gateway.scan(Network.POLYGON, after_block=99) == []
    assert gateway.last_scanned_block == 101
    assert gateway.last_scanned_block_time is not None


async def test_fails_over_to_next_endpoint_and_prefers_it_during_cooldown() -> None:
    hosts: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        hosts.append(request.url.host)
        payload = json.loads(request.content)
        if payload["method"] == "eth_blockNumber":
            return _result(hex(5_000))
        if payload["method"] == "eth_getBlockByNumber":
            if request.url.host == "pruned.example":
                return _result(None)
            return _result(_block(int(payload["params"][0], 16)))
        return _result([])

    gateway = _gateway(
        handler,
        network=Network.BSC,
        urls=["https://pruned.example", "https://archive.example"],
        max_blocks_per_scan=3,
    )

    await gateway.scan(Network.BSC, after_block=99)

    assert gateway.last_scanned_block == 102
    assert gateway.last_rpc_endpoint == "archive.example"
    assert hosts[:2] == ["pruned.example", "pruned.example"]

    hosts.clear()
    await gateway.scan(Network.BSC, after_block=102)

    assert set(hosts) == {"archive.example"}
    assert gateway.last_scanned_block == 105


async def test_history_error_wins_when_every_endpoint_fails() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.host == "backup.example":
            return httpx.Response(429, text="slow down")
        payload = json.loads(request.content)
        if payload["method"] == "eth_blockNumber":
            return _result(hex(5_000))
        return _result(None)

    gateway = _gateway(
        handler,
        network=Network.BSC,
        urls="https://pruned.example,https://backup.example",
    )

    with pytest.raises(HistoryUnavailableError, match="all 2 endpoints failed"):
        await gateway.scan(Network.BSC, after_block=99)


@pytest.mark.parametrize("seed", range(5))
async def test_log_queries_stay_within_the_safe_head(seed: int) -> None:
    rng = random.Random(seed)
    for _ in range(40):
        latest = rng.randint(0, 5_000)
        safety = rng.randint(0, 64)
        max_blocks = rng.randint(1, 50)
        cursor = rng.choice([None, rng.randint(0, latest + 10)])
        queries: list[tuple[int, int]] = []
        gateway = _gateway(
            _chain(latest, queries), max_blocks_per_scan=max_blocks, head_safety_blocks=safety
        )
        await gateway.scan(Network.POLYGON, after_block=cursor)

        for start, end in queries:
            assert start <= end <= max(0, latest - safety)
            assert end - start + 1 <= max_blocks
        if queries:
            assert gateway.last_scanned_block == queries[-1][1]
        else:
            assert gateway.last_scanned_block == cursor


async def test_missing_receipt_is_node_behind_and_failed_receipt_is_false() -> None:
    receipts: list[object] = [None, {"status": "0x0"}, {"status": "0x1"}]

    def handler(request: httpx.Request) -> httpx.Response:
        return _result(receipts.pop(0))

    gateway = _gateway(handler)
    transaction = _transaction()

    with pytest.raises(NodeBehindError, match="no receipt"):
        await gateway.transaction_exists(Network.POLYGON, transaction)
    assert await gateway.transaction_exists(Network.POLYGON, transaction) is False
    assert await gateway.transaction_exists(Network.POLYGON, transaction) is True


async def test_confirmations_never_go_negative_on_a_lagging_head() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        payload = json.loads(request.content)
        if payload["method"] == "eth_getTransactionByHash":
            return _result({"blockNumber": hex(200)})
        return _result(hex(150))

    gateway = _gateway(handler)

    assert await gateway.confirmations(Network.POLYGON, "0xtx") == 0


async def test_timeout_names_the_error_class() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("", request=request)

    gateway = _gateway(handler)

    with pytest.raises(TransientRpcError, match="ReadTimeout"):
        await gateway.latest_block()


async def test_rpc_errors_and_failover_logs_never_contain_the_url_path(
    caplog: pytest.LogCaptureFixture,
) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(503, text="down")

    gateway = _gateway(
        handler,
        urls=[
            "https://rpc.example/v3/secret-key-123",
            "https://backup.example/key/secret-key-456",
        ],
    )

    with caplog.at_level(logging.WARNING), pytest.raises(TransientRpcError) as raised:
        await gateway.latest_block()

    assert "rpc.example" in caplog.text
    for text in (str(raised.value), caplog.text):
        assert "secret-key" not in text


async def test_other_json_rpc_errors_remain_runtime_error() -> None:
    async def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "jsonrpc": "2.0",
                "id": 1,
                "error": {"code": -32601, "message": "method not found"},
            },
        )

    gateway = EvmRpcGateway(
        network=Network.ETHEREUM,
        rpc_url="https://rpc.example",
        tokens={},
        native_currency="ETH",
        client=httpx.AsyncClient(transport=httpx.MockTransport(handler)),
    )

    with pytest.raises(RuntimeError, match="method not found"):
        await gateway.latest_block()


async def test_rpc_log_limit_is_transient() -> None:
    async def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "jsonrpc": "2.0",
                "id": 1,
                "error": {"code": -32005, "message": "limit exceeded"},
            },
        )

    gateway = EvmRpcGateway(
        network=Network.BSC,
        rpc_url="https://rpc.example",
        tokens={},
        native_currency="BNB",
        client=httpx.AsyncClient(transport=httpx.MockTransport(handler)),
    )

    with pytest.raises(TransientRpcError, match="limit exceeded"):
        await gateway.latest_block()


async def test_lagging_logs_during_a_long_catch_up_stay_node_behind() -> None:
    # Polygon back after ~1 h down: the cursor is 2000 blocks behind and the
    # blocks are served. A lagging eth_getLogs backend is not pruned history.
    def handler(request: httpx.Request) -> httpx.Response:
        payload = json.loads(request.content)
        if payload["method"] == "eth_blockNumber":
            return _result(hex(3_000))
        if payload["method"] == "eth_getBlockByNumber":
            return _result(_block(int(payload["params"][0], 16)))
        return _error(-32000, "invalid block range params")

    gateway = _gateway(handler, max_blocks_per_scan=5)

    with pytest.raises(NodeBehindError) as raised:
        await gateway.scan(Network.POLYGON, after_block=999)

    assert not isinstance(raised.value, HistoryUnavailableError)
    assert gateway.last_scanned_block is None


async def test_unclassified_rpc_error_fails_over_and_is_raised_when_all_fail() -> None:
    def failing(request: httpx.Request) -> httpx.Response:
        if request.url.host == "flaky.example":
            return _error(-32603, "internal error")
        return _result(hex(500))

    gateway = _gateway(
        failing, tokens={}, urls=["https://flaky.example", "https://good.example"]
    )

    assert await gateway.latest_block() == 500
    assert gateway.last_rpc_endpoint == "good.example"

    def always_failing(request: httpx.Request) -> httpx.Response:
        if request.url.host == "flaky.example":
            return _error(-32603, "internal error")
        return httpx.Response(429, text="slow down")

    gateway = _gateway(
        always_failing, tokens={}, urls=["https://flaky.example", "https://busy.example"]
    )

    # The unclassified error wins over the rate limit so it is not hidden.
    with pytest.raises(RpcResponseError, match="all 2 endpoints failed") as raised:
        await gateway.latest_block()
    assert isinstance(raised.value, RuntimeError)
    assert not isinstance(raised.value, TransientRpcError)


@pytest.mark.parametrize(
    "message",
    [
        "Temporary internal error. Please retry",
        "Request timeout on the free plan, please upgrade to paid plan",
    ],
)
async def test_provider_retry_messages_are_transient(message: str) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        return _error(-32603, message)

    gateway = _gateway(handler, tokens={})

    with pytest.raises(TransientRpcError):
        await gateway.latest_block()


def _verifying_chain(
    *, chain_ids: dict[str, int], clamping: set[str], calls: list[tuple[str, str]]
) -> Callable[[httpx.Request], httpx.Response]:
    """Healthy chain at head 120; some hosts serve another chain or clamp log ranges."""

    def handler(request: httpx.Request) -> httpx.Response:
        host = request.url.host
        payload = json.loads(request.content)
        method = payload["method"]
        calls.append((host, method))
        if method == "eth_chainId":
            return _result(hex(chain_ids.get(host, 137)))
        if method == "eth_blockNumber":
            return _result(hex(120))
        if method == "eth_getBlockByNumber":
            return _result(_block(int(payload["params"][0], 16)))
        query = payload["params"][0]
        if int(query["toBlock"], 16) > 120:
            if host in clamping:
                return _result([])  # answers past its head instead of refusing
            return _error(-32000, "invalid block range params")
        return _result([])

    return handler


async def test_endpoint_on_another_chain_is_never_used(
    caplog: pytest.LogCaptureFixture,
) -> None:
    calls: list[tuple[str, str]] = []
    gateway = _gateway(
        _verifying_chain(
            chain_ids={"testnet.example": 80002}, clamping=set(), calls=calls
        ),
        urls=["https://testnet.example", "https://mainnet.example"],
        chain_id=137,
        max_blocks_per_scan=3,
        failover_cooldown_seconds=0,
    )

    with caplog.at_level(logging.ERROR):
        await gateway.scan(Network.POLYGON, after_block=99)
        await gateway.scan(Network.POLYGON, after_block=102)

    assert gateway.last_scanned_block == 105
    assert gateway.last_rpc_endpoint == "mainnet.example"
    # Checked once, then skipped without another call.
    assert [method for host, method in calls if host == "testnet.example"] == ["eth_chainId"]
    errors = [r.getMessage() for r in caplog.records if r.levelno == logging.ERROR]
    assert len(errors) == 1
    assert "chain id 80002, expected 137" in errors[0]


async def test_endpoint_answering_logs_past_its_head_is_never_used() -> None:
    calls: list[tuple[str, str]] = []
    handler = _verifying_chain(chain_ids={}, clamping={"clamping.example"}, calls=calls)

    only_clamping = _gateway(handler, urls="https://clamping.example", chain_id=137)
    with pytest.raises(EndpointMisconfiguredError, match="past its head"):
        await only_clamping.scan(Network.POLYGON, after_block=99)
    assert only_clamping.last_scanned_block is None

    calls.clear()
    with_fallback = _gateway(
        handler,
        urls=["https://clamping.example", "https://strict.example"],
        chain_id=137,
        max_blocks_per_scan=3,
    )
    await with_fallback.scan(Network.POLYGON, after_block=99)

    assert with_fallback.last_scanned_block == 102
    scan_hosts = {host for host, method in calls if method == "eth_getBlockByNumber"}
    assert scan_hosts == {"strict.example"}


async def test_strict_endpoint_is_verified_once_and_then_scanned() -> None:
    calls: list[tuple[str, str]] = []
    gateway = _gateway(
        _verifying_chain(chain_ids={}, clamping=set(), calls=calls),
        chain_id=137,
        max_blocks_per_scan=3,
    )

    await gateway.scan(Network.POLYGON, after_block=99)
    await gateway.scan(Network.POLYGON, after_block=102)

    assert gateway.last_scanned_block == 105
    assert [method for _, method in calls].count("eth_chainId") == 1
    probes = [method for _, method in calls].count("eth_getLogs")
    assert probes == 3  # one probe past the head, then one query per scan


async def test_rate_limited_verification_is_retried_later() -> None:
    limited = True

    def handler(request: httpx.Request) -> httpx.Response:
        payload = json.loads(request.content)
        if payload["method"] == "eth_chainId":
            if limited:
                return httpx.Response(429, text="slow down")
            return _result(hex(137))
        return _result(hex(500))

    gateway = _gateway(handler, tokens={}, chain_id=137)

    with pytest.raises(TransientRpcError):
        await gateway.latest_block()
    limited = False
    assert await gateway.latest_block() == 500


def _native_block(number: int) -> dict[str, Any]:
    block = _block(number)
    block["transactions"] = [
        {"hash": f"0xnative{number}", "from": "0xsender", "to": _TARGET, "value": hex(10**18)}
    ]
    return block


class _SlowChain:
    """
    Chain at head ``latest`` whose block answers take real time.

    Of every four blocks the later ones answer sooner, so a concurrent scan
    sees them complete out of order. ``failing`` blocks get an immediate 429
    from that host. Records the most block requests in flight at once.
    """

    def __init__(
        self,
        latest: int,
        *,
        missing: set[int] | None = None,
        failing: dict[str, set[int]] | None = None,
    ) -> None:
        self.latest = latest
        self.missing = missing or set()
        self.failing = failing or {}
        self.in_flight = 0
        self.max_in_flight = 0
        self.blocks: list[tuple[str, int]] = []
        self.log_ranges: list[tuple[int, int]] = []

    async def __call__(self, request: httpx.Request) -> httpx.Response:
        payload = json.loads(request.content)
        method = payload["method"]
        if method == "eth_blockNumber":
            return _result(hex(self.latest))
        if method == "eth_getLogs":
            query = payload["params"][0]
            start, end = int(query["fromBlock"], 16), int(query["toBlock"], 16)
            self.log_ranges.append((start, end))
            return _result(
                [_log(block=n, tx_hash=f"0xtoken{n}", amount=1) for n in range(start, end + 1)]
            )
        number = int(payload["params"][0], 16)
        self.blocks.append((request.url.host, number))
        if number in self.failing.get(request.url.host, set()):
            return httpx.Response(429, text="slow down")
        self.in_flight += 1
        self.max_in_flight = max(self.max_in_flight, self.in_flight)
        try:
            await asyncio.sleep(0.001 * (4 - number % 4))
        finally:
            self.in_flight -= 1
        if number in self.missing:
            return _result(None)
        return _result(_native_block(number))


async def test_blocks_are_fetched_concurrently_within_the_cap_and_kept_in_order() -> None:
    # One request at a time (~250 ms each on BSC) could not keep up with the
    # ~133 blocks BSC makes a minute.
    chain = _SlowChain(200)
    gateway = _gateway(chain, max_blocks_per_scan=40, block_fetch_concurrency=6)

    transactions = await gateway.scan(Network.POLYGON, after_block=99)

    assert chain.max_in_flight == 6
    assert sorted(number for _, number in chain.blocks) == list(range(100, 140))
    native = [tx.block_number for tx in transactions if tx.currency == "POL"]
    assert native == list(range(100, 140))
    tokens = [tx.block_number for tx in transactions if tx.currency == "USDC"]
    assert tokens == list(range(100, 140))
    assert chain.log_ranges == [(100, 139)]
    assert gateway.last_scanned_block == 139
    assert gateway.last_safe_head_block == 188


async def test_missing_block_mid_range_stops_new_requests_and_keeps_the_prefix() -> None:
    chain = _SlowChain(200, missing={103})
    gateway = _gateway(chain, max_blocks_per_scan=40, block_fetch_concurrency=3)

    transactions = await gateway.scan(Network.POLYGON, after_block=99)

    assert gateway.last_scanned_block == 102
    assert chain.log_ranges == [(100, 102)]
    assert {tx.block_number for tx in transactions} == {100, 101, 102}
    # Only requests already in flight when block 103 came back null were sent.
    assert max(number for _, number in chain.blocks) < 103 + 3


async def test_missing_first_block_is_still_raised_with_concurrent_fetches() -> None:
    chain = _SlowChain(200, missing=set(range(100, 140)))
    gateway = _gateway(chain, max_blocks_per_scan=40)

    with pytest.raises(NodeBehindError, match="returned no block 100"):
        await gateway.scan(Network.POLYGON, after_block=99)
    assert gateway.last_scanned_block is None
    assert chain.log_ranges == []


async def test_error_past_a_missing_block_is_ignored_like_a_sequential_scan() -> None:
    # Block 104 is rate limited at once while block 102 is still in flight
    # and then comes back null: one by one, 104 would never have been asked.
    chain = _SlowChain(200, missing={102}, failing={"rpc.example": {104}})
    gateway = _gateway(chain, max_blocks_per_scan=10, block_fetch_concurrency=8)

    await gateway.scan(Network.POLYGON, after_block=99)

    assert ("rpc.example", 104) in chain.blocks
    assert gateway.last_scanned_block == 101
    assert chain.log_ranges == [(100, 101)]


async def test_rate_limited_block_stops_the_scan_and_fails_over() -> None:
    chain = _SlowChain(200, failing={"primary.example": {105}})
    gateway = _gateway(
        chain,
        urls=["https://primary.example", "https://backup.example"],
        max_blocks_per_scan=40,
        block_fetch_concurrency=4,
    )

    await gateway.scan(Network.POLYGON, after_block=99)

    assert gateway.last_rpc_endpoint == "backup.example"
    assert gateway.last_scanned_block == 139
    primary = [number for host, number in chain.blocks if host == "primary.example"]
    # Nothing past the rate limited block was asked of the primary.
    assert max(primary) == 105
    backup = sorted(number for host, number in chain.blocks if host == "backup.example")
    assert backup == list(range(100, 140))


async def test_rate_limited_block_of_the_only_endpoint_is_transient() -> None:
    chain = _SlowChain(200, failing={"rpc.example": {101}})
    gateway = _gateway(chain, max_blocks_per_scan=20)

    with pytest.raises(TransientRpcError, match="HTTP 429"):
        await gateway.scan(Network.POLYGON, after_block=99)
    assert gateway.last_scanned_block is None


@pytest.mark.parametrize(
    "options", [{"max_blocks_per_scan": 0}, {"block_fetch_concurrency": 0}]
)
def test_scan_size_and_concurrency_must_be_positive(options: dict[str, int]) -> None:
    with pytest.raises(ValueError, match="at least 1"):
        _gateway(_chain(100, []), **options)


async def test_log_range_with_too_many_results_is_split_and_the_prefix_scanned() -> None:
    # CRYPTO-IPG-14: 100 busy BSC blocks hold more than 20000 USDT/USDC
    # transfers, so publicnode refuses the range. The same range was asked
    # again on every scan and the BSC watcher stalled for good.
    log_ranges: list[tuple[int, int]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        payload = json.loads(request.content)
        if payload["method"] == "eth_blockNumber":
            return _result(hex(120))
        if payload["method"] == "eth_getBlockByNumber":
            number = int(payload["params"][0], 16)
            block = _block(number)
            block["transactions"] = [
                {
                    "hash": f"0xnative{number}",
                    "from": "0x3333333333333333333333333333333333333333",
                    "to": _TARGET,
                    "value": hex(10**18),
                }
            ]
            return _result(block)
        query = payload["params"][0]
        start, end = int(query["fromBlock"], 16), int(query["toBlock"], 16)
        log_ranges.append((start, end))
        if end - start + 1 > 3:
            return _error(
                -32602,
                f"query exceeds max results 20000, retry with the range {start}-{start + 2}",
            )
        return _result([_log(block=101, tx_hash="0xtoken", amount=25_000_000)])

    gateway = _gateway(handler, max_blocks_per_scan=5)

    transactions = await gateway.scan(Network.POLYGON, after_block=99)

    assert log_ranges == [(100, 104), (100, 102)]
    # Blocks past the logged range are left for the next scan, natives too,
    # so no token transfer in them is skipped.
    assert sorted(tx.tx_hash for tx in transactions) == [
        "0xnative100",
        "0xnative101",
        "0xnative102",
        "0xtoken",
    ]
    assert gateway.last_scanned_block == 102


async def test_single_block_with_too_many_log_results_is_not_skipped() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        payload = json.loads(request.content)
        if payload["method"] == "eth_blockNumber":
            return _result(hex(120))
        if payload["method"] == "eth_getBlockByNumber":
            return _result(_block(int(payload["params"][0], 16)))
        return _error(-32602, "query exceeds max results 20000")

    gateway = _gateway(handler, max_blocks_per_scan=5)

    with pytest.raises(RpcResponseError, match="max results"):
        await gateway.scan(Network.POLYGON, after_block=99)
    assert gateway.last_scanned_block is None
