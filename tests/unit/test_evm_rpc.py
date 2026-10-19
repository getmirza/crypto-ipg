import json
from decimal import Decimal

import httpx
import pytest
from app.domain.payment import Network
from app.infrastructure.evm_rpc import EvmRpcGateway, TokenContract
from app.infrastructure.rpc_errors import CursorStaleError, TransientRpcError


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


async def test_splits_provider_limited_log_ranges_without_advancing_cursor_early() -> None:
    requested: list[tuple[int, int]] = []

    async def handler(request: httpx.Request) -> httpx.Response:
        payload = json.loads(request.content)
        if payload["method"] == "eth_getLogs":
            filt = payload["params"][0]
            start = int(filt["fromBlock"], 16)
            end = int(filt["toBlock"], 16)
            requested.append((start, end))
            if end - start + 1 > 4:
                return httpx.Response(200, json={"error": {"code": -32000, "message": "invalid block range params"}})
            return httpx.Response(200, json={"result": []})
        if payload["method"] == "eth_blockNumber":
            return httpx.Response(200, json={"result": "0x6f"})
        if payload["method"] == "eth_getBlockByNumber":
            block = int(payload["params"][0], 16)
            return httpx.Response(200, json={"result": {
                "number": hex(block), "timestamp": "0x65920080",
                "transactions": [],
            }})
        raise AssertionError(payload["method"])

    gateway = EvmRpcGateway(
        network=Network.POLYGON, rpc_url="https://rpc.example",
        tokens={"USDC": TokenContract("0x2222222222222222222222222222222222222222", 6)},
        native_currency="POL", client=httpx.AsyncClient(transport=httpx.MockTransport(handler)),
        max_blocks_per_scan=10, head_safety_blocks=0,
    )

    assert await gateway.scan(Network.POLYGON, after_block=99) == []
    assert gateway.last_scanned_block == 109
    assert requested[0] == (100, 109)
    assert all(end - start + 1 <= 4 for start, end in requested[1:])
    assert [(start, end) for start, end in requested[1:]] == [
        (100, 104), (100, 101), (102, 104), (105, 109), (105, 107), (108, 109),
    ]


async def test_single_block_log_range_error_remains_visible_to_watcher():
    async def handler(request: httpx.Request) -> httpx.Response:
        payload = json.loads(request.content)
        if payload["method"] == "eth_blockNumber":
            result = "0x64"
            return httpx.Response(200, json={"result": result})
        if payload["method"] == "eth_getBlockByNumber":
            number = payload["params"][0]
            return httpx.Response(200, json={"result": {
                "number": number, "timestamp": "0x65920080", "transactions": [],
            }})
        return httpx.Response(200, json={"error": {"code": -32000, "message": "invalid block range params"}})

    gateway = EvmRpcGateway(
        network=Network.POLYGON, rpc_url="https://rpc.example",
        tokens={"USDC": TokenContract("0x2222222222222222222222222222222222222222", 6)},
        native_currency="POL", client=httpx.AsyncClient(transport=httpx.MockTransport(handler)),
        max_blocks_per_scan=1, head_safety_blocks=0,
    )
    with pytest.raises(RuntimeError, match="invalid block range params"):
        await gateway.scan(Network.POLYGON, after_block=99)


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
    "message",
    [
        "History has been pruned",
        "block range extends beyond the current chain tip",
        "cannot query beyond current head",
    ],
)
async def test_pruned_or_beyond_head_maps_to_cursor_stale(message: str) -> None:
    async def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "jsonrpc": "2.0",
                "id": 1,
                "error": {"code": -32000, "message": message},
            },
        )

    gateway = EvmRpcGateway(
        network=Network.ETHEREUM,
        rpc_url="https://rpc.example",
        tokens={},
        native_currency="ETH",
        client=httpx.AsyncClient(transport=httpx.MockTransport(handler)),
    )

    with pytest.raises(CursorStaleError, match=message):
        await gateway.latest_block()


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
