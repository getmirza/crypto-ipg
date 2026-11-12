import json
from collections.abc import Callable
from decimal import Decimal

import httpx
import pytest
from app.domain.payment import Network
from app.infrastructure.rpc_errors import HistoryUnavailableError, NodeBehindError
from app.infrastructure.tron_rpc import TronRpcGateway, TronTokenContract

_USDT = "TXLAQ63Xg1NAzckPwKHvzw7CSEmLMEqcdj"


async def test_scans_confirmed_native_trx_transfer() -> None:
    async def handler(request: httpx.Request) -> httpx.Response:
        payload = json.loads(request.content)
        if request.url.path == "/wallet/getnowblock":
            result = {"block_header": {"raw_data": {"number": 105}}}
        elif request.url.path == "/walletsolidity/getnowblock":
            result = {"block_header": {"raw_data": {"number": 100}}}
        elif request.url.path == "/walletsolidity/getblockbynum":
            assert payload == {"num": 100, "visible": True}
            result = {
                "block_header": {"raw_data": {"number": 100, "timestamp": 1704067200000}},
                "transactions": [
                    {
                        "txID": "trx-native",
                        "raw_data": {
                            "contract": [
                                {
                                    "type": "TransferContract",
                                    "parameter": {
                                        "value": {
                                            "owner_address": "TSender",
                                            "to_address": "TReceiver",
                                            "amount": 2_500_000,
                                        }
                                    },
                                }
                            ]
                        },
                    }
                ],
            }
        else:
            raise AssertionError(request.url.path)
        return httpx.Response(200, json=result)

    gateway = TronRpcGateway(
        rpc_url="https://tron.example",
        tokens={},
        client=httpx.AsyncClient(transport=httpx.MockTransport(handler)),
    )

    transactions = await gateway.scan(Network.TRON, after_block=99)

    assert len(transactions) == 1
    assert transactions[0].currency == "TRX"
    assert transactions[0].amount == Decimal("2.5")
    assert transactions[0].confirmations == 6


async def test_skips_receipt_lookup_for_unrelated_smart_contracts() -> None:
    requested_paths: list[str] = []

    async def handler(request: httpx.Request) -> httpx.Response:
        requested_paths.append(request.url.path)
        if request.url.path == "/wallet/getnowblock":
            result = {"block_header": {"raw_data": {"number": 105}}}
        elif request.url.path == "/walletsolidity/getnowblock":
            result = {"block_header": {"raw_data": {"number": 100}}}
        elif request.url.path == "/walletsolidity/getblockbynum":
            result = {
                "block_header": {"raw_data": {"number": 100, "timestamp": 1704067200000}},
                "transactions": [
                    {
                        "txID": "unrelated-contract",
                        "raw_data": {
                            "contract": [
                                {
                                    "type": "TriggerSmartContract",
                                    "parameter": {
                                        "value": {
                                            "contract_address": "TUnrelatedContract"
                                        }
                                    },
                                }
                            ]
                        },
                    }
                ],
            }
        else:
            raise AssertionError(request.url.path)
        return httpx.Response(200, json=result)

    gateway = TronRpcGateway(
        rpc_url="https://tron.example",
        tokens={
            "USDT": TronTokenContract(
                "TXLAQ63Xg1NAzckPwKHvzw7CSEmLMEqcdj", 6
            )
        },
        client=httpx.AsyncClient(transport=httpx.MockTransport(handler)),
    )

    assert await gateway.scan(Network.TRON, after_block=99) == []
    assert "/walletsolidity/gettransactioninfobyid" not in requested_paths


def _tron_chain(
    *, latest: int, solid: int, block: dict[str, object], info: dict[str, object]
) -> Callable[[httpx.Request], httpx.Response]:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/wallet/getnowblock":
            return httpx.Response(200, json={"block_header": {"raw_data": {"number": latest}}})
        if request.url.path == "/walletsolidity/getnowblock":
            return httpx.Response(200, json={"block_header": {"raw_data": {"number": solid}}})
        if request.url.path == "/walletsolidity/getblockbynum":
            return httpx.Response(200, json=block)
        if request.url.path == "/walletsolidity/gettransactioninfobyid":
            return httpx.Response(200, json=info)
        raise AssertionError(request.url.path)

    return handler


async def test_missing_solid_block_is_node_behind_not_end_of_chain() -> None:
    gateway = TronRpcGateway(
        rpc_url="https://tron.example",
        tokens={},
        client=httpx.AsyncClient(
            transport=httpx.MockTransport(
                _tron_chain(latest=105, solid=100, block={}, info={})
            )
        ),
    )

    with pytest.raises(NodeBehindError, match="no block 100"):
        await gateway.scan(Network.TRON, after_block=99)
    assert gateway.last_scanned_block is None


async def test_missing_block_far_below_solid_head_is_history_unavailable() -> None:
    gateway = TronRpcGateway(
        rpc_url="https://tron.example",
        tokens={},
        client=httpx.AsyncClient(
            transport=httpx.MockTransport(
                _tron_chain(latest=50_005, solid=50_000, block={}, info={})
            )
        ),
    )

    with pytest.raises(HistoryUnavailableError):
        await gateway.scan(Network.TRON, after_block=10)


async def test_stale_head_below_solid_head_does_not_crash_scan() -> None:
    # Production (CRYPTO-IPG-12): a load-balanced public endpoint answered
    # /wallet/getnowblock from a lagging backend (head 87923776) while the
    # solid head came from an up-to-date one (87923821). Solid blocks can
    # never be ahead of the real head, so the scan must not compute negative
    # confirmations.
    block = {
        "block_header": {"raw_data": {"number": 87923821, "timestamp": 1704067200000}},
        "transactions": [
            {
                "txID": "trx-native",
                "raw_data": {
                    "contract": [
                        {
                            "type": "TransferContract",
                            "parameter": {
                                "value": {
                                    "owner_address": "TSender",
                                    "to_address": "TReceiver",
                                    "amount": 1_000_000,
                                }
                            },
                        }
                    ]
                },
            }
        ],
    }
    gateway = TronRpcGateway(
        rpc_url="https://tron.example",
        tokens={},
        client=httpx.AsyncClient(
            transport=httpx.MockTransport(
                _tron_chain(latest=87923776, solid=87923821, block=block, info={})
            )
        ),
    )

    transactions = await gateway.scan(Network.TRON, after_block=87923820)

    assert [tx.confirmations for tx in transactions] == [1]
    assert gateway.last_scanned_block == 87923821
    assert gateway.last_head_block == 87923821


async def test_token_transfer_without_transaction_info_is_not_skipped() -> None:
    block = {
        "block_header": {"raw_data": {"number": 100, "timestamp": 1704067200000}},
        "transactions": [
            {
                "txID": "usdt-transfer",
                "raw_data": {
                    "contract": [
                        {
                            "type": "TriggerSmartContract",
                            "parameter": {"value": {"contract_address": _USDT}},
                        }
                    ]
                },
            }
        ],
    }
    gateway = TronRpcGateway(
        rpc_url="https://tron.example",
        tokens={"USDT": TronTokenContract(_USDT, 6)},
        client=httpx.AsyncClient(
            transport=httpx.MockTransport(
                _tron_chain(latest=105, solid=100, block=block, info={})
            )
        ),
    )

    with pytest.raises(NodeBehindError, match="usdt-transfer"):
        await gateway.scan(Network.TRON, after_block=99)
    assert gateway.last_scanned_block is None


async def test_api_key_is_only_sent_to_the_primary_endpoint() -> None:
    keys: list[tuple[str, str | None]] = []
    healthy = _tron_chain(
        latest=105,
        solid=100,
        block={"block_header": {"raw_data": {"number": 100, "timestamp": 1704067200000}}},
        info={},
    )

    def handler(request: httpx.Request) -> httpx.Response:
        keys.append((request.url.host, request.headers.get("TRON-PRO-API-KEY")))
        if request.url.host == "api.trongrid.example":
            return httpx.Response(503, text="maintenance")
        return healthy(request)

    gateway = TronRpcGateway(
        rpc_url=["https://api.trongrid.example/", "https://tron-fallback.example"],
        api_key="test-key",
        tokens={},
        client=httpx.AsyncClient(transport=httpx.MockTransport(handler)),
    )

    assert await gateway.scan(Network.TRON, after_block=99) == []

    assert gateway.last_scanned_block == 100
    assert ("api.trongrid.example", "test-key") in keys
    assert {key for host, key in keys if host == "tron-fallback.example"} == {None}
