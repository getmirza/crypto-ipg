import json
from decimal import Decimal

import httpx
from app.domain.payment import Network
from app.infrastructure.tron_rpc import TronRpcGateway, TronTokenContract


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
