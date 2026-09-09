import json
from decimal import Decimal

import httpx
from app.domain.payment import Network
from app.infrastructure.evm_rpc import EvmRpcGateway, TokenContract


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
    )

    transactions = await gateway.scan(Network.ETHEREUM, after_block=99)

    assert {(tx.tx_hash, tx.currency, tx.amount) for tx in transactions} == {
        ("0xnative", "ETH", Decimal("1")),
        ("0xtoken", "USDC", Decimal("25")),
    }
    assert all(tx.confirmations == 2 for tx in transactions)
