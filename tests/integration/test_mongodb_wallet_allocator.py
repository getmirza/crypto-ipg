from uuid import uuid4

from app.domain.payment import Network
from app.infrastructure.mongodb import (
    AddressCounterDocument,
    ChainCursorDocument,
    MongoHDAddressAllocator,
    WalletAddressDocument,
)
from beanie import init_beanie
from mongomock_motor import AsyncMongoMockClient


class FixedSeed:
    async def get_mnemonic(self) -> str:
        return (
            "abandon abandon abandon abandon abandon abandon abandon abandon "
            "abandon abandon abandon about"
        )


async def test_allocator_is_unique_and_idempotent() -> None:
    client = AsyncMongoMockClient()
    database = client.wallet_allocator_test
    original = database.list_collection_names

    async def compatible(**kwargs: object) -> list[str]:
        del kwargs
        return await original()

    database.list_collection_names = compatible
    await init_beanie(
        database=database,
        document_models=[
            WalletAddressDocument,
            AddressCounterDocument,
            ChainCursorDocument,
        ],
        skip_indexes=True,
    )
    allocator = MongoHDAddressAllocator(FixedSeed())
    first_payment = uuid4()
    second_payment = uuid4()

    first = await allocator.allocate(Network.ETHEREUM, first_payment)
    repeated = await allocator.allocate(Network.ETHEREUM, first_payment)
    second = await allocator.allocate(Network.ETHEREUM, second_payment)

    assert first == repeated
    assert first != second
    assert first.startswith("0x")
    assert await WalletAddressDocument.find().count() == 2
