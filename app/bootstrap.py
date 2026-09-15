from uuid import UUID

from app.api.main import create_app
from app.application.payments import PaymentService
from app.application.watcher import TransactionWatcher, WatcherWorker
from app.config import Settings
from app.domain.payment import Network
from app.infrastructure.blockchain import EvmProvider, TronProvider
from app.infrastructure.evm_rpc import EvmRpcGateway, TokenContract
from app.infrastructure.mongodb import (
    MongoChainCursorRepository,
    MongoHDAddressAllocator,
    MongoOutboxPublisher,
    MongoPaymentRepository,
)
from app.infrastructure.tron_rpc import TronRpcGateway, TronTokenContract
from app.infrastructure.wallets import (
    FileSeedSource,
    PreferVaultSeedSource,
    VaultSeedSource,
)


def build_app() -> object:
    settings = Settings()
    file_seed = FileSeedSource(settings.wallet_seed_file)
    vault_seed = (
        VaultSeedSource(
            address=settings.vault_addr,
            secret_path=settings.vault_wallet_path,
            mount_point=settings.vault_mount_point,
            token_file=settings.vault_token_file,
        )
        if settings.vault_addr and settings.vault_wallet_path
        else None
    )
    seed_source = PreferVaultSeedSource(
        vault=vault_seed,
        fallback=file_seed,
        allow_fallback=settings.vault_allow_file_fallback,
    )
    allocator = MongoHDAddressAllocator(seed_source)
    ethereum_gateway = EvmRpcGateway(
        network=Network.ETHEREUM,
        rpc_url=settings.ethereum_rpc_url,
        native_currency="ETH",
        head_safety_blocks=settings.watcher_head_safety_blocks,
        max_blocks_per_scan=settings.watcher_max_blocks_per_scan,
        tokens={
            "USDT": TokenContract(
                "0xdAC17F958D2ee523a2206206994597C13D831ec7", 6
            ),
            "USDC": TokenContract(
                "0xA0b86991c6218b36c1d19D4a2e9Eb0cE3606eB48", 6
            ),
        },
    )
    bsc_gateway = EvmRpcGateway(
        network=Network.BSC,
        rpc_url=settings.bsc_rpc_url,
        native_currency="BNB",
        head_safety_blocks=settings.watcher_head_safety_blocks,
        max_blocks_per_scan=settings.watcher_max_blocks_per_scan,
        tokens={
            "USDT": TokenContract(
                "0x55d398326f99059fF775485246999027B3197955", 18
            )
        },
    )
    polygon_gateway = EvmRpcGateway(
        network=Network.POLYGON,
        rpc_url=settings.polygon_rpc_url,
        native_currency="POL",
        head_safety_blocks=settings.watcher_head_safety_blocks,
        max_blocks_per_scan=settings.watcher_max_blocks_per_scan,
        tokens={
            "USDT": TokenContract(
                "0xc2132D05D31c914a87C6611C10748AEb04B58e8F", 6
            ),
            "USDC": TokenContract(
                "0x3c499c542cEF5E3811e1192ce70d8cC03d5c3359", 6
            ),
        },
    )
    tron_gateway = TronRpcGateway(
        rpc_url=settings.tron_rpc_url,
        api_key=settings.tron_api_key,
        tokens={
            "USDT": TronTokenContract("TXLAQ63Xg1NAzckPwKHvzw7CSEmLMEqcdj", 6)
        },
    )
    providers = {
        Network.ETHEREUM: EvmProvider(
            Network.ETHEREUM, allocator, ethereum_gateway
        ),
        Network.BSC: EvmProvider(Network.BSC, allocator, bsc_gateway),
        Network.POLYGON: EvmProvider(Network.POLYGON, allocator, polygon_gateway),
        Network.TRON: TronProvider(allocator, tron_gateway),
    }
    repository = MongoPaymentRepository()
    service = PaymentService(
        repository=repository,
        providers=providers,
        events=MongoOutboxPublisher(),
        payment_base_url=settings.payment_base_url,
    )
    cursor_repository = MongoChainCursorRepository()
    worker = WatcherWorker(
        [
            TransactionWatcher(service, provider, cursor_repository)
            for provider in providers.values()
        ],
        interval_seconds=settings.watcher_interval_seconds,
        backoff_initial_seconds=settings.watcher_backoff_initial_seconds,
        backoff_factor=settings.watcher_backoff_factor,
        backoff_max_seconds=settings.watcher_backoff_max_seconds,
        cursor_reorg_safety_blocks=settings.watcher_cursor_reorg_safety_blocks,
        error_log_cooldown_seconds=settings.watcher_error_log_cooldown_seconds,
    )
    return create_app(
        payment_service=service,
        api_keys={settings.api_key: UUID(settings.merchant_id)},
        simulation_enabled=settings.simulation_enabled,
        settings=settings,
        worker=worker.run,
        init_functions=[seed_source.get_mnemonic],
    )


app = build_app()
