import dataclasses
import os
from decimal import Decimal
from pathlib import Path

from fastapi_mongo_base.core import config


def _optional_path(variable: str) -> Path | None:
    value = os.getenv(variable)
    return Path(value) if value else None


def _optional_decimal(variable: str) -> Decimal | None:
    value = os.getenv(variable)
    return Decimal(value) if value else None


def _rpc_urls(network: str, default: str) -> tuple[str, ...]:
    """
    Ordered RPC endpoints for a network, primary first.

    ``<NETWORK>_RPC_URLS`` takes a comma separated list. Without it the single
    ``<NETWORK>_RPC_URL`` keeps working as before.
    """
    value = os.getenv(f"{network}_RPC_URLS") or os.getenv(f"{network}_RPC_URL") or default
    return tuple(dict.fromkeys(value.replace(",", " ").split()))


def _watcher_int(
    network: str, name: str, default: str, *, chain_default: str | None = None
) -> int:
    """
    ``<NETWORK>_<NAME>`` for one chain, else the global ``WATCHER_<NAME>``.

    A chain with its own ``chain_default`` ignores the global value: that
    default exists because the chain needs a different one.
    """
    value = os.getenv(f"{network}_{name}")
    if value:
        return int(value)
    if chain_default is not None:
        return int(chain_default)
    return int(os.getenv(f"WATCHER_{name}") or default)


@dataclasses.dataclass
class Settings(config.Settings):
    # fastapi-mongo-base uses project_name as the MongoDB database name.
    project_name: str = "crypto_ipg"
    base_path: str = "/api/crypto/v1"
    root_url: str = os.getenv("ROOT_URL", "https://getmirza.ir")
    mongo_uri: str | None = os.getenv("MONGO_URI", "mongodb://mongo:27017/crypto_ipg")
    redis_uri: str | None = os.getenv("REDIS_URI", "redis://redis:6379/0")
    payment_base_url: str = os.getenv(
        "PAYMENT_BASE_URL", "https://getmirza.ir/api/crypto/v1"
    )
    api_key: str = os.getenv("API_KEY", "local-development-key")
    merchant_id: str = os.getenv(
        "MERCHANT_ID", "00000000-0000-0000-0000-000000000001"
    )
    simulation_enabled: bool = (
        os.getenv("SIMULATION_ENABLED", "false").lower() == "true"
    )
    wallet_seed_file: Path = Path(
        os.getenv("WALLET_SEED_FILE", "/var/lib/crypto-ipg/wallet_mnemonic")
    )
    vault_addr: str | None = os.getenv("VAULT_ADDR")
    vault_wallet_path: str | None = os.getenv("VAULT_WALLET_PATH")
    vault_mount_point: str = os.getenv("VAULT_MOUNT_POINT", "secret")
    vault_token_file: Path | None = _optional_path("VAULT_TOKEN_FILE")
    vault_allow_file_fallback: bool = (
        os.getenv("VAULT_ALLOW_FILE_FALLBACK", "true").lower() == "true"
    )
    ethereum_rpc_urls: tuple[str, ...] = _rpc_urls(
        "ETHEREUM", "https://ethereum.publicnode.com"
    )
    bsc_rpc_urls: tuple[str, ...] = _rpc_urls("BSC", "https://rpc-bsc.48.club")
    polygon_rpc_urls: tuple[str, ...] = _rpc_urls(
        "POLYGON", "https://polygon-bor.publicnode.com"
    )
    tron_rpc_urls: tuple[str, ...] = _rpc_urls(
        "TRON", "https://tron-rpc.publicnode.com"
    )
    tron_api_key: str | None = os.getenv("TRON_API_KEY")
    watcher_interval_seconds: float = float(os.getenv("WATCHER_INTERVAL_SECONDS", "5"))
    watcher_max_blocks_per_scan: int = int(
        os.getenv("WATCHER_MAX_BLOCKS_PER_SCAN", "20")
    )
    # Per EVM chain: <NETWORK>_MAX_BLOCKS_PER_SCAN overrides the global value.
    ethereum_max_blocks_per_scan: int = _watcher_int("ETHEREUM", "MAX_BLOCKS_PER_SCAN", "20")
    # BSC makes ~133 blocks a minute (3 s blocks), more than 20-block scans keep
    # up with through a slow RPC, so it scans 100 unless BSC_MAX_BLOCKS_PER_SCAN
    # says otherwise; WATCHER_MAX_BLOCKS_PER_SCAN does not shrink it.
    bsc_max_blocks_per_scan: int = _watcher_int(
        "BSC", "MAX_BLOCKS_PER_SCAN", "20", chain_default="100"
    )
    polygon_max_blocks_per_scan: int = _watcher_int("POLYGON", "MAX_BLOCKS_PER_SCAN", "20")
    # Block requests in flight per scan (WATCHER_BLOCK_FETCH_CONCURRENCY), with
    # the same per-chain override.
    ethereum_block_fetch_concurrency: int = _watcher_int(
        "ETHEREUM", "BLOCK_FETCH_CONCURRENCY", "8"
    )
    bsc_block_fetch_concurrency: int = _watcher_int("BSC", "BLOCK_FETCH_CONCURRENCY", "8")
    polygon_block_fetch_concurrency: int = _watcher_int(
        "POLYGON", "BLOCK_FETCH_CONCURRENCY", "8"
    )
    watcher_backoff_initial_seconds: float = float(
        os.getenv("WATCHER_BACKOFF_INITIAL_SECONDS", "15")
    )
    watcher_backoff_factor: float = float(os.getenv("WATCHER_BACKOFF_FACTOR", "2"))
    watcher_backoff_max_seconds: float = float(
        os.getenv("WATCHER_BACKOFF_MAX_SECONDS", "300")
    )
    watcher_cursor_reorg_safety_blocks: int = int(
        os.getenv("WATCHER_CURSOR_REORG_SAFETY_BLOCKS", "32")
    )
    watcher_error_log_cooldown_seconds: float = float(
        os.getenv("WATCHER_ERROR_LOG_COOLDOWN_SECONDS", "300")
    )
    watcher_head_safety_blocks: int = int(
        os.getenv("WATCHER_HEAD_SAFETY_BLOCKS", "12")
    )
    watcher_stall_alert_seconds: float = float(
        os.getenv("WATCHER_STALL_ALERT_SECONDS", "600")
    )
    watcher_history_unavailable_blocks: int = int(
        os.getenv("WATCHER_HISTORY_UNAVAILABLE_BLOCKS", "1000")
    )
    watcher_rpc_failover_cooldown_seconds: float = float(
        os.getenv("WATCHER_RPC_FAILOVER_COOLDOWN_SECONDS", "60")
    )
    payment_expiry_enabled: bool = (
        os.getenv("PAYMENT_EXPIRY_ENABLED", "false").lower() == "true"
    )
    sentry_error_cooldown_seconds: float = float(
        os.getenv("SENTRY_ERROR_COOLDOWN_SECONDS", "300")
    )
    coin_usd: Decimal = Decimal(os.getenv("COIN_USD", "0.01"))
    rate_cache_seconds: float = float(os.getenv("RATE_CACHE_SECONDS", "30"))
    rate_stale_after_seconds: float = float(
        os.getenv("RATE_STALE_AFTER_SECONDS", "900")
    )
    nobitex_orderbook_url: str = os.getenv(
        "NOBITEX_ORDERBOOK_URL",
        "https://apiv2.nobitex.ir/market/stats?srcCurrency=usdt&dstCurrency=rls",
    )
    tetherland_url: str = os.getenv(
        "TETHERLAND_URL",
        "https://api.tetherland.com/currencies",
    )
    binance_ticker_url: str = os.getenv(
        "BINANCE_TICKER_URL",
        "https://api.binance.com/api/v3/ticker/price",
    )
    rate_usdt_irr: Decimal | None = _optional_decimal("RATE_USDT_IRR")
    rate_bnb_usdt: Decimal | None = _optional_decimal("RATE_BNB_USDT")
    rate_eth_usdt: Decimal | None = _optional_decimal("RATE_ETH_USDT")
    rate_trx_usdt: Decimal | None = _optional_decimal("RATE_TRX_USDT")
    rate_pol_usdt: Decimal | None = _optional_decimal("RATE_POL_USDT")
