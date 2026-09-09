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


@dataclasses.dataclass
class Settings(config.Settings):
    # fastapi-mongo-base uses project_name as the MongoDB database name.
    project_name: str = "crypto_ipg"
    base_path: str = "/api/crypto/v1"
    root_url: str = os.getenv("ROOT_URL", "https://crypto.uln.me")
    mongo_uri: str | None = os.getenv("MONGO_URI", "mongodb://mongo:27017/crypto_ipg")
    redis_uri: str | None = os.getenv("REDIS_URI", "redis://redis:6379/0")
    payment_base_url: str = os.getenv(
        "PAYMENT_BASE_URL", "https://crypto.uln.me/pay"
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
    ethereum_rpc_url: str = os.getenv(
        "ETHEREUM_RPC_URL", "https://rpc.flashbots.net"
    )
    bsc_rpc_url: str = os.getenv(
        "BSC_RPC_URL", "https://bsc-rpc.publicnode.com"
    )
    polygon_rpc_url: str = os.getenv(
        "POLYGON_RPC_URL", "https://polygon-bor-rpc.publicnode.com"
    )
    tron_rpc_url: str = os.getenv(
        "TRON_RPC_URL", "https://tron-rpc.publicnode.com"
    )
    tron_api_key: str | None = os.getenv("TRON_API_KEY")
    watcher_interval_seconds: float = float(os.getenv("WATCHER_INTERVAL_SECONDS", "5"))
    coin_usd: Decimal = Decimal(os.getenv("COIN_USD", "0.01"))
    rate_cache_seconds: float = float(os.getenv("RATE_CACHE_SECONDS", "30"))
    rate_stale_after_seconds: float = float(
        os.getenv("RATE_STALE_AFTER_SECONDS", "900")
    )
    nobitex_orderbook_url: str = os.getenv(
        "NOBITEX_ORDERBOOK_URL",
        "https://api.nobitex.ir/v2/orderbook/USDTIRT",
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
