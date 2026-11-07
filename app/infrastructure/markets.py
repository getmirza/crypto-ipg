"""
Market prices: USDT in toman from Iranian exchanges, crypto in USDT from Binance.

The toman rate is asked from several exchanges at once and the median of
those that answer is used, so one exchange that is down, blocks our server,
or returns an odd price cannot stop or skew purchases. On 2026-11-07 both
former sources died (api.nobitex.ir removed from DNS, Tetherland's API
gone), which stopped every coin purchase until this change.
"""

from __future__ import annotations

import asyncio
import logging
import statistics
from collections.abc import Callable
from dataclasses import dataclass, field
from decimal import Decimal

import httpx

from app.application.ports import RawMarketQuotes

logger = logging.getLogger(__name__)

_DEFAULT_BINANCE = "https://api.binance.com/api/v3/ticker/price"
_BINANCE_SYMBOLS = {
    "BNB": "BNBUSDT",
    "ETH": "ETHUSDT",
    "TRX": "TRXUSDT",
    "POL": "POLUSDT",
}


def _mid(best_ask: object, best_bid: object) -> Decimal:
    return (Decimal(str(best_ask)) + Decimal(str(best_bid))) / 2


def _nobitex_toman(payload: dict) -> Decimal:
    """Nobitex market stats are in rials."""
    stats = payload["stats"]["usdt-rls"]
    if stats.get("latest"):
        rials = Decimal(str(stats["latest"]))
    else:
        rials = _mid(stats["bestSell"], stats["bestBuy"])
    return rials / 10


def _wallex_toman(payload: dict) -> Decimal:
    book = payload["result"]
    return _mid(book["ask"][0]["price"], book["bid"][0]["price"])


def _tabdeal_toman(payload: dict) -> Decimal:
    return _mid(payload["asks"][0][0], payload["bids"][0][0])


def _exir_toman(payload: dict) -> Decimal:
    return Decimal(str(payload["last"]))


@dataclass(frozen=True, slots=True)
class TomanSource:
    """One exchange that quotes USDT; `parse` returns toman per USDT."""

    name: str
    url: str
    parse: Callable[[dict], Decimal]
    params: dict[str, str] = field(default_factory=dict)


DEFAULT_TOMAN_SOURCES = (
    TomanSource(
        "nobitex",
        "https://apiv2.nobitex.ir/market/stats",
        _nobitex_toman,
        {"srcCurrency": "usdt", "dstCurrency": "rls"},
    ),
    TomanSource(
        "wallex",
        "https://api.wallex.ir/v1/depth",
        _wallex_toman,
        {"symbol": "USDTTMN"},
    ),
    TomanSource(
        "tabdeal",
        "https://api1.tabdeal.org/r/api/v1/depth",
        _tabdeal_toman,
        {"symbol": "USDTIRT"},
    ),
    TomanSource(
        "exir",
        "https://api.exir.io/v2/ticker",
        _exir_toman,
        {"symbol": "usdt-irt"},
    ),
)


class NoTomanRateError(RuntimeError):
    """Not enough exchanges agreed on a USDT price."""


# Exchanges that agree within this share of the median are trusted. At least
# MIN_AGREEING must agree, so one exchange reporting in the wrong unit (rial
# vs toman, x10) or a broken order book can never set the price alone.
AGREEMENT_SHARE = Decimal("0.03")
MIN_AGREEING = 2
SOURCE_TIMEOUT_SECONDS = 4.0


class HttpMarketFeed:
    def __init__(
        self,
        *,
        toman_sources: tuple[TomanSource, ...] = DEFAULT_TOMAN_SOURCES,
        binance_url: str = _DEFAULT_BINANCE,
        timeout_seconds: float = 10.0,
        source_timeout_seconds: float = SOURCE_TIMEOUT_SECONDS,
    ) -> None:
        self.toman_sources = toman_sources
        self.binance_url = binance_url
        self.timeout = timeout_seconds
        self.source_timeout = source_timeout_seconds

    async def fetch(
        self, assets: tuple[str, ...], *, include_usdt_irt: bool = True
    ) -> RawMarketQuotes:
        async with httpx.AsyncClient(timeout=self.timeout) as client:
            usdt_irt = await self._usdt_irt_toman(client) if include_usdt_irt else Decimal("0")
            prices = await asyncio.gather(
                *(self._binance_usdt(client, asset) for asset in assets)
            )
        return RawMarketQuotes(usdt_irt=usdt_irt, asset_usdt=dict(zip(assets, prices, strict=True)))

    async def _usdt_irt_toman(self, client: httpx.AsyncClient) -> Decimal:
        """Median toman price of USDT across the exchanges that agree."""
        results = await asyncio.gather(
            *(self._one_toman(client, source) for source in self.toman_sources)
        )
        prices = {name: price for name, price in results if price is not None}
        listed = ", ".join(f"{k}={v}" for k, v in sorted(prices.items())) or "none"
        if not prices:
            raise NoTomanRateError("no exchange returned a USDT toman price")
        center = Decimal(statistics.median(prices.values()))
        agreeing = {
            name: price
            for name, price in prices.items()
            if abs(price - center) <= center * AGREEMENT_SHARE
        }
        if len(agreeing) < MIN_AGREEING:
            logger.error("usdt toman sources disagree: %s", listed)
            raise NoTomanRateError(f"fewer than {MIN_AGREEING} exchanges agree: {listed}")
        dropped = sorted(set(prices) - set(agreeing))
        if dropped:
            logger.warning("usdt toman outliers dropped=%s from %s", dropped, listed)
        rate = Decimal(statistics.median(agreeing.values()))
        logger.info("usdt toman rate=%s from %s", rate, listed)
        return rate

    async def _one_toman(
        self, client: httpx.AsyncClient, source: TomanSource
    ) -> tuple[str, Decimal | None]:
        """One exchange's price; any failure or odd value counts as no answer."""
        try:
            async with asyncio.timeout(self.source_timeout):
                response = await client.get(source.url, params=source.params or None)
            response.raise_for_status()
            price = source.parse(response.json())
            if not price.is_finite() or price <= 0:
                raise ValueError(f"unusable price {price}")
        except Exception as exc:
            logger.warning(
                "usdt toman source failed source=%s error=%s",
                source.name,
                type(exc).__name__,
            )
            return source.name, None
        return source.name, price

    async def _binance_usdt(self, client: httpx.AsyncClient, asset: str) -> Decimal:
        symbol = _BINANCE_SYMBOLS[asset]
        response = await client.get(self.binance_url, params={"symbol": symbol})
        response.raise_for_status()
        payload = response.json()
        return Decimal(str(payload["price"]))
