from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from decimal import ROUND_HALF_UP, Decimal

from app.application.ports import MarketFeed, RawMarketQuotes

CRYPTO_ASSETS = ("BNB", "ETH", "TRX", "POL")
STABLE_USD = frozenset({"USD", "USDT", "USDC"})
SUPPORTED_CURRENCIES = frozenset({*STABLE_USD, "IRR", "IRT", "COIN", *CRYPTO_ASSETS})
_AMOUNT_QUANT = {
    "USD": Decimal("0.01"),
    "USDT": Decimal("0.01"),
    "USDC": Decimal("0.01"),
    "IRR": Decimal("1"),
    "IRT": Decimal("1"),
    "COIN": Decimal("1"),
    "BNB": Decimal("0.00000001"),
    "ETH": Decimal("0.00000001"),
    "TRX": Decimal("0.00000001"),
    "POL": Decimal("0.00000001"),
}
_PUBLISHED_PAIRS = (
    ("COIN", "USD"),
    ("USDT", "USD"),
    ("USDC", "USD"),
    ("USD", "IRR"),
    ("USD", "IRT"),
    ("BNB", "USD"),
    ("ETH", "USD"),
    ("TRX", "USD"),
    ("POL", "USD"),
)


class RateUnavailable(Exception):
    """Market rates could not be resolved."""


class UnsupportedCurrency(ValueError):
    """Currency is not part of the IPG rate book."""


@dataclass(frozen=True, slots=True)
class RatePair:
    base: str
    quote: str
    rate: Decimal
    source: str


@dataclass(frozen=True, slots=True)
class RateBook:
    as_of: datetime
    stale: bool
    coin_usd: Decimal
    pairs: tuple[RatePair, ...]


@dataclass(frozen=True, slots=True)
class Quote:
    from_currency: str
    to_currency: str
    amount_in: Decimal
    amount_out: Decimal
    rate: Decimal
    as_of: datetime
    stale: bool
    source: str


@dataclass(frozen=True, slots=True)
class _Snapshot:
    as_of: datetime
    stale: bool
    usd_per: dict[str, Decimal]
    sources: dict[str, str]


def _now() -> datetime:
    return datetime.now(UTC)


def _positive(value: Decimal, *, label: str) -> Decimal:
    amount = Decimal(value)
    if amount <= 0:
        raise RateUnavailable(f"{label} must be positive")
    return amount


def _quantize_amount(amount: Decimal, currency: str) -> Decimal:
    quant = _AMOUNT_QUANT[currency]
    quantized = amount.quantize(quant, rounding=ROUND_HALF_UP)
    if quantized <= 0:
        raise ValueError("quoted amount is too small")
    return quantized


def _published_rate(base: str, quote: str, rate: Decimal) -> Decimal:
    if base in {"IRR", "IRT"} or quote in {"IRR", "IRT"}:
        return rate.quantize(Decimal("1"), rounding=ROUND_HALF_UP)
    return rate.normalize()


def _pair_source(sources: dict[str, str], left: str, right: str) -> str:
    items: list[str] = []
    for code in (left, right):
        source = sources[code]
        if source != "peg" and source not in items:
            items.append(source)
    return ",".join(items) if items else "peg"


class RateService:
    def __init__(
        self,
        feed: MarketFeed,
        *,
        coin_usd: Decimal = Decimal("0.01"),
        cache_seconds: float = 30.0,
        stale_after_seconds: float = 900.0,
        overrides: dict[str, Decimal] | None = None,
        clock: Callable[[], datetime] | None = None,
    ) -> None:
        self._feed = feed
        self._coin_usd = _positive(coin_usd, label="COIN_USD")
        self._cache_seconds = cache_seconds
        self._stale_after_seconds = stale_after_seconds
        self._overrides = {
            key.upper(): _positive(value, label=key)
            for key, value in (overrides or {}).items()
        }
        self._clock = clock or _now
        self._cache: _Snapshot | None = None

    async def book(self) -> RateBook:
        snapshot = await self._snapshot()
        pairs = tuple(
            RatePair(
                base=base,
                quote=quote,
                rate=_published_rate(base, quote, snapshot.usd_per[base] / snapshot.usd_per[quote]),
                source=_pair_source(snapshot.sources, base, quote),
            )
            for base, quote in _PUBLISHED_PAIRS
        )
        return RateBook(
            as_of=snapshot.as_of,
            stale=snapshot.stale,
            coin_usd=self._coin_usd,
            pairs=pairs,
        )

    async def quote(
        self,
        *,
        from_currency: str,
        to_currency: str,
        amount: Decimal,
    ) -> Quote:
        source = from_currency.upper()
        target = to_currency.upper()
        if source not in SUPPORTED_CURRENCIES or target not in SUPPORTED_CURRENCIES:
            raise UnsupportedCurrency(f"{from_currency}->{to_currency}")
        if amount <= 0:
            raise ValueError("amount must be positive")
        snapshot = await self._snapshot()
        rate = snapshot.usd_per[source] / snapshot.usd_per[target]
        amount_out = _quantize_amount(Decimal(amount) * rate, target)
        return Quote(
            from_currency=source,
            to_currency=target,
            amount_in=Decimal(amount),
            amount_out=amount_out,
            rate=rate,
            as_of=snapshot.as_of,
            stale=snapshot.stale,
            source=_pair_source(snapshot.sources, source, target),
        )

    async def _snapshot(self) -> _Snapshot:
        now = self._clock()
        cached = self._cache
        if cached is not None and (now - cached.as_of).total_seconds() < self._cache_seconds:
            return cached
        try:
            fresh = await self._fetch(now)
        except Exception as exc:
            if cached is not None and (
                (now - cached.as_of).total_seconds() < self._stale_after_seconds
            ):
                stale = replace(cached, stale=True)
                self._cache = stale
                return stale
            raise RateUnavailable("market rates unavailable") from exc
        self._cache = fresh
        return fresh

    async def _fetch(self, now: datetime) -> _Snapshot:
        need_irr = "USDT_IRR" not in self._overrides
        need_assets = tuple(
            asset
            for asset in CRYPTO_ASSETS
            if f"{asset}_USDT" not in self._overrides
        )
        fetched: RawMarketQuotes | None = None
        if need_irr or need_assets:
            fetched = await self._feed.fetch(need_assets, include_usdt_irt=need_irr)

        if need_irr:
            assert fetched is not None
            irr_per_usdt = _positive(fetched.usdt_irt * 10, label="USDT_IRR")
        else:
            irr_per_usdt = self._overrides["USDT_IRR"]
        usd_per: dict[str, Decimal] = {
            "USD": Decimal("1"),
            "USDT": Decimal("1"),
            "USDC": Decimal("1"),
            "COIN": self._coin_usd,
            "IRR": Decimal("1") / irr_per_usdt,
            "IRT": Decimal("10") / irr_per_usdt,
        }
        sources: dict[str, str] = {
            "USD": "peg",
            "USDT": "peg",
            "USDC": "peg",
            "COIN": "config",
            "IRR": "config" if not need_irr else "iran_exchanges",
            "IRT": "config" if not need_irr else "iran_exchanges",
        }
        for asset in CRYPTO_ASSETS:
            override_key = f"{asset}_USDT"
            if override_key in self._overrides:
                usd_per[asset] = self._overrides[override_key]
                sources[asset] = "config"
            else:
                assert fetched is not None
                usd_per[asset] = _positive(
                    fetched.asset_usdt[asset],
                    label=override_key,
                )
                sources[asset] = "binance"
        return _Snapshot(as_of=now, stale=False, usd_per=usd_per, sources=sources)
