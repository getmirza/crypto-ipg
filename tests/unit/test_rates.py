from datetime import UTC, datetime
from decimal import Decimal

import pytest
from app.application.rates import (
    RateService,
    RateUnavailable,
    UnsupportedCurrency,
)
from app.infrastructure.memory import StaticMarketFeed


class _Clock:
    def __init__(self, now: datetime) -> None:
        self.now = now

    def __call__(self) -> datetime:
        return self.now


def _feed(
    *,
    usdt_per_irt: Decimal = Decimal("1000000"),
    prices: dict[str, Decimal] | None = None,
) -> StaticMarketFeed:
    return StaticMarketFeed(
        usdt_per_irt=usdt_per_irt,
        asset_usdt=prices
        or {
            "BNB": Decimal("600"),
            "ETH": Decimal("4000"),
            "TRX": Decimal("0.20"),
            "POL": Decimal("0.50"),
        },
    )


def _service(
    feed: StaticMarketFeed | None = None,
    **kwargs: object,
) -> RateService:
    defaults: dict[str, object] = {
        "coin_usd": Decimal("0.01"),
        "cache_seconds": 30.0,
        "stale_after_seconds": 900.0,
        "overrides": {},
    }
    defaults.update(kwargs)
    return RateService(feed or _feed(), **defaults)  # type: ignore[arg-type]


async def test_book_exposes_usd_irr_and_crypto_pairs() -> None:
    book = await _service().book()
    pairs = {(pair.base, pair.quote): pair for pair in book.pairs}

    assert book.coin_usd == Decimal("0.01")
    assert book.stale is False
    assert pairs[("COIN", "USD")].rate == Decimal("0.01")
    assert pairs[("COIN", "USD")].source == "config"
    assert pairs[("USDT", "USD")].rate == Decimal("1")
    assert pairs[("USD", "IRR")].rate == Decimal("10000000")
    assert pairs[("USD", "IRT")].rate == Decimal("1000000")
    assert pairs[("USD", "IRR")].source == "iran_exchanges"
    assert pairs[("BNB", "USD")].rate == Decimal("600")
    assert pairs[("BNB", "USD")].source == "binance"


async def test_quote_ten_coins_to_bnb_at_six_hundred() -> None:
    quote = await _service().quote(
        from_currency="COIN",
        to_currency="BNB",
        amount=Decimal("10"),
    )

    assert quote.from_currency == "COIN"
    assert quote.to_currency == "BNB"
    assert quote.amount_in == Decimal("10")
    assert quote.amount_out == Decimal("0.00016667")
    assert quote.rate == Decimal("0.01") / Decimal("600")


async def test_quote_irr_to_usdt() -> None:
    quote = await _service().quote(
        from_currency="IRR",
        to_currency="USDT",
        amount=Decimal("20000000"),
    )

    assert quote.to_currency == "USDT"
    assert quote.amount_out == Decimal("2.00")
    assert quote.source == "iran_exchanges"


async def test_quote_irt_to_usdt_treats_toman_as_ten_rial() -> None:
    quote = await _service().quote(
        from_currency="IRT",
        to_currency="USDT",
        amount=Decimal("2000000"),
    )
    assert quote.amount_out == Decimal("2.00")


async def test_quote_usd_to_bnb() -> None:
    quote = await _service().quote(
        from_currency="USD",
        to_currency="BNB",
        amount=Decimal("0.10"),
    )
    assert quote.amount_out == Decimal("0.00016667")


async def test_same_currency_quote_only_quantizes() -> None:
    quote = await _service().quote(
        from_currency="USDT",
        to_currency="USDT",
        amount=Decimal("1.234"),
    )
    assert quote.amount_out == Decimal("1.23")
    assert quote.rate == Decimal("1")


async def test_override_skips_market_feed() -> None:
    feed = _feed()
    service = RateService(
        feed,
        coin_usd=Decimal("0.01"),
        cache_seconds=30,
        stale_after_seconds=900,
        overrides={
            "USDT_IRR": Decimal("5000000"),
            "BNB_USDT": Decimal("100"),
            "ETH_USDT": Decimal("2000"),
            "TRX_USDT": Decimal("0.1"),
            "POL_USDT": Decimal("0.2"),
        },
    )
    book = await service.book()
    pairs = {(pair.base, pair.quote): pair for pair in book.pairs}

    assert feed.fetch_calls == 0
    assert pairs[("USD", "IRR")].rate == Decimal("5000000")
    assert pairs[("USD", "IRR")].source == "config"
    assert pairs[("BNB", "USD")].rate == Decimal("100")
    assert pairs[("BNB", "USD")].source == "config"


async def test_cache_avoids_second_fetch() -> None:
    feed = _feed()
    clock = _Clock(datetime(2026, 8, 19, 2, 0, tzinfo=UTC))
    service = _service(feed, clock=clock)
    await service.book()
    await service.book()
    assert feed.fetch_calls == 1


async def test_stale_snapshot_used_when_feed_fails() -> None:
    feed = _feed()
    clock = _Clock(datetime(2026, 8, 19, 2, 0, tzinfo=UTC))
    service = _service(feed, clock=clock, cache_seconds=30)
    first = await service.book()
    assert first.stale is False

    async def boom(assets: tuple[str, ...]) -> object:
        raise RuntimeError("market down")

    feed.fetch = boom  # type: ignore[method-assign]
    clock.now = datetime(2026, 8, 19, 2, 2, tzinfo=UTC)
    stale = await service.book()
    assert stale.stale is True
    assert {(p.base, p.quote): p.rate for p in stale.pairs} == {
        (p.base, p.quote): p.rate for p in first.pairs
    }


async def test_unavailable_when_feed_fails_with_empty_cache() -> None:
    feed = _feed()

    async def boom(assets: tuple[str, ...]) -> object:
        raise RuntimeError("market down")

    feed.fetch = boom  # type: ignore[method-assign]
    with pytest.raises(RateUnavailable):
        await _service(feed).book()


async def test_unsupported_currency() -> None:
    with pytest.raises(UnsupportedCurrency):
        await _service().quote(
            from_currency="EUR",
            to_currency="USDT",
            amount=Decimal("1"),
        )


async def test_non_positive_amount_rejected() -> None:
    with pytest.raises(ValueError, match="amount"):
        await _service().quote(
            from_currency="USD",
            to_currency="BNB",
            amount=Decimal("0"),
        )
