from decimal import Decimal
from unittest.mock import MagicMock, patch

import httpx
import pytest

from app.infrastructure.markets import HttpMarketFeed, NoTomanRateError, RawMarketQuotes


def _response(payload: object, status_code: int = 200) -> MagicMock:
    response = MagicMock()
    response.status_code = status_code
    response.json.return_value = payload
    response.raise_for_status = MagicMock()
    if status_code >= 400:
        response.raise_for_status.side_effect = httpx.HTTPStatusError(
            "err", request=MagicMock(), response=response
        )
    return response


# Real response shapes seen on 2026-11-07 (prices trimmed).
NOBITEX_STATS = {  # rials
    "status": "ok",
    "stats": {"usdt-rls": {"bestSell": "2700000", "bestBuy": "2696520", "latest": "2698000"}},
}
WALLEX_DEPTH = {  # toman
    "result": {
        "ask": [{"price": 268800, "quantity": 3.4}],
        "bid": [{"price": 268600, "quantity": 10}],
    }
}
TABDEAL_DEPTH = {  # toman
    "asks": [["269400.0000000000000000", "30.29"]],
    "bids": [["269200.0000000000000000", "11.0"]],
}
EXIR_TICKER = {"symbol": "usdt-irt", "last": 268936}  # toman
BINANCE = {"BNBUSDT": "601.25", "ETHUSDT": "4001.5", "TRXUSDT": "0.21", "POLUSDT": "0.49"}


class FakeClient:
    """Answers by host; hosts in `down` fail like an unreachable exchange."""

    def __init__(self, down: frozenset[str] = frozenset()) -> None:
        self.down = down
        self.urls: list[str] = []

    async def __aenter__(self) -> "FakeClient":
        return self

    async def __aexit__(self, *args: object) -> None:
        return None

    async def get(self, url: str, params: dict[str, str] | None = None) -> MagicMock:
        self.urls.append(url)
        for host in self.down:
            if host in url:
                raise httpx.ConnectError("unreachable")
        if "nobitex" in url:
            return _response(NOBITEX_STATS)
        if "wallex" in url:
            return _response(WALLEX_DEPTH)
        if "tabdeal" in url:
            return _response(TABDEAL_DEPTH)
        if "exir" in url:
            return _response(EXIR_TICKER)
        if "binance" in url:
            symbol = (params or {}).get("symbol", "")
            return _response({"symbol": symbol, "price": BINANCE[symbol]})
        raise AssertionError(url)


async def _fetch(client: FakeClient, assets: tuple[str, ...] = ()) -> RawMarketQuotes:
    with patch("app.infrastructure.markets.httpx.AsyncClient", return_value=client):
        return await HttpMarketFeed().fetch(assets)


@pytest.mark.asyncio
async def test_toman_rate_is_the_median_of_all_exchanges() -> None:
    """Nobitex answers in rials and is divided by 10; the rest are toman."""
    quotes = await _fetch(FakeClient())
    # nobitex 269800, wallex mid 268700, tabdeal mid 269300, exir 268936
    assert quotes.usdt_irt == Decimal("269118")


@pytest.mark.asyncio
async def test_toman_rate_survives_exchanges_that_are_down() -> None:
    quotes = await _fetch(FakeClient(down=frozenset({"nobitex", "wallex"})))
    # tabdeal mid 269300, exir 268936
    assert quotes.usdt_irt == Decimal("269118")


@pytest.mark.asyncio
async def test_a_lone_exchange_is_not_trusted() -> None:
    """One exchange alone could be in the wrong unit; refuse instead of guessing."""
    client = FakeClient(down=frozenset({"nobitex", "wallex", "tabdeal"}))
    with pytest.raises(NoTomanRateError):
        await _fetch(client)


@pytest.mark.asyncio
async def test_no_exchange_answering_raises() -> None:
    client = FakeClient(down=frozenset({"nobitex", "wallex", "tabdeal", "exir"}))
    with pytest.raises(NoTomanRateError):
        await _fetch(client)


@pytest.mark.asyncio
async def test_crypto_prices_still_come_from_binance() -> None:
    quotes = await _fetch(FakeClient(), ("BNB", "ETH", "TRX", "POL"))
    assert quotes.asset_usdt == {
        "BNB": Decimal("601.25"),
        "ETH": Decimal("4001.5"),
        "TRX": Decimal("0.21"),
        "POL": Decimal("0.49"),
    }


@pytest.mark.asyncio
async def test_binance_skipped_when_no_assets() -> None:
    client = FakeClient()
    quotes = await _fetch(client)
    assert quotes.asset_usdt == {}
    assert not any("binance" in url for url in client.urls)


@pytest.mark.asyncio
async def test_an_exchange_in_the_wrong_unit_is_dropped() -> None:
    """Exir reporting rials (x10) must not move the price."""
    client = FakeClient()
    with patch.dict(EXIR_TICKER, {"last": 2689360}):
        quotes = await _fetch(client)
    # median of nobitex 269800, wallex 268700, tabdeal 269300
    assert quotes.usdt_irt == Decimal("269300")


@pytest.mark.asyncio
async def test_two_exchanges_that_disagree_are_refused() -> None:
    client = FakeClient(down=frozenset({"nobitex", "wallex"}))
    with patch.dict(EXIR_TICKER, {"last": 2689360}):
        with pytest.raises(NoTomanRateError):
            await _fetch(client)


@pytest.mark.asyncio
async def test_a_nan_price_counts_as_no_answer() -> None:
    with patch.dict(EXIR_TICKER, {"last": "NaN"}):
        quotes = await _fetch(FakeClient())
    # median of nobitex 269800, wallex 268700, tabdeal 269300
    assert quotes.usdt_irt == Decimal("269300")


@pytest.mark.asyncio
async def test_a_slow_exchange_is_cut_off() -> None:
    """A source that hangs is dropped after the per-source limit."""
    import asyncio
    import time

    class SlowWallex(FakeClient):
        async def get(self, url: str, params: dict[str, str] | None = None) -> MagicMock:
            if "wallex" in url:
                await asyncio.sleep(30)
            return await super().get(url, params)

    started = time.monotonic()
    with patch("app.infrastructure.markets.httpx.AsyncClient", return_value=SlowWallex()):
        quotes = await HttpMarketFeed(source_timeout_seconds=0.2).fetch(())
    assert time.monotonic() - started < 2
    # nobitex 269800, tabdeal 269300, exir 268936
    assert quotes.usdt_irt == Decimal("269300")
