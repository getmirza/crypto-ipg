from decimal import Decimal
from unittest.mock import MagicMock, patch

import httpx
import pytest
from app.infrastructure.markets import HttpMarketFeed, RawMarketQuotes


def _response(payload: dict[str, object], status_code: int = 200) -> MagicMock:
    response = MagicMock()
    response.status_code = status_code
    response.json.return_value = payload
    response.raise_for_status = MagicMock()
    if status_code >= 400:
        response.raise_for_status.side_effect = httpx.HTTPStatusError(
            "err", request=MagicMock(), response=response
        )
    return response


@pytest.mark.asyncio
async def test_http_feed_reads_nobitex_toman_and_binance_usdt() -> None:
    captured: list[str] = []

    class FakeClient:
        async def __aenter__(self) -> object:
            return self

        async def __aexit__(self, *args: object) -> None:
            return None

        async def get(self, url: str, params: dict[str, str] | None = None) -> MagicMock:
            captured.append(url)
            if "nobitex" in url:
                return _response({"lastTradePrice": "1234567"})
            symbol = (params or {}).get("symbol", "")
            prices = {
                "BNBUSDT": "601.25",
                "ETHUSDT": "4001.5",
                "TRXUSDT": "0.21",
                "POLUSDT": "0.49",
            }
            return _response({"symbol": symbol, "price": prices[symbol]})

    with patch("app.infrastructure.markets.httpx.AsyncClient", return_value=FakeClient()):
        feed = HttpMarketFeed()
        quotes = await feed.fetch(("BNB", "ETH", "TRX", "POL"))

    assert quotes == RawMarketQuotes(
        usdt_irt=Decimal("1234567"),
        asset_usdt={
            "BNB": Decimal("601.25"),
            "ETH": Decimal("4001.5"),
            "TRX": Decimal("0.21"),
            "POL": Decimal("0.49"),
        },
    )
    assert any("nobitex" in url for url in captured)


@pytest.mark.asyncio
async def test_http_feed_falls_back_to_tetherland_when_nobitex_fails() -> None:
    class FakeClient:
        async def __aenter__(self) -> object:
            return self

        async def __aexit__(self, *args: object) -> None:
            return None

        async def get(self, url: str, params: dict[str, str] | None = None) -> MagicMock:
            del params
            if "nobitex" in url:
                raise RuntimeError("dns")
            if "tetherland" in url:
                return _response(
                    {
                        "status": 200,
                        "data": {"currencies": {"USDT": {"price": 188150}}},
                    }
                )
            raise AssertionError(url)

    with patch("app.infrastructure.markets.httpx.AsyncClient", return_value=FakeClient()):
        quotes = await HttpMarketFeed().fetch(())

    assert quotes.usdt_irt == Decimal("188150")


@pytest.mark.asyncio
async def test_http_feed_skips_binance_when_no_assets() -> None:
    class FakeClient:
        async def __aenter__(self) -> object:
            return self

        async def __aexit__(self, *args: object) -> None:
            return None

        async def get(self, url: str, params: dict[str, str] | None = None) -> MagicMock:
            del params
            assert "nobitex" in url
            return _response({"lastTradePrice": "1000"})

    with patch("app.infrastructure.markets.httpx.AsyncClient", return_value=FakeClient()):
        quotes = await HttpMarketFeed().fetch(())

    assert quotes.usdt_irt == Decimal("1000")
    assert quotes.asset_usdt == {}
