from __future__ import annotations

from decimal import Decimal

import httpx

from app.application.ports import RawMarketQuotes

# api.nobitex.ir was retired (NXDOMAIN) and apiv2's orderbook/trades answer 403
# to this server, so read the public market stats instead (prices in rials).
_DEFAULT_NOBITEX = (
    "https://apiv2.nobitex.ir/market/stats?srcCurrency=usdt&dstCurrency=rls"
)
_DEFAULT_TETHERLAND = "https://api.tetherland.com/currencies"
_DEFAULT_BINANCE = "https://api.binance.com/api/v3/ticker/price"
_BINANCE_SYMBOLS = {
    "BNB": "BNBUSDT",
    "ETH": "ETHUSDT",
    "TRX": "TRXUSDT",
    "POL": "POLUSDT",
}


class HttpMarketFeed:
    def __init__(
        self,
        *,
        nobitex_url: str = _DEFAULT_NOBITEX,
        tetherland_url: str = _DEFAULT_TETHERLAND,
        binance_url: str = _DEFAULT_BINANCE,
        timeout_seconds: float = 10.0,
    ) -> None:
        self.nobitex_url = nobitex_url
        self.tetherland_url = tetherland_url
        self.binance_url = binance_url
        self.timeout = timeout_seconds

    async def fetch(
        self, assets: tuple[str, ...], *, include_usdt_irt: bool = True
    ) -> RawMarketQuotes:
        async with httpx.AsyncClient(timeout=self.timeout) as client:
            usdt_irt = (
                await self._usdt_irt_toman(client) if include_usdt_irt else Decimal("0")
            )
            asset_usdt: dict[str, Decimal] = {}
            for asset in assets:
                asset_usdt[asset] = await self._binance_usdt(client, asset)
        return RawMarketQuotes(usdt_irt=usdt_irt, asset_usdt=asset_usdt)

    async def _usdt_irt_toman(self, client: httpx.AsyncClient) -> Decimal:
        try:
            return await self._nobitex_usdt_irt(client)
        except Exception:
            return await self._tetherland_usdt_irt(client)

    async def _nobitex_usdt_irt(self, client: httpx.AsyncClient) -> Decimal:
        response = await client.get(self.nobitex_url)
        response.raise_for_status()
        payload = response.json()
        latest_rls = Decimal(str(payload["stats"]["usdt-rls"]["latest"]))
        # The feed contract is toman per USDT; Nobitex stats quote rials.
        return latest_rls / 10

    async def _tetherland_usdt_irt(self, client: httpx.AsyncClient) -> Decimal:
        response = await client.get(self.tetherland_url)
        response.raise_for_status()
        payload = response.json()
        price = payload["data"]["currencies"]["USDT"]["price"]
        return Decimal(str(price))

    async def _binance_usdt(self, client: httpx.AsyncClient, asset: str) -> Decimal:
        symbol = _BINANCE_SYMBOLS[asset]
        response = await client.get(self.binance_url, params={"symbol": symbol})
        response.raise_for_status()
        payload = response.json()
        return Decimal(str(payload["price"]))
