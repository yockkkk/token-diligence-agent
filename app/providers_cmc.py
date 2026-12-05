"""CoinMarketCap data provider.

Live mode (CMC_API_KEY set) calls:
- GET /v1/cryptocurrency/quotes/latest   (price, market cap, volume, changes)
- GET /v1/cryptocurrency/info            (name, symbol, platform contract)
- GET /v1/cryptocurrency/listings/latest (rank context)

Sample mode (no key) replays recorded payloads from cmc_sample.json and
marks every value SAMPLE. Sample mode exists for offline development only;
the hackathon submission must run with a real key (see README).
"""
from __future__ import annotations

import json
from pathlib import Path

import httpx

from .config import settings
from .models import Sourced, TokenSnapshot

BASE = "https://pro-api.coinmarketcap.com"
SAMPLE_PATH = Path(__file__).with_name("cmc_sample.json")


def _f(v) -> float | None:
    try:
        return float(v) if v is not None else None
    except (TypeError, ValueError):
        return None


class CMCProvider:
    name = "coinmarketcap"

    def __init__(self, client: httpx.AsyncClient | None = None):
        self._client = client
        self.live = bool(settings.cmc_api_key)
        self.headers = {"Accept": "application/json"}
        if settings.cmc_api_key:
            self.headers["X-CMC_PRO_API_KEY"] = settings.cmc_api_key

    async def _get(self, path: str, params: dict) -> dict:
        client = self._client or httpx.AsyncClient(timeout=20)
        try:
            resp = await client.get(
                f"{BASE}{path}", headers=self.headers, params=params
            )
            resp.raise_for_status()
            return resp.json()
        finally:
            if self._client is None:
                await client.aclose()

    def parse_quotes(self, payload: dict, symbol: str, sample: bool) -> TokenSnapshot:
        data = (payload.get("data") or {}).get(symbol.upper()) or {}
        # quotes/latest returns a list when addressed by symbol in newer plans
        if isinstance(data, list):
            data = data[0] if data else {}
        quote = (data.get("quote") or {}).get("USD") or {}
        platform = data.get("platform") or {}
        src = "GET /v1/cryptocurrency/quotes/latest" + (" [SAMPLE]" if sample else "")
        return TokenSnapshot(
            provider=self.name,
            sample=sample,
            mint=platform.get("token_address", ""),
            name=data.get("name", ""),
            symbol=data.get("symbol", symbol.upper()),
            price_usd=Sourced(_f(quote.get("price")), src),
            market_cap_usd=Sourced(_f(quote.get("market_cap")), src),
            fdv_usd=Sourced(_f(quote.get("fully_diluted_market_cap")), src),
            volume_24h_usd=Sourced(_f(quote.get("volume_24h")), src),
            price_change_24h_pct=Sourced(_f(quote.get("percent_change_24h")), src),
            price_change_7d_pct=Sourced(_f(quote.get("percent_change_7d")), src),
            total_supply=Sourced(_f(data.get("total_supply")), src),
            circulating_supply=Sourced(_f(data.get("circulating_supply")), src),
            extra={
                "cmc_rank": data.get("cmc_rank"),
                "num_market_pairs": data.get("num_market_pairs"),
                "last_updated": quote.get("last_updated"),
            },
        )

    async def fetch_by_symbol(self, symbol: str) -> TokenSnapshot:
        if not self.live:
            payload = json.loads(SAMPLE_PATH.read_text(encoding="utf-8"))
            quotes = payload.get("quotes", {})
            if symbol.upper() not in (quotes.get("data") or {}):
                raise ValueError(
                    f"SAMPLE mode only contains {list((quotes.get('data') or {}).keys())}; "
                    "set CMC_API_KEY for live lookups."
                )
            return self.parse_quotes(quotes, symbol, sample=True)
        payload = await self._get(
            "/v1/cryptocurrency/quotes/latest", {"symbol": symbol.upper(), "convert": "USD"}
        )
        snap = self.parse_quotes(payload, symbol, sample=False)
        try:
            info = await self._get(
                "/v1/cryptocurrency/info", {"symbol": symbol.upper()}
            )
            info_data = (info.get("data") or {}).get(symbol.upper()) or {}
            if isinstance(info_data, list):
                info_data = info_data[0] if info_data else {}
            snap.extra["description"] = (info_data.get("description") or "")[:400]
            snap.extra["tags"] = info_data.get("tags") or []
        except httpx.HTTPError:
            snap.extra["info_error"] = "cryptocurrency/info call failed"
        return snap
