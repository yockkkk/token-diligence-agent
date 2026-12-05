"""CoinMarketCap data provider.

Live mode (CMC_API_KEY set) calls:
- GET /v1/cryptocurrency/map             (symbol -> CMC id + platform mint)
- GET /v1/cryptocurrency/quotes/latest   (price, market cap, volume, changes)
- GET /v1/cryptocurrency/info            (name, symbol, platform contract)
- GET /v1/cryptocurrency/listings/latest (rank context)

Symbol resolution goes through the CMC map endpoint first: the exact
symbol match on the Solana platform with the best rank wins, and quotes
are then fetched by CMC id. Resolving by id (never by slug) avoids
look-alike tokens — e.g. symbol BONK resolves to Bonk itself, not to
megaBONK (which a slug lookup for "bonk" would return).

Sample mode (no key) replays recorded payloads from cmc_sample.json and
marks every value SAMPLE. Sample mode exists for offline development only;
the hackathon submission must run with a real key (see README).
"""
from __future__ import annotations

import asyncio
import json
from pathlib import Path

import httpx

from .config import settings
from .models import Sourced, TokenSnapshot

BASE = "https://pro-api.coinmarketcap.com"
# Figure source strings name the full endpoint URL so a memo reader can
# see at a glance that CMC-mode market figures came from CoinMarketCap,
# never from a CoinGecko onchain endpoint.
QUOTES_SRC = f"GET {BASE}/v1/cryptocurrency/quotes/latest"
MAP_SRC = f"GET {BASE}/v1/cryptocurrency/map"
INFO_SRC = f"GET {BASE}/v1/cryptocurrency/info"
SAMPLE_PATH = Path(__file__).with_name("cmc_sample.json")


def _f(v) -> float | None:
    try:
        return float(v) if v is not None else None
    except (TypeError, ValueError):
        return None


class CMCProvider:
    name = "coinmarketcap"

    def __init__(self, client: httpx.AsyncClient | None = None, sleep=None):
        self._client = client
        self._sleep = sleep or asyncio.sleep
        self.live = bool(settings.cmc_api_key)
        self.headers = {"Accept": "application/json"}
        if settings.cmc_api_key:
            self.headers["X-CMC_PRO_API_KEY"] = settings.cmc_api_key
        self.notes: list[str] = []

    async def _get(self, path: str, params: dict) -> dict:
        client = self._client or httpx.AsyncClient(timeout=20)
        try:
            last_exc: Exception | None = None
            for attempt in range(1, 4):
                try:
                    resp = await client.get(
                        f"{BASE}{path}", headers=self.headers, params=params
                    )
                except httpx.HTTPError as exc:
                    last_exc = exc
                    if attempt < 3:
                        await self._sleep(min(2.0 * attempt, 8.0))
                        continue
                    raise
                if resp.status_code == 429 or resp.status_code >= 500:
                    last_exc = httpx.HTTPStatusError(
                        f"HTTP {resp.status_code} from {path}",
                        request=resp.request,
                        response=resp,
                    )
                    if attempt < 3:
                        wait = 2.0 * attempt
                        raw = resp.headers.get("Retry-After")
                        if raw:
                            try:
                                wait = max(0.0, float(raw))
                            except ValueError:
                                pass
                        await self._sleep(min(wait, 8.0))
                        continue
                    raise last_exc
                resp.raise_for_status()
                return resp.json()
            raise last_exc or RuntimeError("unreachable")
        finally:
            if self._client is None:
                await client.aclose()

    # -- resolution --------------------------------------------------------

    def pick_map_entry(self, payload: dict, symbol: str) -> dict | None:
        """Pick the CMC map entry for an exact symbol.

        Preference: exact symbol (case-insensitive) > Solana platform >
        active > best (lowest) rank. Entries whose symbol merely
        contains the query never win.
        """
        entries = payload.get("data") or []
        q = symbol.strip().upper()
        exact = [e for e in entries if (e.get("symbol") or "").upper() == q]
        if not exact:
            return None

        def score(e: dict):
            platform = e.get("platform") or {}
            on_solana = (platform.get("slug") or "").lower() == "solana" or (
                platform.get("name") or ""
            ).lower() == "solana"
            rank = e.get("rank")
            return (
                1 if on_solana else 0,
                1 if e.get("is_active", 1) else 0,
                -(rank if isinstance(rank, int) else 10**9),
            )

        return max(exact, key=score)

    async def resolve_symbol(self, symbol: str) -> dict | None:
        """Resolve a symbol via CMC map. Returns {id, name, symbol, mint}
        or None when CMC has no exact-symbol entry (live mode only)."""
        if not self.live:
            return None
        payload = await self._get(
            "/v1/cryptocurrency/map",
            {"symbol": symbol.strip().upper(), "aux": "platform"},
        )
        entry = self.pick_map_entry(payload, symbol)
        if entry is None:
            return None
        platform = entry.get("platform") or {}
        return {
            "id": entry.get("id"),
            "name": entry.get("name", ""),
            "symbol": (entry.get("symbol") or symbol).upper(),
            "mint": platform.get("token_address", ""),
            "rank": entry.get("rank"),
            "source": MAP_SRC,
        }

    # -- parsing -------------------------------------------------------------

    def parse_quotes(self, payload: dict, symbol: str, sample: bool) -> TokenSnapshot:
        data = (payload.get("data") or {}).get(symbol.upper()) or {}
        # quotes/latest returns a list when addressed by symbol in newer plans
        if isinstance(data, list):
            data = data[0] if data else {}
        return self._snapshot_from_quote(data, symbol, sample)

    def parse_quotes_by_id(
        self, payload: dict, cmc_id: int, symbol: str
    ) -> TokenSnapshot:
        data = (payload.get("data") or {}).get(str(cmc_id)) or {}
        if isinstance(data, list):
            data = data[0] if data else {}
        return self._snapshot_from_quote(data, symbol, sample=False)

    def _snapshot_from_quote(
        self, data: dict, symbol: str, sample: bool
    ) -> TokenSnapshot:
        quote = (data.get("quote") or {}).get("USD") or {}
        platform = data.get("platform") or {}
        src = QUOTES_SRC + (" [SAMPLE]" if sample else "")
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
                "cmc_id": data.get("id"),
                "cmc_rank": data.get("cmc_rank"),
                "num_market_pairs": data.get("num_market_pairs"),
                "last_updated": quote.get("last_updated"),
            },
        )

    # -- fetch -----------------------------------------------------------------

    async def fetch_by_symbol(
        self, symbol: str, resolved: dict | None = None
    ) -> TokenSnapshot:
        if not self.live:
            payload = json.loads(SAMPLE_PATH.read_text(encoding="utf-8"))
            quotes = payload.get("quotes", {})
            if symbol.upper() not in (quotes.get("data") or {}):
                raise ValueError(
                    f"SAMPLE mode only contains {list((quotes.get('data') or {}).keys())}; "
                    "set CMC_API_KEY for live lookups."
                )
            return self.parse_quotes(quotes, symbol, sample=True)

        if resolved is None:
            try:
                resolved = await self.resolve_symbol(symbol)
            except httpx.HTTPError as exc:
                self.notes.append(
                    f"CMC symbol map unavailable ({exc}); resolving by symbol quotes"
                )

        if resolved and resolved.get("id"):
            payload = await self._get(
                "/v1/cryptocurrency/quotes/latest",
                {"id": resolved["id"], "convert": "USD"},
            )
            snap = self.parse_quotes_by_id(payload, resolved["id"], symbol)
            snap.extra["resolved_via"] = resolved["source"]
            if not snap.mint and resolved.get("mint"):
                snap.mint = resolved["mint"]
            info_params = {"id": resolved["id"]}
        else:
            payload = await self._get(
                "/v1/cryptocurrency/quotes/latest",
                {"symbol": symbol.upper(), "convert": "USD"},
            )
            snap = self.parse_quotes(payload, symbol, sample=False)
            snap.extra["resolved_via"] = QUOTES_SRC + " (symbol)"
            info_params = {"symbol": symbol.upper()}

        try:
            info = await self._get("/v1/cryptocurrency/info", info_params)
            info_data = {}
            data_map = info.get("data") or {}
            if resolved and resolved.get("id"):
                info_data = data_map.get(str(resolved["id"])) or {}
            if not info_data:
                info_data = data_map.get(symbol.upper()) or {}
            if isinstance(info_data, list):
                info_data = info_data[0] if info_data else {}
            snap.extra["description"] = (info_data.get("description") or "")[:400]
            snap.extra["tags"] = info_data.get("tags") or []
            snap.extra["info_source"] = INFO_SRC
        except httpx.HTTPError:
            snap.extra["info_error"] = "cryptocurrency/info call failed"
        if self.notes:
            snap.extra["fallback_notes"] = list(self.notes)
        return snap
