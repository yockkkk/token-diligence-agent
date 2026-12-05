"""CoinGecko onchain data provider.

Two modes:
- Public GeckoTerminal endpoints (no key): real onchain data, rate limited.
- CoinGecko Onchain API (COINGECKO_API_KEY set): Analyst plan endpoints
  with higher limits, per the Long Tail hackathon complimentary access.

Endpoints used (both modes share the same paths and payload shape):
- GET /networks/solana/tokens/{address}
- GET /networks/solana/tokens/{address}/pools
- GET /search/pools?query={symbol}
"""
from __future__ import annotations

import httpx

from .config import settings
from .models import PoolInfo, Sourced, TokenSnapshot

PUBLIC_BASE = "https://api.geckoterminal.com/api/v2"
PRO_BASE = "https://pro-api.coingecko.com/api/v3/onchain"


def _f(v) -> float | None:
    try:
        return float(v) if v is not None else None
    except (TypeError, ValueError):
        return None


class CoinGeckoProvider:
    name = "coingecko"

    def __init__(self, client: httpx.AsyncClient | None = None):
        self._client = client
        self.base = PRO_BASE if settings.coingecko_api_key else PUBLIC_BASE
        self.headers = {"Accept": "application/json"}
        if settings.coingecko_api_key:
            self.headers["x-cg-pro-api-key"] = settings.coingecko_api_key

    async def _get(self, path: str) -> dict:
        client = self._client or httpx.AsyncClient(timeout=20)
        try:
            resp = await client.get(f"{self.base}{path}", headers=self.headers)
            resp.raise_for_status()
            return resp.json()
        finally:
            if self._client is None:
                await client.aclose()

    async def search_token(self, query: str) -> list[dict]:
        """Resolve a symbol/name query to candidate Solana tokens via pools.

        Pools whose base symbol exactly matches the query rank first, so a
        search for BONK returns BONK itself rather than an unrelated token
        that merely trades against it.
        """
        data = await self._get(f"/search/pools?query={query}&network=solana")
        seen: dict[str, dict] = {}
        q = query.strip().upper()
        for pool in data.get("data", []):
            rel = pool.get("relationships", {})
            base = rel.get("base_token", {}).get("data", {})
            token_id = base.get("id", "")
            mint = token_id.split("_", 1)[-1] if "_" in token_id else token_id
            if not mint or mint in seen:
                continue
            pool_name = pool.get("attributes", {}).get("name", "")
            base_symbol = pool_name.split("/")[0].strip().upper() if pool_name else ""
            seen[mint] = {
                "mint": mint,
                "pool_name": pool_name,
                "base_symbol": base_symbol,
                "exact_symbol_match": base_symbol == q,
                "reserve_usd": _f(pool.get("attributes", {}).get("reserve_in_usd")),
            }
        return sorted(
            seen.values(),
            key=lambda x: (x["exact_symbol_match"], x["reserve_usd"] or 0),
            reverse=True,
        )

    def parse_token(self, payload: dict, mint: str) -> TokenSnapshot:
        attr = payload.get("data", {}).get("attributes", {})
        src = f"GET {self.base}/networks/solana/tokens/{{address}}"
        vol = attr.get("volume_usd") or {}
        snap = TokenSnapshot(
            provider=self.name,
            sample=False,
            mint=mint,
            name=attr.get("name", ""),
            symbol=attr.get("symbol", ""),
            decimals=attr.get("decimals"),
            price_usd=Sourced(_f(attr.get("price_usd")), src),
            market_cap_usd=Sourced(_f(attr.get("market_cap_usd")), src),
            fdv_usd=Sourced(_f(attr.get("fdv_usd")), src),
            total_liquidity_usd=Sourced(_f(attr.get("total_reserve_in_usd")), src),
            volume_24h_usd=Sourced(_f(vol.get("h24")), src),
            total_supply=Sourced(_f(attr.get("normalized_total_supply")), src),
            extra={"coingecko_coin_id": attr.get("coingecko_coin_id")},
        )
        return snap

    def parse_pools(self, payload: dict) -> list[PoolInfo]:
        src = f"GET {self.base}/networks/solana/tokens/{{address}}/pools"
        pools: list[PoolInfo] = []
        for item in payload.get("data", []):
            a = item.get("attributes", {})
            rel = item.get("relationships", {})
            dex = rel.get("dex", {}).get("data", {}).get("id", "")
            pc = a.get("price_change_percentage") or {}
            vol = a.get("volume_usd") or {}
            tx = (a.get("transactions") or {}).get("h24") or {}
            tx_total = None
            if tx:
                tx_total = int(tx.get("buys", 0)) + int(tx.get("sells", 0))
            pools.append(
                PoolInfo(
                    address=a.get("address", ""),
                    name=a.get("name", ""),
                    dex=dex,
                    reserve_usd=_f(a.get("reserve_in_usd")),
                    volume_24h_usd=_f(vol.get("h24")),
                    price_change_24h_pct=_f(pc.get("h24")),
                    created_at=a.get("pool_created_at"),
                    transactions_24h=tx_total,
                    source=src,
                )
            )
        return sorted(pools, key=lambda p: p.reserve_usd or 0, reverse=True)

    async def fetch(self, mint: str) -> TokenSnapshot:
        token_payload = await self._get(f"/networks/solana/tokens/{mint}")
        pools: list[PoolInfo] = []
        for page in (1, 2):
            payload = await self._get(
                f"/networks/solana/tokens/{mint}/pools?page={page}"
            )
            page_pools = self.parse_pools(payload)
            pools.extend(page_pools)
            if len(page_pools) < 20:
                break
        pools.sort(key=lambda p: p.reserve_usd or 0, reverse=True)
        snap = self.parse_token(token_payload, mint)
        snap.pools = pools
        if snap.pools:
            top = snap.pools[0]
            src = top.source
            snap.price_change_24h_pct = Sourced(top.price_change_24h_pct, src)
        return snap
