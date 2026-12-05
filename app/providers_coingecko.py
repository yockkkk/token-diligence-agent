"""CoinGecko onchain data provider with rate-limit resilience.

Endpoint chain (first success wins; every hop is disclosed):
1. CoinGecko Onchain API (pro-api.coingecko.com) when COINGECKO_API_KEY
   is set with an Analyst/pro plan (COINGECKO_API_PLAN != "demo").
   With COINGECKO_API_PLAN=demo the key is sent as x-cg-demo-api-key to
   the public api.coingecko.com onchain endpoints instead.
2. Public GeckoTerminal endpoints (api.geckoterminal.com, no key).
3. Public CoinGecko onchain endpoints (api.coingecko.com, unauthenticated
   unless a demo key is configured).
4. DexScreener public API (api.dexscreener.com) for pool/liquidity data.

The public endpoints rate-limit shared egress IPs (HTTP 429), so each
endpoint is retried with backoff (Retry-After honored, waits capped)
before the chain moves on. Every figure keeps the source string of the
endpoint that actually served it, and fallbacks are recorded in
``provider.notes`` / ``provider.attempts`` so the agent can surface them
in the step stream — fallbacks are never silently substituted.

Endpoints used (CoinGecko/GeckoTerminal share paths and payload shape):
- GET /networks/solana/tokens/{address}
- GET /networks/solana/tokens/{address}/pools
- GET /search/pools?query={symbol}
DexScreener fallback:
- GET /latest/dex/tokens/{address}
- GET /latest/dex/search?q={symbol}
"""
from __future__ import annotations

import asyncio
import math
import random
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime

import httpx

from .config import settings
from .models import PoolInfo, Sourced, TokenSnapshot

PUBLIC_BASE = "https://api.geckoterminal.com/api/v2"
CG_PUBLIC_BASE = "https://api.coingecko.com/api/v3/onchain"
PRO_BASE = "https://pro-api.coingecko.com/api/v3/onchain"
DEXSCREENER_BASE = "https://api.dexscreener.com"

MAX_ATTEMPTS_PER_ENDPOINT = 3
MAX_RETRY_WAIT_S = 8.0
BASE_BACKOFF_S = 1.0
# Token-info enrichment is one extra call per candidate; cap it so a
# symbol with dozens of clones cannot stall resolution. Candidates
# beyond the cap are still scored on pool data alone.
MAX_ENRICHED_CANDIDATES = 6


def _f(v) -> float | None:
    try:
        return float(v) if v is not None else None
    except (TypeError, ValueError):
        return None


def _retry_after_s(resp: httpx.Response) -> float | None:
    raw = resp.headers.get("Retry-After")
    if not raw:
        return None
    try:
        return max(0.0, float(raw))
    except ValueError:
        pass
    try:
        when = parsedate_to_datetime(raw)
        if when is None:
            return None
        if when.tzinfo is None:
            when = when.replace(tzinfo=timezone.utc)
        return max(0.0, (when - datetime.now(timezone.utc)).total_seconds())
    except (TypeError, ValueError):
        return None


class Endpoint:
    """One hop in the fallback chain: base URL + headers + label."""

    def __init__(self, base: str, headers: dict, label: str):
        self.base = base
        self.headers = headers
        self.label = label


class CoinGeckoProvider:
    name = "coingecko"

    def __init__(
        self,
        client: httpx.AsyncClient | None = None,
        sleep=None,
    ):
        self._client = client
        self._sleep = sleep or asyncio.sleep
        self.attempts: list[str] = []
        self.notes: list[str] = []
        self.endpoints = self._build_endpoints()
        # Kept for source strings / backwards compatibility: the primary
        # endpoint base. Actual per-call serving base is tracked in
        # _served_base and passed to the parsers.
        self.base = self.endpoints[0].base
        self.headers = dict(self.endpoints[0].headers)
        self._served_base = self.base

    def _build_endpoints(self) -> list[Endpoint]:
        eps: list[Endpoint] = []
        key = settings.coingecko_api_key
        plan = (settings.coingecko_api_plan or "").strip().lower()
        if key and plan == "demo":
            eps.append(
                Endpoint(
                    CG_PUBLIC_BASE,
                    {"Accept": "application/json", "x-cg-demo-api-key": key},
                    "CoinGecko public onchain API (demo key)",
                )
            )
        elif key:
            eps.append(
                Endpoint(
                    PRO_BASE,
                    {"Accept": "application/json", "x-cg-pro-api-key": key},
                    "CoinGecko Onchain API (Analyst)",
                )
            )
        eps.append(
            Endpoint(
                PUBLIC_BASE,
                {"Accept": "application/json"},
                "GeckoTerminal public API",
            )
        )
        if not (key and plan == "demo"):
            eps.append(
                Endpoint(
                    CG_PUBLIC_BASE,
                    {"Accept": "application/json"},
                    "CoinGecko public onchain API",
                )
            )
        return eps

    # -- HTTP with retry + fallback -------------------------------------

    async def _get_from(self, ep: Endpoint, path: str) -> dict:
        client = self._client or httpx.AsyncClient(timeout=20)
        try:
            last_exc: Exception | None = None
            for attempt in range(1, MAX_ATTEMPTS_PER_ENDPOINT + 1):
                try:
                    resp = await client.get(f"{ep.base}{path}", headers=ep.headers)
                except httpx.HTTPError as exc:
                    last_exc = exc
                    self.attempts.append(
                        f"GET {ep.base}{path} -> transport error "
                        f"({type(exc).__name__}) attempt {attempt}"
                    )
                    if attempt < MAX_ATTEMPTS_PER_ENDPOINT:
                        await self._sleep(self._backoff(attempt, None))
                        continue
                    raise
                if resp.status_code == 429 or resp.status_code >= 500:
                    self.attempts.append(
                        f"GET {ep.base}{path} -> HTTP {resp.status_code} "
                        f"attempt {attempt}"
                    )
                    last_exc = httpx.HTTPStatusError(
                        f"HTTP {resp.status_code} from {ep.base}{path}",
                        request=resp.request,
                        response=resp,
                    )
                    if attempt < MAX_ATTEMPTS_PER_ENDPOINT:
                        await self._sleep(self._backoff(attempt, resp))
                        continue
                    raise last_exc
                resp.raise_for_status()
                self.attempts.append(f"GET {ep.base}{path} -> HTTP {resp.status_code}")
                return resp.json()
            raise last_exc or RuntimeError("unreachable")
        finally:
            if self._client is None:
                await client.aclose()

    def _backoff(self, attempt: int, resp: httpx.Response | None) -> float:
        wait = _retry_after_s(resp) if resp is not None else None
        if wait is None:
            wait = BASE_BACKOFF_S * (2 ** (attempt - 1))
            wait += random.uniform(0, 0.25 * wait)
        return min(wait, MAX_RETRY_WAIT_S)

    async def _get(self, path: str) -> dict:
        """GET path through the endpoint chain; first success wins."""
        errors: list[str] = []
        for i, ep in enumerate(self.endpoints):
            try:
                payload = await self._get_from(ep, path)
            except Exception as exc:  # noqa: BLE001 - chain must continue
                errors.append(f"{ep.label}: {exc}")
                if i + 1 < len(self.endpoints):
                    nxt = self.endpoints[i + 1]
                    self.notes.append(
                        f"{ep.label} unavailable ({_short_error(exc)}); "
                        f"falling back to {nxt.label}"
                    )
                continue
            self._served_base = ep.base
            if i > 0:
                self.notes.append(f"Served by {ep.label} after fallback")
            return payload
        raise RuntimeError(
            "All CoinGecko/GeckoTerminal endpoints failed for "
            f"{path}: " + "; ".join(errors)
        )

    async def _get_dexscreener(self, path: str) -> dict:
        ep = Endpoint(
            DEXSCREENER_BASE, {"Accept": "application/json"}, "DexScreener public API"
        )
        payload = await self._get_from(ep, path)
        self._served_base = DEXSCREENER_BASE
        return payload

    # -- search / resolve ------------------------------------------------

    async def search_token(self, query: str) -> list[dict]:
        """Find candidate Solana tokens for a symbol/name query via pools.

        Pools are aggregated per mint (pool count, total reserve, total
        24h volume, deepest single pool). Exact base-symbol matches rank
        first at this stage, but the final choice is made by
        ``resolve_token``, which scores every candidate — pool depth
        alone must never decide identity, because impostor tokens can
        park a large reserve in one pool with almost no trading. Falls
        back to DexScreener search when every CoinGecko/GeckoTerminal
        endpoint is unavailable.
        """
        try:
            data = await self._get(f"/search/pools?query={query}&network=solana")
        except Exception as exc:  # noqa: BLE001
            self.notes.append(
                f"Pool search unavailable on CoinGecko/GeckoTerminal "
                f"({_short_error(exc)}); falling back to DexScreener search"
            )
            data = await self._get_dexscreener(f"/latest/dex/search?q={query}")
            return self._parse_dexscreener_search(data, query)
        seen: dict[str, dict] = {}
        q = query.strip().upper()
        for pool in data.get("data", []):
            rel = pool.get("relationships", {})
            base = rel.get("base_token", {}).get("data", {})
            token_id = base.get("id", "")
            mint = token_id.split("_", 1)[-1] if "_" in token_id else token_id
            if not mint:
                continue
            attrs = pool.get("attributes", {})
            pool_name = attrs.get("name", "")
            base_symbol = pool_name.split("/")[0].strip().upper() if pool_name else ""
            reserve = _f(attrs.get("reserve_in_usd")) or 0.0
            volume = _f((attrs.get("volume_usd") or {}).get("h24")) or 0.0
            cand = seen.get(mint)
            if cand is None:
                cand = {
                    "mint": mint,
                    "pool_name": pool_name,
                    "base_symbol": base_symbol,
                    "exact_symbol_match": base_symbol == q,
                    "reserve_usd": reserve,
                    "total_reserve_usd": 0.0,
                    "volume_24h_usd": 0.0,
                    "pool_count": 0,
                    "holder_count": None,
                    "coingecko_coin_id": None,
                    "gt_score": None,
                    "source": f"GET {self._served_base}/search/pools",
                }
                seen[mint] = cand
            cand["pool_count"] += 1
            cand["total_reserve_usd"] += reserve
            cand["volume_24h_usd"] += volume
            if reserve >= (cand["reserve_usd"] or 0):
                cand["reserve_usd"] = reserve
                cand["pool_name"] = pool_name
        return sorted(
            seen.values(),
            key=lambda x: (x["exact_symbol_match"], x["total_reserve_usd"] or 0),
            reverse=True,
        )

    def _parse_dexscreener_search(self, data: dict, query: str) -> list[dict]:
        seen: dict[str, dict] = {}
        q = query.strip().upper()
        for pair in data.get("pairs") or []:
            if pair.get("chainId") != "solana":
                continue
            base = pair.get("baseToken") or {}
            mint = base.get("address", "")
            if not mint:
                continue
            reserve = _f((pair.get("liquidity") or {}).get("usd")) or 0.0
            volume = _f((pair.get("volume") or {}).get("h24")) or 0.0
            cand = seen.get(mint)
            if cand is None:
                cand = {
                    "mint": mint,
                    "pool_name": f"{base.get('symbol', '')} / "
                    f"{(pair.get('quoteToken') or {}).get('symbol', '')}",
                    "base_symbol": (base.get("symbol") or "").upper(),
                    "exact_symbol_match": (base.get("symbol") or "").upper() == q,
                    "reserve_usd": reserve,
                    "total_reserve_usd": 0.0,
                    "volume_24h_usd": 0.0,
                    "pool_count": 0,
                    "holder_count": None,
                    "coingecko_coin_id": None,
                    "gt_score": None,
                    "source": f"GET {DEXSCREENER_BASE}/latest/dex/search",
                }
                seen[mint] = cand
            cand["pool_count"] += 1
            cand["total_reserve_usd"] += reserve
            cand["volume_24h_usd"] += volume
            if reserve >= (cand["reserve_usd"] or 0):
                cand["reserve_usd"] = reserve
        return sorted(
            seen.values(),
            key=lambda x: (x["exact_symbol_match"], x["total_reserve_usd"] or 0),
            reverse=True,
        )

    # -- candidate enrichment + scored resolution -------------------------

    @staticmethod
    def parse_token_info(payload: dict) -> dict:
        """Identity signals from a token-info payload: holder count,
        CoinGecko coin id, gt_score. gt_score arrives either as a plain
        number or as an object with a ``score`` field; both parse."""
        attr = (payload.get("data") or {}).get("attributes") or {}
        holders = attr.get("holders") if isinstance(attr.get("holders"), dict) else {}
        count = holders.get("count")
        try:
            count = int(count) if count is not None else None
        except (TypeError, ValueError):
            count = None
        gt_raw = attr.get("gt_score")
        gt = _f(gt_raw.get("score")) if isinstance(gt_raw, dict) else _f(gt_raw)
        return {
            "holder_count": count,
            "coingecko_coin_id": attr.get("coingecko_coin_id"),
            "gt_score": gt,
            "name": attr.get("name", ""),
            "symbol": attr.get("symbol", ""),
        }

    async def fetch_token_info(self, mint: str) -> dict | None:
        """Token-info identity signals for one mint. Falls back to the
        token endpoint (coin id + volume, no holder count) when the
        info endpoint is unavailable; None when both fail."""
        try:
            payload = await self._get(f"/networks/solana/tokens/{mint}/info")
            info = self.parse_token_info(payload)
            info["source"] = (
                f"GET {self._served_base}/networks/solana/tokens/{{address}}/info"
            )
            return info
        except Exception as exc:  # noqa: BLE001 - enrichment is best-effort
            self.notes.append(
                f"Token-info lookup failed for {mint} ({_short_error(exc)}); "
                "trying token endpoint for identity signals"
            )
        try:
            payload = await self._get(f"/networks/solana/tokens/{mint}")
            attr = (payload.get("data") or {}).get("attributes") or {}
            return {
                "holder_count": None,
                "coingecko_coin_id": attr.get("coingecko_coin_id"),
                "gt_score": None,
                "name": attr.get("name", ""),
                "symbol": attr.get("symbol", ""),
                "volume_24h_usd": _f((attr.get("volume_usd") or {}).get("h24")),
                "total_reserve_usd": _f(attr.get("total_reserve_in_usd")),
                "source": (
                    f"GET {self._served_base}/networks/solana/tokens/{{address}}"
                ),
            }
        except Exception as exc:  # noqa: BLE001
            self.notes.append(
                f"Identity signals unavailable for {mint} ({_short_error(exc)})"
            )
            return None

    async def resolve_token(self, query: str) -> dict | None:
        """Score every same-symbol candidate and pick the real token.

        Pool search finds candidates; token-info enrichment adds holder
        count, CoinGecko coin id and gt_score; ``score_candidate``
        combines them with 24h volume and volume-discounted reserve so
        a clone with one deep, idle pool cannot outrank the canonical
        token. Returns {chosen, candidates, rejected, rationale} or
        None when search finds nothing.
        """
        candidates = await self.search_token(query)
        if not candidates:
            return None
        exact = [c for c in candidates if c["exact_symbol_match"]]
        pool = exact or candidates

        async def enrich(cand: dict) -> None:
            info = await self.fetch_token_info(cand["mint"])
            if not info:
                return
            cand["holder_count"] = info.get("holder_count")
            cand["coingecko_coin_id"] = info.get("coingecko_coin_id")
            cand["gt_score"] = info.get("gt_score")
            cand["info_source"] = info.get("source", "")
            # Token-endpoint fallback figures only fill gaps the pool
            # aggregation left empty.
            if info.get("volume_24h_usd") is not None and not cand.get(
                "volume_24h_usd"
            ):
                cand["volume_24h_usd"] = info["volume_24h_usd"]
            if info.get("total_reserve_usd") is not None and not cand.get(
                "total_reserve_usd"
            ):
                cand["total_reserve_usd"] = info["total_reserve_usd"]

        # Sequential on purpose: enrichment shares the provider's
        # fallback-chain state (_served_base, notes), and per-figure
        # source labels must name the endpoint that actually served
        # each candidate. Six short calls are cheap; mislabeled
        # provenance is not.
        for cand in pool[:MAX_ENRICHED_CANDIDATES]:
            await enrich(cand)

        for cand in pool:
            cand["score"], cand["score_reasons"] = score_candidate(cand)
        ranked = sorted(
            pool,
            key=lambda c: (
                c["score"],
                c["holder_count"] or 0,
                c["total_reserve_usd"] or 0,
            ),
            reverse=True,
        )
        chosen = ranked[0]
        rejected = ranked[1:]
        rationale = resolution_rationale(chosen, rejected)
        return {
            "query": query,
            "chosen": chosen,
            "candidates": ranked,
            "rejected": rejected,
            "rationale": rationale,
        }

    # -- parsers ----------------------------------------------------------

    def parse_token(
        self, payload: dict, mint: str, base: str | None = None
    ) -> TokenSnapshot:
        attr = payload.get("data", {}).get("attributes", {})
        src = f"GET {base or self._served_base}/networks/solana/tokens/{{address}}"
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

    def parse_pools(
        self, payload: dict, base: str | None = None
    ) -> list[PoolInfo]:
        src = f"GET {base or self._served_base}/networks/solana/tokens/{{address}}/pools"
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

    def parse_dexscreener_token(self, payload: dict, mint: str) -> TokenSnapshot:
        """Build a snapshot from DexScreener /latest/dex/tokens/{mint}.

        Only figures DexScreener actually reports are filled; supply is
        left unset (Solana RPC provides onchain supply separately).
        """
        src = f"GET {DEXSCREENER_BASE}/latest/dex/tokens/{{address}}"
        pairs = [
            p
            for p in (payload.get("pairs") or [])
            if p.get("chainId") == "solana"
            and (p.get("baseToken") or {}).get("address") == mint
        ]
        if not pairs:
            raise ValueError(f"DexScreener has no Solana pairs for {mint}")
        pools = self._dexscreener_pools(pairs)
        top = max(pairs, key=lambda p: _f((p.get("liquidity") or {}).get("usd")) or 0)
        base_tok = top.get("baseToken") or {}
        total_liq = sum(
            _f((p.get("liquidity") or {}).get("usd")) or 0 for p in pairs
        )
        total_vol = sum(_f((p.get("volume") or {}).get("h24")) or 0 for p in pairs)
        snap = TokenSnapshot(
            provider=self.name,
            sample=False,
            mint=mint,
            name=base_tok.get("name", ""),
            symbol=base_tok.get("symbol", ""),
            price_usd=Sourced(_f(top.get("priceUsd")), src),
            market_cap_usd=Sourced(_f(top.get("marketCap")), src),
            fdv_usd=Sourced(_f(top.get("fdv")), src),
            total_liquidity_usd=Sourced(total_liq, src),
            volume_24h_usd=Sourced(total_vol, src),
            price_change_24h_pct=Sourced(
                _f((top.get("priceChange") or {}).get("h24")), src
            ),
            extra={"served_by": "DexScreener public API (fallback)"},
        )
        snap.pools = pools
        return snap

    def _dexscreener_pools(self, pairs: list[dict]) -> list[PoolInfo]:
        src = f"GET {DEXSCREENER_BASE}/latest/dex/tokens/{{address}}"
        pools: list[PoolInfo] = []
        for p in pairs:
            base_tok = p.get("baseToken") or {}
            quote_tok = p.get("quoteToken") or {}
            tx = (p.get("txns") or {}).get("h24") or {}
            tx_total = None
            if tx:
                tx_total = int(tx.get("buys", 0)) + int(tx.get("sells", 0))
            created_ms = p.get("pairCreatedAt")
            created = None
            if created_ms:
                created = datetime.fromtimestamp(
                    created_ms / 1000, tz=timezone.utc
                ).isoformat()
            pools.append(
                PoolInfo(
                    address=p.get("pairAddress", ""),
                    name=f"{base_tok.get('symbol', '')} / {quote_tok.get('symbol', '')}",
                    dex=p.get("dexId", ""),
                    reserve_usd=_f((p.get("liquidity") or {}).get("usd")),
                    volume_24h_usd=_f((p.get("volume") or {}).get("h24")),
                    price_change_24h_pct=_f((p.get("priceChange") or {}).get("h24")),
                    created_at=created,
                    transactions_24h=tx_total,
                    source=src,
                )
            )
        return sorted(pools, key=lambda p: p.reserve_usd or 0, reverse=True)

    # -- fetch --------------------------------------------------------------

    async def fetch(self, mint: str) -> TokenSnapshot:
        try:
            token_payload = await self._get(f"/networks/solana/tokens/{mint}")
        except Exception as exc:  # noqa: BLE001
            self.notes.append(
                f"Token data unavailable on CoinGecko/GeckoTerminal "
                f"({_short_error(exc)}); falling back to DexScreener"
            )
            payload = await self._get_dexscreener(f"/latest/dex/tokens/{mint}")
            snap = self.parse_dexscreener_token(payload, mint)
            self._attach_disclosure(snap)
            return snap

        snap = self.parse_token(token_payload, mint, base=self._served_base)

        pools: list[PoolInfo] = []
        try:
            for page in (1, 2):
                payload = await self._get(
                    f"/networks/solana/tokens/{mint}/pools?page={page}"
                )
                page_pools = self.parse_pools(payload, base=self._served_base)
                pools.extend(page_pools)
                if len(page_pools) < 20:
                    break
        except Exception as exc:  # noqa: BLE001
            self.notes.append(
                f"Pool data unavailable on CoinGecko/GeckoTerminal "
                f"({_short_error(exc)}); falling back to DexScreener pools"
            )
            payload = await self._get_dexscreener(f"/latest/dex/tokens/{mint}")
            pairs = [
                p
                for p in (payload.get("pairs") or [])
                if p.get("chainId") == "solana"
                and (p.get("baseToken") or {}).get("address") == mint
            ]
            pools = self._dexscreener_pools(pairs)

        pools.sort(key=lambda p: p.reserve_usd or 0, reverse=True)
        snap.pools = pools
        if snap.pools:
            top = snap.pools[0]
            if snap.price_change_24h_pct is None:
                snap.price_change_24h_pct = Sourced(
                    top.price_change_24h_pct, top.source
                )
        self._attach_disclosure(snap)
        return snap

    def _attach_disclosure(self, snap: TokenSnapshot) -> None:
        snap.extra["provider_attempts"] = list(self.attempts)
        if self.notes:
            snap.extra["fallback_notes"] = list(self.notes)


def _short_error(exc: Exception) -> str:
    if isinstance(exc, httpx.HTTPStatusError):
        return f"HTTP {exc.response.status_code}"
    text = str(exc)
    return text[:120] if text else type(exc).__name__


# -- candidate scoring -----------------------------------------------------
#
# Symbol resolution scores identity, not pool depth. A canonical token
# has many holders, a CoinGecko coin id, a decent gt_score and real
# trading volume; an impostor typically has a handful of holders, no
# coin id, and sometimes one deep pool whose reserve never trades
# (fake depth). Weights are log-scaled so orders of magnitude decide,
# and reserve only counts in proportion to the volume that validates
# it: full credit when 24h volume is at least 1% of reserve, linearly
# discounted below that, minimal credit when volume is unknown.


def score_candidate(cand: dict) -> tuple[float, list[str]]:
    """Score one resolution candidate; returns (score, reason strings)."""
    score = 0.0
    reasons: list[str] = []

    if cand.get("exact_symbol_match"):
        score += 25.0
        reasons.append("exact symbol match")

    holders = cand.get("holder_count")
    if holders is not None:
        score += 10.0 * math.log10(holders + 1)
        reasons.append(f"{holders:,} holders")
    else:
        reasons.append("holder count unavailable")

    coin_id = cand.get("coingecko_coin_id")
    if coin_id:
        score += 40.0
        reasons.append(f"CoinGecko coin id '{coin_id}'")
    else:
        reasons.append("no CoinGecko coin id")

    gt = cand.get("gt_score")
    if gt is not None:
        score += 0.3 * max(0.0, min(100.0, gt))
        reasons.append(f"gt_score {gt:g}")

    volume = cand.get("volume_24h_usd")
    reserve = cand.get("total_reserve_usd") or cand.get("reserve_usd") or 0.0
    if volume is not None:
        score += 5.0 * math.log10(volume + 1)
        reasons.append(f"24h volume ${volume:,.0f}")
    if reserve > 0:
        if volume is None:
            effective = reserve * 0.05
            reasons.append("reserve unverified (no volume data)")
        else:
            ratio = volume / reserve
            effective = reserve * min(1.0, ratio / 0.01)
            if reserve >= 100_000 and ratio < 0.001:
                reasons.append(
                    "deep reserve with negligible volume (fake-depth discount)"
                )
        score += 5.0 * math.log10(effective + 1)
    return round(score, 2), reasons


def resolution_rationale(chosen: dict, rejected: list[dict]) -> str:
    """One-line human rationale for the step stream and the memo."""
    parts: list[str] = []
    holders = chosen.get("holder_count")
    if holders is not None:
        parts.append(f"{holders:,} holders")
    if chosen.get("coingecko_coin_id"):
        parts.append(f"CoinGecko coin id '{chosen['coingecko_coin_id']}'")
    if chosen.get("gt_score") is not None:
        parts.append(f"gt_score {chosen['gt_score']:g}")
    if chosen.get("volume_24h_usd") is not None:
        parts.append(f"24h volume ${chosen['volume_24h_usd']:,.0f}")
    if rejected:
        parts.append(
            f"{len(rejected)} same-symbol candidate(s) rejected"
        )
    return ", ".join(parts) if parts else "best-scoring candidate"
