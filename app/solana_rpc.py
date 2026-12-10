"""Solana JSON-RPC reads: mint info, supply and holder concentration.

Read-only calls only. No signing, no transactions, no funds involved.

Public mainnet endpoints throttle getTokenLargestAccounts (a heavy
indexed method) with HTTP 429s and method blocks, so every call walks
an ordered endpoint chain with exponential backoff until one endpoint
answers. The chain comes from settings.solana_rpc_urls: SOLANA_RPC_URL
first, then built-in keyless public endpoints (SOLANA_RPC_URLS can
replace the chain entirely). The last endpoint that served a method
is tried first next time (sticky), and every attempt is logged on the
snapshot so the memo can disclose exactly what happened.

If every RPC endpoint fails for holder data and a CoinGecko API key
is configured, the CoinGecko Onchain token-info endpoint is tried as
a final fallback. Token info carries an aggregate holder
distribution (bucket shares such as top-10 %, plus a holder count),
not per-holder balances, so bucket mode can feed the top-10 risk
rules but never fabricates individual holder rows. (The older
CoinGecko /holders endpoint returns 404 on current plans and is not
used.) Otherwise holder concentration degrades gracefully and the
memo discloses the reason. Point SOLANA_RPC_URL at a dedicated RPC
(e.g. a free Helius key) for the most reliable holder data.
"""
from __future__ import annotations

import asyncio
import time
from urllib.parse import urlparse

import httpx

from .config import settings
from .models import HolderBuckets, HolderInfo, OnchainSnapshot, Sourced

CG_TOKEN_INFO_URL = (
    "https://pro-api.coingecko.com/api/v3/onchain"
    "/networks/solana/tokens/{mint}/info"
)

# JSON-RPC error codes / message fragments that mean "this endpoint
# will not serve this method" (move on) vs "slow down" (retry here).
_RATE_LIMIT_CODES = {429, -32029, -32005}
_BLOCKED_FRAGMENTS = ("blocked", "not available", "not allowed", "forbidden")


def _host(url: str) -> str:
    return urlparse(url).netloc or url


class RPCError(Exception):
    """One endpoint failed one call. `retryable` = worth a backoff retry
    on the same endpoint before moving down the chain. `cooldown` =
    seconds to skip this endpoint afterwards (transport failures and
    method blocks cool down longer than rate limits). `rate_limited`
    marks failures worth one more chain pass after a pause (shared
    public quotas reset in windows)."""

    def __init__(
        self,
        message: str,
        retryable: bool = False,
        retry_after: float | None = None,
        cooldown: float = 0.0,
        rate_limited: bool = False,
    ):
        super().__init__(message)
        self.retryable = retryable
        self.retry_after = retry_after
        self.cooldown = cooldown
        self.rate_limited = rate_limited


class SolanaRPC:
    def __init__(
        self,
        url: str | None = None,
        urls: list[str] | None = None,
        client: httpx.AsyncClient | None = None,
        sleep=asyncio.sleep,
        timeout: float = 10.0,
        attempts_per_endpoint: int = 2,
        rate_pass_delays: tuple[float, ...] = (4.0, 10.0),
        cg_api_key: str | None = None,
        clock=time.monotonic,
        largest_budget_s: float = 7.0,
        largest_attempt_timeout_s: float = 4.0,
    ):
        if urls:
            self.endpoints = list(urls)
        elif url:
            self.endpoints = [url]
        else:
            self.endpoints = list(settings.solana_rpc_urls)
        self.url = self.endpoints[0]
        self._client = client
        self._sleep = sleep
        self.timeout = timeout
        self.attempts_per_endpoint = max(1, attempts_per_endpoint)
        self.rate_pass_delays = tuple(rate_pass_delays)
        self.cg_api_key = settings.coingecko_api_key if cg_api_key is None else cg_api_key
        self._clock = clock
        # getTokenLargestAccounts is throttled on every public endpoint,
        # so its chain walk gets a hard time budget; when the budget
        # runs out the CoinGecko bucket fallback answers instead of
        # the user waiting through every retry pass.
        self.largest_budget_s = largest_budget_s
        self.largest_attempt_timeout_s = largest_attempt_timeout_s
        self._sticky: dict[str, int] = {}
        self._cooldown_until: dict[str, float] = {}
        self.attempts_log: list[str] = []

    # ------------------------------------------------------------------
    # transport
    # ------------------------------------------------------------------
    async def _post_once(
        self, url: str, method: str, params: list, timeout: float | None = None
    ) -> dict:
        effective_timeout = self.timeout if timeout is None else timeout
        client = self._client or httpx.AsyncClient(timeout=effective_timeout)
        try:
            resp = await client.post(
                url,
                json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params},
                headers={"User-Agent": "token-diligence-agent/1.0"},
                timeout=httpx.Timeout(effective_timeout),
            )
        except httpx.TimeoutException as exc:
            raise RPCError(
                f"timeout after {effective_timeout}s", retryable=True, cooldown=60.0
            ) from exc
        except httpx.TransportError as exc:
            raise RPCError(
                f"transport error: {exc}", retryable=True, cooldown=120.0
            ) from exc
        finally:
            if self._client is None:
                await client.aclose()

        if resp.status_code == 429:
            retry_after = None
            raw = resp.headers.get("retry-after")
            if raw:
                try:
                    retry_after = min(float(raw), 5.0)
                except ValueError:
                    retry_after = None
            raise RPCError(
                "HTTP 429 rate limited",
                retryable=True,
                retry_after=retry_after,
                cooldown=30.0,
                rate_limited=True,
            )
        if resp.status_code >= 500:
            raise RPCError(f"HTTP {resp.status_code}", retryable=True, cooldown=60.0)
        if resp.status_code != 200:
            raise RPCError(f"HTTP {resp.status_code}", retryable=False, cooldown=120.0)

        try:
            payload = resp.json()
        except ValueError as exc:
            raise RPCError("non-JSON response", retryable=True) from exc

        if "error" in payload:
            err = payload["error"] or {}
            code = err.get("code")
            message = str(err.get("message", err))
            lowered = message.lower()
            if code in _RATE_LIMIT_CODES or "too many" in lowered or "rate limit" in lowered:
                raise RPCError(
                    f"RPC {code}: {message}",
                    retryable=True,
                    cooldown=30.0,
                    rate_limited=True,
                )
            if any(frag in lowered for frag in _BLOCKED_FRAGMENTS):
                raise RPCError(f"RPC {code}: {message}", retryable=False, cooldown=120.0)
            raise RPCError(f"RPC {code}: {message}", retryable=False)
        return payload.get("result") or {}

    async def _call(
        self,
        method: str,
        params: list,
        budget_s: float | None = None,
        attempt_timeout: float | None = None,
    ) -> tuple[dict, str]:
        """Call `method` walking the endpoint chain. Returns
        (result, endpoint_url). Raises RPCError when every endpoint
        has failed. Endpoints in cooldown (recent transport failure,
        block or rate-limit exhaustion) are skipped unless every
        endpoint is cooling down.

        With `budget_s` set, the walk stops once the budget is spent
        (elapsed wall time or accumulated backoff, whichever is
        larger): no new attempt starts, and a retry pass whose pause
        would overrun the budget is skipped. The stop is logged so
        the memo discloses it."""
        started = self._clock()
        slept = 0.0

        def elapsed() -> float:
            return max(self._clock() - started, slept)

        def budget_spent() -> bool:
            return budget_s is not None and elapsed() >= budget_s

        n = len(self.endpoints)
        start = self._sticky.get(method, 0) % n
        order = [(start + i) % n for i in range(n)]
        now = self._clock()
        live = [i for i in order if self._cooldown_until.get(self.endpoints[i], 0) <= now]
        if live:
            skipped = n - len(live)
            if skipped:
                self.attempts_log.append(
                    f"{method}: skipped {skipped} endpoint(s) in cooldown"
                )
            order = live
        last_error: RPCError | None = None
        rate_limited_idx: list[int] = []
        for idx in order:
            if budget_spent():
                self.attempts_log.append(
                    f"{method}: time budget {budget_s}s spent; stopping chain"
                )
                break
            url = self.endpoints[idx]
            for attempt in range(1, self.attempts_per_endpoint + 1):
                if budget_spent():
                    break
                try:
                    result = await self._post_once(
                        url, method, params, timeout=attempt_timeout
                    )
                except RPCError as exc:
                    last_error = exc
                    self.attempts_log.append(
                        f"{method} via {_host(url)} attempt {attempt}: {exc}"
                    )
                    if exc.retryable and attempt < self.attempts_per_endpoint:
                        delay = exc.retry_after
                        if delay is None:
                            delay = min(0.5 * (2 ** (attempt - 1)), 4.0)
                        slept += delay
                        await self._sleep(delay)
                        continue
                    if exc.rate_limited:
                        rate_limited_idx.append(idx)
                    if exc.cooldown:
                        self._cooldown_until[url] = self._clock() + exc.cooldown
                    break  # next endpoint
                self._sticky[method] = idx
                self._cooldown_until.pop(url, None)
                self.attempts_log.append(f"{method} via {_host(url)}: ok")
                return result, url
        # Later passes: shared public quotas reset in windows, so the
        # endpoints that only rate-limited us get retried after growing
        # pauses. Transport-dead and method-blocked endpoints are not
        # retried here.
        for pass_no, delay in enumerate(self.rate_pass_delays, start=2):
            if not rate_limited_idx:
                break
            if budget_s is not None and elapsed() + delay > budget_s:
                self.attempts_log.append(
                    f"{method}: pass {pass_no} skipped; its {delay}s pause "
                    f"would overrun the {budget_s}s time budget"
                )
                break
            self.attempts_log.append(
                f"{method}: pass {pass_no} over {len(rate_limited_idx)} "
                f"rate-limited endpoint(s) after {delay}s"
            )
            slept += delay
            await self._sleep(delay)
            still_limited: list[int] = []
            for idx in rate_limited_idx:
                if budget_spent():
                    break
                url = self.endpoints[idx]
                try:
                    result = await self._post_once(
                        url, method, params, timeout=attempt_timeout
                    )
                except RPCError as exc:
                    last_error = exc
                    self.attempts_log.append(
                        f"{method} via {_host(url)} pass {pass_no}: {exc}"
                    )
                    if exc.rate_limited:
                        still_limited.append(idx)
                    if exc.cooldown:
                        self._cooldown_until[url] = self._clock() + exc.cooldown
                    continue
                self._sticky[method] = idx
                self._cooldown_until.pop(url, None)
                self.attempts_log.append(
                    f"{method} via {_host(url)} pass {pass_no}: ok"
                )
                return result, url
            rate_limited_idx = still_limited
        raise RPCError(
            f"{method} failed on all {n} endpoint(s); last error: {last_error}"
        )

    # ------------------------------------------------------------------
    # parsing
    # ------------------------------------------------------------------
    def parse_supply(self, result: dict) -> tuple[float | None, int | None]:
        value = result.get("value") or {}
        ui = value.get("uiAmount")
        return (float(ui) if ui is not None else None, value.get("decimals"))

    def parse_holders(self, result: dict, supply_ui: float | None) -> list[HolderInfo]:
        holders: list[HolderInfo] = []
        for row in result.get("value") or []:
            ui = row.get("uiAmount")
            if ui is None:
                continue
            pct = (float(ui) / supply_ui * 100) if supply_ui else 0.0
            holders.append(
                HolderInfo(
                    address=row.get("address", ""),
                    ui_amount=float(ui),
                    pct_of_supply=round(pct, 4),
                )
            )
        return holders

    def parse_cg_holder_buckets(self, payload: dict) -> HolderBuckets | None:
        """Parse data.attributes.holders from a CoinGecko token-info
        payload: {count, distribution_percentage {top_10, 11_20,
        21_40, rest} as string percentages, last_updated}. Returns
        None when the holders block is absent; individual fields are
        None-safe so a partial block still yields what it carries."""
        attrs = (payload.get("data") or {}).get("attributes") or {}
        holders = attrs.get("holders")
        if not isinstance(holders, dict):
            return None
        count = holders.get("count")
        try:
            count = int(count) if count is not None else None
        except (TypeError, ValueError):
            count = None
        buckets_pct: dict[str, float] = {}
        dist = holders.get("distribution_percentage")
        if isinstance(dist, dict):
            for key, raw in dist.items():
                try:
                    buckets_pct[str(key)] = round(float(raw), 4)
                except (TypeError, ValueError):
                    continue
        last_updated = holders.get("last_updated")
        return HolderBuckets(
            holder_count=count,
            top10_pct=buckets_pct.get("top_10"),
            buckets_pct=buckets_pct,
            last_updated=str(last_updated) if last_updated is not None else None,
        )

    async def _cg_holder_buckets(self, mint: str) -> HolderBuckets | None:
        client = self._client or httpx.AsyncClient(timeout=self.timeout)
        try:
            resp = await client.get(
                CG_TOKEN_INFO_URL.format(mint=mint),
                headers={
                    "Accept": "application/json",
                    "x-cg-pro-api-key": self.cg_api_key,
                    "User-Agent": "token-diligence-agent/1.0",
                },
            )
            resp.raise_for_status()
            payload = resp.json()
        finally:
            if self._client is None:
                await client.aclose()
        return self.parse_cg_holder_buckets(payload)

    # ------------------------------------------------------------------
    # fetch
    # ------------------------------------------------------------------
    async def fetch(self, mint: str) -> OnchainSnapshot:
        self.attempts_log = []
        snap = OnchainSnapshot(mint=mint, rpc_url=self.url)
        supply_ui: float | None = None
        try:
            supply_res, supply_url = await self._call("getTokenSupply", [mint])
            supply_ui, decimals = self.parse_supply(supply_res)
            snap.decimals = decimals
            snap.rpc_url = supply_url
            snap.supply = Sourced(
                supply_ui, f"Solana RPC getTokenSupply via {_host(supply_url)}"
            )
        except Exception as exc:  # keep analysing with market data only
            snap.holders_error = f"getTokenSupply failed: {exc}"
        try:
            info_res, _ = await self._call(
                "getAccountInfo", [mint, {"encoding": "jsonParsed"}]
            )
            parsed = ((info_res.get("value") or {}).get("data") or {}).get("parsed") or {}
            info = parsed.get("info") or {}
            snap.mint_authority = info.get("mintAuthority")
            snap.freeze_authority = info.get("freezeAuthority")
            if snap.decimals is None:
                snap.decimals = info.get("decimals")
        except Exception:
            pass  # authority info is a bonus signal, not a hard dependency
        try:
            largest, holders_url = await self._call(
                "getTokenLargestAccounts",
                [mint],
                budget_s=self.largest_budget_s,
                attempt_timeout=self.largest_attempt_timeout_s,
            )
            snap.holders = self.parse_holders(largest, supply_ui)
            snap.holders_endpoint = holders_url
            snap.holders_source = (
                f"Solana RPC getTokenLargestAccounts via {_host(holders_url)}"
            )
            snap.holders_error = ""
        except Exception as exc:
            snap.holders_error = (
                f"getTokenLargestAccounts unavailable on all "
                f"{len(self.endpoints)} RPC endpoint(s) ({exc})"
            )
            have_holder_data = False
            if self.cg_api_key:
                try:
                    buckets = await self._cg_holder_buckets(mint)
                    if buckets is not None and buckets.top10_pct is not None:
                        snap.holder_buckets = buckets
                        snap.holders_source = (
                            "CoinGecko Onchain API token info "
                            "(holder distribution buckets; RPC "
                            "largest-accounts unavailable)"
                        )
                        snap.holders_endpoint = CG_TOKEN_INFO_URL.format(mint=mint)
                        snap.holders_error = ""
                        have_holder_data = True
                        self.attempts_log.append(
                            "CoinGecko token info holders: ok "
                            f"(top_10={buckets.top10_pct}%, "
                            f"holder_count={buckets.holder_count})"
                        )
                    elif buckets is not None:
                        snap.holders_error += (
                            "; CoinGecko token info returned a holders "
                            "block without a top-10 distribution"
                        )
                        self.attempts_log.append(
                            "CoinGecko token info holders: no top_10 distribution"
                        )
                    else:
                        snap.holders_error += (
                            "; CoinGecko token info returned no holder "
                            "distribution"
                        )
                        self.attempts_log.append(
                            "CoinGecko token info holders: no holders block"
                        )
                except Exception as cg_exc:
                    snap.holders_error += (
                        f"; CoinGecko token-info fallback failed: {cg_exc}"
                    )
                    self.attempts_log.append(
                        f"CoinGecko token info holders: failed ({cg_exc})"
                    )
            if not have_holder_data:
                snap.holders_error += (
                    "; set SOLANA_RPC_URL to a dedicated RPC (e.g. a free "
                    "Helius key) or COINGECKO_API_KEY for holder data"
                )
        snap.rpc_attempts = list(self.attempts_log)
        return snap
