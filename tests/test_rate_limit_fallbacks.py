"""Rate-limit resilience: 429 retry, endpoint fallback chain with
disclosure, /api/analyze error JSON, and CMC-first symbol resolution."""
import asyncio
import json
from pathlib import Path

import httpx
import pytest
from fastapi.testclient import TestClient

from app import agent as agent_module
from app.config import settings
from app.main import app
from app.models import OnchainSnapshot, Sourced
from app.providers_cmc import CMCProvider
from app.providers_coingecko import CG_PUBLIC_BASE, PUBLIC_BASE, CoinGeckoProvider
from app.solana_rpc import SolanaRPC

FIX = Path(__file__).parent / "fixtures"
USDC_MINT = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"
BONK_MINT = "DezXAZ8z7PnrnRJjz3wXBoRgixCa6xjnB7YaB1pPB263"


def load(name):
    return json.loads((FIX / name).read_text(encoding="utf-8"))


def no_sleep_factory(record: list):
    async def fake_sleep(seconds):
        record.append(seconds)

    return fake_sleep


@pytest.fixture()
def no_cg_key(monkeypatch):
    monkeypatch.setattr(settings, "coingecko_api_key", "")
    monkeypatch.setattr(settings, "coingecko_api_plan", "analyst")


def make_provider(handler, sleeps: list) -> CoinGeckoProvider:
    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    return CoinGeckoProvider(client=client, sleep=no_sleep_factory(sleeps))


# -- 429 retry then success ---------------------------------------------------


def test_429_retry_then_success(no_cg_key):
    calls = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        if request.url.host == "api.geckoterminal.com" and calls["n"] == 1:
            return httpx.Response(429, headers={"Retry-After": "0"})
        if "/pools" in request.url.path:
            return httpx.Response(200, json=load("gt_pools_usdc.json"))
        return httpx.Response(200, json=load("gt_token_usdc.json"))

    sleeps: list = []
    provider = make_provider(handler, sleeps)
    snap = asyncio.run(provider.fetch(USDC_MINT))

    assert snap.symbol == "USDC"
    assert sleeps == [0.0], "Retry-After: 0 must be honored"
    assert any("HTTP 429" in a for a in provider.attempts)
    assert PUBLIC_BASE in snap.price_usd.source


def test_429_retry_after_is_capped(no_cg_key):
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(429, headers={"Retry-After": "3600"})

    sleeps: list = []
    provider = make_provider(handler, sleeps)
    with pytest.raises(Exception):
        asyncio.run(provider._get(f"/networks/solana/tokens/{USDC_MINT}"))
    assert sleeps and max(sleeps) <= 8.0


# -- fallback chain with disclosure --------------------------------------------


def test_fallback_to_coingecko_public_disclosed(no_cg_key):
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.host == "api.geckoterminal.com":
            return httpx.Response(429, headers={"Retry-After": "0"})
        if "/pools" in request.url.path:
            return httpx.Response(200, json=load("gt_pools_usdc.json"))
        return httpx.Response(200, json=load("gt_token_usdc.json"))

    provider = make_provider(handler, [])
    snap = asyncio.run(provider.fetch(USDC_MINT))

    assert snap.symbol == "USDC"
    assert CG_PUBLIC_BASE in snap.price_usd.source, "figure must name its real source"
    assert all(CG_PUBLIC_BASE in p.source for p in snap.pools)
    notes = " ".join(provider.notes)
    assert "GeckoTerminal" in notes and "falling back" in notes
    assert snap.extra["fallback_notes"] == provider.notes


def test_fallback_to_dexscreener_disclosed(no_cg_key):
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.host == "api.dexscreener.com":
            return httpx.Response(200, json=load("dexscreener_tokens_bonk.json"))
        return httpx.Response(429, headers={"Retry-After": "0"})

    provider = make_provider(handler, [])
    snap = asyncio.run(provider.fetch(BONK_MINT))

    assert snap.symbol == "BONK"
    assert "dexscreener.com" in snap.price_usd.source
    assert snap.total_liquidity_usd.value == pytest.approx(8400000.25 + 1600000.0)
    assert len(snap.pools) == 2, "non-Solana pairs must be filtered out"
    assert snap.pools[0].dex == "raydium"
    notes = " ".join(provider.notes)
    assert "DexScreener" in notes
    assert snap.extra["served_by"].startswith("DexScreener")


def test_search_falls_back_to_dexscreener(no_cg_key):
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.host == "api.dexscreener.com":
            return httpx.Response(200, json=load("dexscreener_tokens_bonk.json"))
        return httpx.Response(429, headers={"Retry-After": "0"})

    provider = make_provider(handler, [])
    results = asyncio.run(provider.search_token("BONK"))

    assert results and results[0]["mint"] == BONK_MINT
    assert results[0]["exact_symbol_match"] is True
    assert "dexscreener.com" in results[0]["source"]


# -- /api/analyze never 500s -----------------------------------------------------


def test_analyze_returns_error_json_on_provider_failure(monkeypatch):
    async def boom(self, mint):
        raise RuntimeError("All endpoints failed: HTTP 429")

    monkeypatch.setattr(CoinGeckoProvider, "fetch", boom)
    client = TestClient(app)
    r = client.get("/api/analyze", params={"q": USDC_MINT, "provider": "coingecko"})

    assert r.status_code == 200
    body = r.json()
    assert "429" in body["error"]
    assert isinstance(body["steps"], list) and body["steps"]


def test_analyze_stream_emits_error_event_on_failure(monkeypatch):
    async def boom(self, mint):
        raise RuntimeError("provider down")

    monkeypatch.setattr(CoinGeckoProvider, "fetch", boom)
    client = TestClient(app)
    with client.stream("GET", "/api/analyze/stream", params={"q": USDC_MINT}) as resp:
        body = "".join(resp.iter_text())
    assert '"type": "error"' in body
    assert "provider down" in body


# -- CMC symbol resolution ---------------------------------------------------------

CMC_MAP_BONK = {
    "data": [
        {
            "id": 6116,
            "name": "megaBONK",
            "symbol": "MBONK",
            "slug": "megabonk",
            "rank": 4000,
            "is_active": 1,
            "platform": {"name": "Solana", "slug": "solana", "token_address": "MBONKx"},
        },
        {
            "id": 99999,
            "name": "Bonk Clone",
            "symbol": "BONK",
            "slug": "bonk-clone",
            "rank": 9000,
            "is_active": 1,
            "platform": {"name": "BNB Smart Chain", "slug": "bnb", "token_address": "0xclone"},
        },
        {
            "id": 23095,
            "name": "Bonk",
            "symbol": "BONK",
            "slug": "bonk",
            "rank": 60,
            "is_active": 1,
            "platform": {
                "name": "Solana",
                "slug": "solana",
                "token_address": BONK_MINT,
            },
        },
    ]
}

CMC_QUOTES_BONK = {
    "data": {
        "23095": {
            "id": 23095,
            "name": "Bonk",
            "symbol": "BONK",
            "cmc_rank": 60,
            "num_market_pairs": 300,
            "total_supply": 87981000000000,
            "circulating_supply": 87981000000000,
            "platform": {"token_address": BONK_MINT},
            "quote": {
                "USD": {
                    "price": 0.00000174,
                    "market_cap": 1500000000,
                    "fully_diluted_market_cap": 1600000000,
                    "volume_24h": 6100000,
                    "percent_change_24h": 2.5,
                    "percent_change_7d": -1.2,
                    "last_updated": "2026-12-05T12:00:00Z",
                }
            },
        }
    }
}


@pytest.fixture()
def cmc_live(monkeypatch):
    monkeypatch.setattr(settings, "cmc_api_key", "test-key-not-real")


def make_cmc(handler) -> CMCProvider:
    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    return CMCProvider(client=client, sleep=no_sleep_factory([]))


def test_cmc_resolve_symbol_picks_solana_bonk_not_megabonk(cmc_live):
    seen = {}

    def handler(request: httpx.Request) -> httpx.Response:
        seen["path"] = request.url.path
        seen["params"] = dict(request.url.params)
        return httpx.Response(200, json=CMC_MAP_BONK)

    cmc = make_cmc(handler)
    resolved = asyncio.run(cmc.resolve_symbol("BONK"))

    assert seen["path"] == "/v1/cryptocurrency/map"
    assert seen["params"].get("symbol") == "BONK"
    assert "slug" not in seen["params"], "slug lookup would hit megaBONK"
    assert resolved["id"] == 23095
    assert resolved["mint"] == BONK_MINT
    assert resolved["symbol"] == "BONK"


def test_cmc_fetch_by_symbol_quotes_by_id(cmc_live):
    paths = []

    def handler(request: httpx.Request) -> httpx.Response:
        paths.append((request.url.path, dict(request.url.params)))
        if request.url.path.endswith("/map"):
            return httpx.Response(200, json=CMC_MAP_BONK)
        if request.url.path.endswith("/quotes/latest"):
            assert request.url.params.get("id") == "23095"
            return httpx.Response(200, json=CMC_QUOTES_BONK)
        return httpx.Response(
            200,
            json={"data": {"23095": {"description": "Bonk.", "tags": ["memes"]}}},
        )

    cmc = make_cmc(handler)
    snap = asyncio.run(cmc.fetch_by_symbol("BONK"))

    assert snap.symbol == "BONK"
    assert snap.mint == BONK_MINT
    assert snap.price_usd.value == pytest.approx(0.00000174)
    assert snap.extra["resolved_via"] == (
        "GET https://pro-api.coinmarketcap.com/v1/cryptocurrency/map"
    )


def test_agent_cmc_path_never_uses_geckoterminal_search(monkeypatch, cmc_live):
    async def forbidden_search(self, query):
        raise AssertionError("CMC mode must not resolve via GeckoTerminal search")

    real_fetch = CMCProvider.fetch_by_symbol

    async def fake_cmc_fetch(self, symbol, resolved=None):
        assert resolved and resolved["id"] == 23095
        cmc = make_cmc(
            lambda req: httpx.Response(
                200,
                json=CMC_MAP_BONK
                if req.url.path.endswith("/map")
                else CMC_QUOTES_BONK
                if req.url.path.endswith("/quotes/latest")
                else {"data": {}},
            )
        )
        return await real_fetch(cmc, symbol, resolved=resolved)

    async def fake_resolve(self, symbol):
        return {
            "id": 23095,
            "name": "Bonk",
            "symbol": "BONK",
            "mint": BONK_MINT,
            "rank": 60,
            "source": "GET /v1/cryptocurrency/map",
        }

    async def fake_cg_fetch(self, mint):
        raise RuntimeError("pool enrichment unavailable")

    async def fake_onchain(self, mint):
        return OnchainSnapshot(
            mint=mint,
            rpc_url="test",
            supply=Sourced(87981000000000.0, "Solana RPC getTokenSupply"),
            decimals=5,
            holders=[],
            holders_source="test",
        )

    monkeypatch.setattr(CoinGeckoProvider, "search_token", forbidden_search)
    monkeypatch.setattr(CoinGeckoProvider, "fetch", fake_cg_fetch)
    monkeypatch.setattr(CMCProvider, "resolve_symbol", fake_resolve)
    monkeypatch.setattr(CMCProvider, "fetch_by_symbol", fake_cmc_fetch)
    monkeypatch.setattr(SolanaRPC, "fetch", fake_onchain)

    async def collect():
        events = []
        async for ev in agent_module.run_analysis("BONK", "coinmarketcap"):
            events.append(ev)
        return events

    events = asyncio.run(collect())
    messages = [e.get("message", "") for e in events]
    assert any("CoinMarketCap map" in m for m in messages)
    memo_events = [e for e in events if e["type"] == "memo"]
    assert memo_events, "CMC path must still produce a memo"
    assert memo_events[0]["memo"]["token"]["symbol"] == "BONK"
    assert memo_events[0]["memo"]["token"]["mint"] == BONK_MINT
