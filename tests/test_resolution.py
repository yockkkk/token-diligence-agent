"""Scored symbol resolution: impostor clones must never outrank the
canonical token on pool depth alone.

Reproduces the live BONK failure: an impostor "Bonk" mint
(BonkUg9t...UhwWY, 84 holders, no CoinGecko coin id) parked $1.69M in
one Raydium CLMM pool trading ~$0.94/day and beat the real BONK
(DezXAZ...PB263, 1,015,140 holders, coin id "bonk") under the old
deepest-pool heuristic.
"""
import asyncio
import json
from pathlib import Path

import httpx
import pytest

from app import agent as agent_module
from app.config import settings
from app.models import OnchainSnapshot, Sourced
from app.providers_cmc import CMCProvider
from app.providers_coingecko import CoinGeckoProvider, score_candidate
from app.solana_rpc import SolanaRPC

FIX = Path(__file__).parent / "fixtures"
BONK_MINT = "DezXAZ8z7PnrnRJjz3wXBoRgixCa6xjnB7YaB1pPB263"
CLONE_MINT = "BonkUg9t46HnxF4erZzmnB4Ae6oEcDS4V66zqUoUhwWY"
FAKE_MINT = "FakeBonk11111111111111111111111111111111111"

INFO_BY_MINT = {
    BONK_MINT: "cg_token_info_bonk_real.json",
    CLONE_MINT: "cg_token_info_bonk_clone.json",
    FAKE_MINT: "cg_token_info_bonk_fake.json",
}

TOKEN_PAYLOAD = {
    "data": {
        "id": f"solana_{BONK_MINT}",
        "type": "token",
        "attributes": {
            "address": BONK_MINT,
            "name": "Bonk",
            "symbol": "BONK",
            "decimals": 5,
            "coingecko_coin_id": "bonk",
            "price_usd": "0.00000174",
            "market_cap_usd": "1500000000",
            "fdv_usd": "1600000000",
            "total_reserve_in_usd": "1300000",
            "volume_usd": {"h24": "4300000"},
            "normalized_total_supply": "87981000000000",
        },
    }
}

POOLS_PAYLOAD = {
    "data": [
        {
            "id": "solana_RealBonkPoolOne11111111111111111111111111",
            "type": "pool",
            "attributes": {
                "address": "RealBonkPoolOne11111111111111111111111111",
                "name": "BONK / SOL",
                "reserve_in_usd": "800000",
                "volume_usd": {"h24": "3200000"},
                "price_change_percentage": {"h24": "2.5"},
                "pool_created_at": "2023-01-01T00:00:00Z",
                "transactions": {"h24": {"buys": 100, "sells": 90}},
            },
            "relationships": {"dex": {"data": {"id": "raydium"}}},
        }
    ]
}


def load(name):
    return json.loads((FIX / name).read_text(encoding="utf-8"))


@pytest.fixture()
def no_keys(monkeypatch):
    monkeypatch.setattr(settings, "coingecko_api_key", "")
    monkeypatch.setattr(settings, "coingecko_api_plan", "analyst")
    monkeypatch.setattr(settings, "cmc_api_key", "")


async def _no_sleep(seconds):
    return None


def make_handler(real_info_fails=False, clone_volume=None):
    search_payload = load("gt_search_pools_bonk.json")
    if clone_volume is not None:
        search_payload["data"][0]["attributes"]["volume_usd"]["h24"] = str(
            clone_volume
        )

    def handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path.endswith("/search/pools"):
            return httpx.Response(200, json=search_payload)
        if path.endswith("/info"):
            mint = path.split("/tokens/")[1].split("/")[0]
            if real_info_fails and mint == BONK_MINT:
                return httpx.Response(500)
            name = INFO_BY_MINT.get(mint)
            if name is None:
                return httpx.Response(404)
            return httpx.Response(200, json=load(name))
        if path.endswith("/pools"):
            return httpx.Response(200, json=POOLS_PAYLOAD)
        if "/tokens/" in path:
            # Bare token endpoint: when real_info_fails, identity
            # signals for the real mint are fully unavailable (the
            # agent's market fetch is faked separately in agent tests).
            if real_info_fails and path.endswith(f"/tokens/{BONK_MINT}"):
                return httpx.Response(500)
            return httpx.Response(200, json=TOKEN_PAYLOAD)
        return httpx.Response(404)

    return handler


def make_provider(handler) -> CoinGeckoProvider:
    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    return CoinGeckoProvider(client=client, sleep=_no_sleep)


# -- scoring units -----------------------------------------------------------


def test_parse_token_info_object_and_number_gt_score():
    info = CoinGeckoProvider.parse_token_info(load("cg_token_info_bonk_real.json"))
    assert info["holder_count"] == 1015140
    assert info["coingecko_coin_id"] == "bonk"
    assert info["gt_score"] == 82.5

    numeric = CoinGeckoProvider.parse_token_info(load("cg_token_info_bonk.json"))
    assert numeric["gt_score"] == 82.5  # plain-number shape also parses

    clone = CoinGeckoProvider.parse_token_info(load("cg_token_info_bonk_clone.json"))
    assert clone["holder_count"] == 84
    assert clone["coingecko_coin_id"] is None


def test_score_fake_depth_discount():
    real = {
        "exact_symbol_match": True,
        "holder_count": 1015140,
        "coingecko_coin_id": "bonk",
        "gt_score": 82.5,
        "volume_24h_usd": 4300000.0,
        "total_reserve_usd": 1300000.0,
    }
    clone = {
        "exact_symbol_match": True,
        "holder_count": 84,
        "coingecko_coin_id": None,
        "gt_score": 18.4,
        "volume_24h_usd": 0.94,
        "total_reserve_usd": 1690000.0,
    }
    real_score, _ = score_candidate(real)
    clone_score, clone_reasons = score_candidate(clone)
    assert real_score > clone_score + 50
    assert any("fake-depth" in r for r in clone_reasons)
    assert any("84 holders" in r for r in clone_reasons)


# -- provider resolution --------------------------------------------------------


def test_resolve_picks_real_bonk_over_clone(no_keys):
    provider = make_provider(make_handler())
    resolution = asyncio.run(provider.resolve_token("BONK"))

    assert resolution["chosen"]["mint"] == BONK_MINT
    rejected_mints = {c["mint"] for c in resolution["rejected"]}
    assert rejected_mints == {CLONE_MINT, FAKE_MINT}
    # The WIF/BONK pool's base token is not a BONK candidate at all.
    assert all(c["exact_symbol_match"] for c in resolution["candidates"])
    assert "1,015,140 holders" in resolution["rationale"]
    assert "CoinGecko coin id 'bonk'" in resolution["rationale"]
    assert "2 same-symbol candidate(s) rejected" in resolution["rationale"]
    chosen = resolution["chosen"]
    assert chosen["score"] > resolution["rejected"][0]["score"]


def test_search_aggregates_pools_per_mint(no_keys):
    provider = make_provider(make_handler())
    results = asyncio.run(provider.search_token("BONK"))
    by_mint = {c["mint"]: c for c in results}
    assert by_mint[BONK_MINT]["pool_count"] == 2
    assert by_mint[BONK_MINT]["total_reserve_usd"] == 1300000.0
    assert by_mint[BONK_MINT]["volume_24h_usd"] == 4300000.0
    assert by_mint[CLONE_MINT]["reserve_usd"] == 1690000.0


# -- agent end-to-end -------------------------------------------------------------


def wire_agent(monkeypatch, handler):
    """Route the agent's CoinGecko calls through a MockTransport provider
    so the real scoring code runs end to end."""
    backing = make_provider(handler)
    # Capture the real implementations before patching the class, or
    # the backing provider would recurse into the fakes.
    real_resolve = CoinGeckoProvider.resolve_token
    real_info = CoinGeckoProvider.fetch_token_info

    async def fake_resolve(self, query):
        return await real_resolve(backing, query)

    async def fake_info(self, mint):
        return await real_info(backing, mint)

    async def fake_fetch(self, mint):
        snap = backing.parse_token(TOKEN_PAYLOAD, mint)
        snap.pools = backing.parse_pools(POOLS_PAYLOAD)
        return snap

    async def fake_onchain(self, mint):
        return OnchainSnapshot(
            mint=mint,
            rpc_url="test",
            supply=Sourced(87981000000000.0, "Solana RPC getTokenSupply"),
            decimals=5,
            holders=[],
            holders_source="test",
        )

    monkeypatch.setattr(CoinGeckoProvider, "resolve_token", fake_resolve)
    monkeypatch.setattr(CoinGeckoProvider, "fetch_token_info", fake_info)
    monkeypatch.setattr(CoinGeckoProvider, "fetch", fake_fetch)
    monkeypatch.setattr(SolanaRPC, "fetch", fake_onchain)


def collect_events(query, provider="coingecko"):
    async def run():
        return [ev async for ev in agent_module.run_analysis(query, provider)]

    return asyncio.run(run())


def test_agent_memo_flags_impostors_and_resolves_real_bonk(monkeypatch, no_keys):
    wire_agent(monkeypatch, make_handler())
    events = collect_events("BONK")

    messages = [e.get("message", "") for e in events]
    assert any("1,015,140 holders" in m for m in messages)
    assert any("same-symbol candidate(s) rejected" in m for m in messages)

    memo = [e["memo"] for e in events if e["type"] == "memo"][0]
    assert memo["token"]["mint"] == BONK_MINT
    flags = {f["code"]: f for f in memo["risk"]["flags"]}
    assert "IMPOSTOR_TOKENS" in flags
    flag = flags["IMPOSTOR_TOKENS"]
    # Chosen token is the confirmed highest-holder candidate: low.
    assert flag["severity"] == "low"
    assert CLONE_MINT in flag["detail"]
    assert "84 holders" in flag["detail"]
    assert memo["resolution"]["chosen_mint"] == BONK_MINT
    assert memo["resolution"]["chosen_is_highest_holder"] is True
    assert len(memo["resolution"]["rejected"]) == 2


def test_agent_cmc_crosscheck_switches_to_cmc_mint(monkeypatch, no_keys):
    monkeypatch.setattr(settings, "cmc_api_key", "test-key-not-real")
    # Real BONK token-info is down and the clone trades enough to win
    # CoinGecko scoring; CMC's map must override to the canonical mint.
    wire_agent(
        monkeypatch, make_handler(real_info_fails=True, clone_volume=50000.0)
    )

    async def fake_cmc_resolve(self, symbol):
        return {
            "id": 23095,
            "name": "Bonk",
            "symbol": "BONK",
            "mint": BONK_MINT,
            "rank": 60,
            "source": "GET /v1/cryptocurrency/map",
        }

    monkeypatch.setattr(CMCProvider, "resolve_symbol", fake_cmc_resolve)
    events = collect_events("BONK")

    messages = [e.get("message", "") for e in events]
    assert any("switching" in m and BONK_MINT in m for m in messages)

    memo = [e["memo"] for e in events if e["type"] == "memo"][0]
    assert memo["token"]["mint"] == BONK_MINT
    assert memo["resolution"]["cmc_crosscheck"]["status"] == "switched"
    assert memo["resolution"]["cmc_crosscheck"]["coingecko_top_mint"] == CLONE_MINT
    flags = {f["code"]: f for f in memo["risk"]["flags"]}
    assert "IMPOSTOR_TOKENS" in flags
    # Chosen holder count could not be confirmed while a rejected
    # candidate's is known: medium, and the switch is disclosed.
    assert flags["IMPOSTOR_TOKENS"]["severity"] == "medium"
    assert "CoinMarketCap" in flags["IMPOSTOR_TOKENS"]["detail"]


def test_agent_direct_mint_input_skips_resolution(monkeypatch, no_keys):
    wire_agent(monkeypatch, make_handler())
    events = collect_events(BONK_MINT)

    memo = [e["memo"] for e in events if e["type"] == "memo"][0]
    assert memo["token"]["mint"] == BONK_MINT
    assert memo["resolution"] is None
    assert "IMPOSTOR_TOKENS" not in {f["code"] for f in memo["risk"]["flags"]}
    messages = [e.get("message", "") for e in events]
    assert not any("rejected" in m for m in messages)


def test_agent_cmc_crosscheck_ignores_non_solana_address(monkeypatch, no_keys):
    # CMC's platform address for multi-chain tokens (e.g. USDC) is the
    # Ethereum contract; it must not override the Solana resolution.
    monkeypatch.setattr(settings, "cmc_api_key", "test-key-not-real")
    wire_agent(monkeypatch, make_handler())

    async def fake_cmc_resolve(self, symbol):
        return {
            "id": 3408,
            "name": "USDC",
            "symbol": "USDC",
            "mint": "0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48",
            "rank": 7,
            "source": "GET /v1/cryptocurrency/map",
        }

    monkeypatch.setattr(CMCProvider, "resolve_symbol", fake_cmc_resolve)
    events = collect_events("BONK")

    messages = [e.get("message", "") for e in events]
    assert any("non-Solana" in m for m in messages)
    assert not any("switching" in m for m in messages)

    memo = [e["memo"] for e in events if e["type"] == "memo"][0]
    assert memo["token"]["mint"] == BONK_MINT
    assert memo["resolution"]["cmc_crosscheck"]["status"] == "no_solana_address"
