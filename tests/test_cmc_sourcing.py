"""CMC-mode figure sourcing: market figures must cite CoinMarketCap
quotes/latest, liquidity/pools cite CoinGecko onchain, holders cite
Solana RPC — and provider aliases ("cmc", "cg") must select the
intended mode on both the API and the UI deep link."""
import asyncio
from pathlib import Path

import httpx
import pytest

from app import agent as agent_module
from app.agent import build_memo, normalize_provider
from app.config import settings
from app.metrics import compute_metrics
from app.models import OnchainSnapshot, PoolInfo, Sourced
from app.providers_cmc import CMCProvider
from app.providers_coingecko import CoinGeckoProvider
from app.risk import evaluate
from app.solana_rpc import SolanaRPC

BONK_MINT = "DezXAZ8z7PnrnRJjz3wXBoRgixCa6xjnB7YaB1pPB263"
CG_ONCHAIN_SRC = (
    "GET https://pro-api.coingecko.com/api/v3/onchain/networks/solana/tokens/{address}"
)
CG_POOLS_SRC = (
    "GET https://pro-api.coingecko.com/api/v3/onchain/networks/solana/tokens/{address}/pools"
)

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

CMC_MAP_BONK = {
    "data": [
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
        }
    ]
}


@pytest.fixture()
def cmc_live(monkeypatch):
    monkeypatch.setattr(settings, "cmc_api_key", "test-key-not-real")


def make_cmc(handler) -> CMCProvider:
    async def no_sleep(_seconds):
        return None

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    return CMCProvider(client=client, sleep=no_sleep)


def cmc_handler(request: httpx.Request) -> httpx.Response:
    if request.url.path.endswith("/map"):
        return httpx.Response(200, json=CMC_MAP_BONK)
    if request.url.path.endswith("/quotes/latest"):
        return httpx.Response(200, json=CMC_QUOTES_BONK)
    return httpx.Response(
        200,
        json={"data": {"23095": {"description": "Bonk.", "tags": ["memes"]}}},
    )


def enriched_cmc_snap():
    """CMC snapshot with CoinGecko pool enrichment, as run_analysis
    assembles it in CMC mode."""
    snap = asyncio.run(make_cmc(cmc_handler).fetch_by_symbol("BONK"))
    snap.pools = [
        PoolInfo(
            address="Pool111",
            name="BONK / SOL",
            dex="raydium",
            reserve_usd=2_000_000.0,
            volume_24h_usd=500_000.0,
            price_change_24h_pct=1.0,
            created_at="2023-01-01T00:00:00Z",
            transactions_24h=1000,
            source=CG_POOLS_SRC,
        )
    ]
    snap.total_liquidity_usd = Sourced(1_000_000.0, CG_ONCHAIN_SRC)
    return snap


def onchain_stub() -> OnchainSnapshot:
    return OnchainSnapshot(
        mint=BONK_MINT,
        rpc_url="test",
        supply=Sourced(87981000000000.0, "Solana RPC getTokenSupply via test"),
        decimals=5,
        holders=[],
        holders_source="test",
    )


def figures_by_label(memo: dict) -> dict:
    return {f["label"]: f for f in memo["figures"]}


# -- figure sourcing -------------------------------------------------------


def test_cmc_mode_figures_cite_coinmarketcap(cmc_live):
    snap = enriched_cmc_snap()
    onchain = onchain_stub()
    metrics = compute_metrics(snap, onchain)
    flags, score, grade = evaluate(snap, onchain, metrics)
    memo = build_memo(snap, onchain, metrics, flags, score, grade)
    figs = figures_by_label(memo)

    for label in (
        "Price",
        "Market cap",
        "Fully diluted value",
        "24h volume",
        "24h price change",
        "7d price change",
        "Circulating supply",
        "Total supply",
    ):
        assert "coinmarketcap.com" in figs[label]["source"], label
        assert "quotes/latest" in figs[label]["source"], label
        assert figs[label]["fetched_at"], label

    assert "onchain" in figs["Total liquidity (DEX reserve)"]["source"]
    assert "coinmarketcap" not in figs["Total liquidity (DEX reserve)"]["source"]
    assert "RPC" in figs["Onchain supply (RPC)"]["source"]
    assert memo["pools"][0]["source"] == CG_POOLS_SRC
    assert memo["token"]["provider"] == "coinmarketcap"
    assert memo["token"]["description"] == "Bonk."
    assert memo["token"]["tags"] == ["memes"]


def test_cmc_attribution_credits_market_and_pool_sources(cmc_live):
    snap = enriched_cmc_snap()
    onchain = onchain_stub()
    metrics = compute_metrics(snap, onchain)
    flags, score, grade = evaluate(snap, onchain, metrics)
    memo = build_memo(snap, onchain, metrics, flags, score, grade)
    assert "Market data by CoinMarketCap" in memo["attribution"]
    assert "CoinGecko" in memo["attribution"]
    assert "Solana JSON-RPC" in memo["attribution"]


def test_coingecko_attribution_unchanged(cmc_live):
    snap = enriched_cmc_snap()
    snap.provider = "coingecko"
    onchain = onchain_stub()
    metrics = compute_metrics(snap, onchain)
    flags, score, grade = evaluate(snap, onchain, metrics)
    memo = build_memo(snap, onchain, metrics, flags, score, grade)
    assert memo["attribution"].startswith(
        "Market data by CoinGecko / GeckoTerminal. Onchain data via Solana JSON-RPC."
    )


def test_mixed_sourcing_disclosed_in_metrics_and_evidence(cmc_live):
    snap = enriched_cmc_snap()
    # CMC volume 6.1M over CG liquidity 1M -> ratio > 5 fires VOLUME_SPIKE.
    onchain = onchain_stub()
    metrics = compute_metrics(snap, onchain)
    assert metrics["volume_to_liquidity"] == pytest.approx(6.1)
    assert metrics["figure_sources"]["volume_24h"] == "CoinMarketCap quotes/latest"
    assert metrics["figure_sources"]["liquidity"] == "CoinGecko onchain"
    assert metrics["figure_sources"]["fdv"] == "CoinMarketCap quotes/latest"
    assert metrics["figure_sources"]["market_cap"] == "CoinMarketCap quotes/latest"

    flags, _, _ = evaluate(snap, onchain, metrics)
    spike = next(f for f in flags if f.code == "VOLUME_SPIKE")
    assert "CoinMarketCap quotes/latest" in spike.evidence
    assert "CoinGecko onchain" in spike.evidence


def test_sample_mode_sources_stay_labeled():
    payload = {"data": {"BONK": CMC_QUOTES_BONK["data"]["23095"]}}
    snap = CMCProvider().parse_quotes(payload, "BONK", sample=True)
    assert snap.sample is True
    assert "coinmarketcap.com" in snap.price_usd.source
    assert "[SAMPLE]" in snap.price_usd.source


# -- provider aliases --------------------------------------------------------


def test_normalize_provider_aliases():
    assert normalize_provider("coinmarketcap") == ("coinmarketcap", None)
    assert normalize_provider("coingecko") == ("coingecko", None)
    canonical, note = normalize_provider("cmc")
    assert canonical == "coinmarketcap" and "cmc" in note
    canonical, note = normalize_provider("CMC")
    assert canonical == "coinmarketcap" and note
    canonical, note = normalize_provider("cg")
    assert canonical == "coingecko" and note
    canonical, note = normalize_provider("bogus")
    assert canonical == "coingecko" and "Unknown provider" in note
    canonical, note = normalize_provider("")
    assert canonical == "coingecko" and note


def test_run_analysis_cmc_alias_returns_cmc_sourced_memo(monkeypatch, cmc_live):
    real_fetch = CMCProvider.fetch_by_symbol

    async def fake_cmc_fetch(self, symbol, resolved=None):
        return await real_fetch(make_cmc(cmc_handler), symbol, resolved=resolved)

    async def fake_resolve(self, symbol):
        return {
            "id": 23095,
            "name": "Bonk",
            "symbol": "BONK",
            "mint": BONK_MINT,
            "rank": 60,
            "source": "GET https://pro-api.coinmarketcap.com/v1/cryptocurrency/map",
        }

    async def fake_cg_fetch(self, mint):
        from app.models import TokenSnapshot

        return TokenSnapshot(
            provider="coingecko",
            sample=False,
            mint=mint,
            name="Bonk",
            symbol="BONK",
            total_liquidity_usd=Sourced(1_000_000.0, CG_ONCHAIN_SRC),
            pools=[
                PoolInfo(
                    address="Pool111",
                    name="BONK / SOL",
                    dex="raydium",
                    reserve_usd=2_000_000.0,
                    volume_24h_usd=500_000.0,
                    price_change_24h_pct=1.0,
                    created_at="2023-01-01T00:00:00Z",
                    transactions_24h=1000,
                    source=CG_POOLS_SRC,
                )
            ],
        )

    async def fake_onchain(self, mint):
        return onchain_stub()

    monkeypatch.setattr(CMCProvider, "resolve_symbol", fake_resolve)
    monkeypatch.setattr(CMCProvider, "fetch_by_symbol", fake_cmc_fetch)
    monkeypatch.setattr(CoinGeckoProvider, "fetch", fake_cg_fetch)
    monkeypatch.setattr(SolanaRPC, "fetch", fake_onchain)

    async def collect():
        events = []
        async for ev in agent_module.run_analysis("BONK", "cmc"):
            events.append(ev)
        return events

    events = asyncio.run(collect())
    messages = [e.get("message", "") for e in events]
    assert any("interpreted as coinmarketcap" in m for m in messages)
    memo = next(e["memo"] for e in events if e["type"] == "memo")
    assert memo["token"]["provider"] == "coinmarketcap"
    figs = figures_by_label(memo)
    assert "coinmarketcap.com" in figs["Price"]["source"]
    assert "coinmarketcap.com" in figs["Market cap"]["source"]
    assert "onchain" in figs["Total liquidity (DEX reserve)"]["source"]


# -- UI deep-link normalization ----------------------------------------------


def test_ui_provider_param_normalization():
    html = (
        Path(__file__).resolve().parent.parent / "static" / "index.html"
    ).read_text(encoding="utf-8")
    assert '<option value="coingecko">' in html
    assert '<option value="coinmarketcap">' in html
    assert "cmc: 'coinmarketcap'" in html
    assert "coinmarketcap: 'coinmarketcap'" in html
    assert "cg: 'coingecko'" in html
    assert "coingecko: 'coingecko'" in html
    # The old direct assignment let ?provider=cmc strand the select on
    # an unmatched value; it must be gone.
    assert "this.provider = params.get('provider')" not in html
