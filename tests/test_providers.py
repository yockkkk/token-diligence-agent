import json
from pathlib import Path

from app.providers_cmc import CMCProvider
from app.providers_coingecko import CoinGeckoProvider
from app.solana_rpc import SolanaRPC

FIX = Path(__file__).parent / "fixtures"
USDC_MINT = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"


def load(name):
    return json.loads((FIX / name).read_text(encoding="utf-8"))


def test_coingecko_token_parsing():
    snap = CoinGeckoProvider().parse_token(load("gt_token_usdc.json"), USDC_MINT)
    assert snap.symbol == "USDC"
    assert snap.price_usd.value is not None and 0.99 < snap.price_usd.value < 1.01
    assert snap.market_cap_usd.value > 1e9
    assert "networks/solana/tokens" in snap.price_usd.source
    assert snap.sample is False


def test_coingecko_pool_parsing_sorted_by_reserve():
    pools = CoinGeckoProvider().parse_pools(load("gt_pools_usdc.json"))
    assert len(pools) >= 5
    reserves = [p.reserve_usd or 0 for p in pools]
    assert reserves == sorted(reserves, reverse=True)
    assert pools[0].created_at is not None
    assert pools[0].dex != ""


def test_rpc_supply_and_holders_parsing():
    rpc = SolanaRPC(url="test")
    supply, decimals = rpc.parse_supply(load("rpc_supply_usdc.json")["result"])
    assert decimals == 6
    assert supply > 8e9
    holders = rpc.parse_holders(load("rpc_largest_usdc.json")["result"], supply)
    assert len(holders) == 10
    assert holders[0].pct_of_supply > holders[-1].pct_of_supply


def test_cmc_sample_parsing():
    sample = json.loads(
        (Path(__file__).parent.parent / "app" / "cmc_sample.json").read_text(encoding="utf-8")
    )
    snap = CMCProvider().parse_quotes(sample["quotes"], "USDC", sample=True)
    assert snap.sample is True
    assert snap.symbol == "USDC"
    assert snap.mint == USDC_MINT
    assert "[SAMPLE]" in snap.price_usd.source
    assert snap.price_change_7d_pct is not None


def test_cmc_sample_unknown_symbol_raises():
    import asyncio

    import pytest

    provider = CMCProvider()
    provider.live = False
    with pytest.raises(ValueError):
        asyncio.run(provider.fetch_by_symbol("NOTATOKEN"))
