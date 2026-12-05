import json
from pathlib import Path

from app.models import (
    HolderBuckets,
    HolderInfo,
    OnchainSnapshot,
    PoolInfo,
    Sourced,
    TokenSnapshot,
)
from app.metrics import compute_metrics, concentration, pool_age_days
from app.risk import evaluate

FIX = Path(__file__).parent / "fixtures"
USDC_MINT = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"


def load(name):
    return json.loads((FIX / name).read_text(encoding="utf-8"))


def make_snapshot(**overrides):
    snap = TokenSnapshot(
        provider="coingecko",
        sample=False,
        mint=USDC_MINT,
        name="USD Coin",
        symbol="USDC",
        price_usd=Sourced(1.0, "test"),
        market_cap_usd=Sourced(1_000_000_000, "test"),
        fdv_usd=Sourced(1_000_000_000, "test"),
        total_liquidity_usd=Sourced(50_000_000, "test"),
        volume_24h_usd=Sourced(10_000_000, "test"),
        price_change_24h_pct=Sourced(0.1, "test"),
    )
    for k, v in overrides.items():
        setattr(snap, k, v)
    return snap


def make_onchain(holders=None, supply=8_103_165_436.0):
    return OnchainSnapshot(
        mint=USDC_MINT,
        rpc_url="test",
        supply=Sourced(supply, "test"),
        holders=holders or [],
    )


def test_concentration_math():
    supply = 8_103_165_436.042662
    rpc = load("rpc_largest_usdc.json")
    from app.solana_rpc import SolanaRPC

    holders = SolanaRPC(url="test").parse_holders(rpc["result"], supply)
    conc = concentration(holders, supply)
    assert conc["holder_count_returned"] == 10
    # 1.25B / 8.103B = 15.43%
    assert abs(conc["top1_pct"] - 15.43) < 0.05
    assert conc["top10_pct"] > conc["top5_pct"] > conc["top1_pct"]
    assert 0 < conc["hhi"] < 1


def test_pool_age():
    from datetime import datetime, timezone

    now = datetime(2026, 12, 5, tzinfo=timezone.utc)
    assert pool_age_days("2026-12-04T00:00:00Z", now) == 1.0
    assert pool_age_days(None, now) is None
    assert pool_age_days("not-a-date", now) is None


def test_metrics_ratios():
    snap = make_snapshot(
        pools=[
            PoolInfo("p1", "USDC/SOL", "raydium", 40_000_000, 5_000_000, 0.1, "2024-01-01T00:00:00Z"),
            PoolInfo("p2", "USDC/USDT", "orca", 10_000_000, 1_000_000, 0.0, "2025-06-01T00:00:00Z"),
        ]
    )
    m = compute_metrics(snap, make_onchain())
    assert m["volume_to_liquidity"] == 0.2
    assert m["fdv_to_mcap"] == 1.0
    assert m["dominant_pool_share_pct"] == 80.0
    assert m["pool_count"] == 2
    assert m["oldest_pool_age_days"] > m["newest_pool_age_days"]


def test_risk_low_liquidity_and_whale():
    snap = make_snapshot(total_liquidity_usd=Sourced(5_000, "test"))
    holders = [HolderInfo("whale", 3_000_000_000, 37.0)]
    onchain = make_onchain(holders=holders)
    flags, score, grade = evaluate(snap, onchain, compute_metrics(snap, onchain))
    codes = {f.code for f in flags}
    assert "LIQ_CRITICAL" in codes
    assert "HOLDER_WHALE" in codes
    assert score >= 60 and grade == "HIGH RISK"


def test_risk_clean_token_scores_low():
    snap = make_snapshot(
        pools=[
            PoolInfo("p1", "USDC/SOL", "raydium", 20_000_000, 4_000_000, 0.1, "2023-01-01T00:00:00Z"),
            PoolInfo("p2", "USDC/USDT", "orca", 15_000_000, 3_000_000, 0.0, "2023-06-01T00:00:00Z"),
            PoolInfo("p3", "USDC/RAY", "raydium", 15_000_000, 3_000_000, 0.0, "2024-01-01T00:00:00Z"),
        ]
    )
    holders = [HolderInfo(f"h{i}", 80_000_000, 1.0) for i in range(10)]
    onchain = make_onchain(holders=holders)
    flags, score, grade = evaluate(snap, onchain, compute_metrics(snap, onchain))
    assert score < 15 and grade == "LOWER RISK"
    assert all(f.evidence for f in flags)


def test_risk_mint_authority_flagged():
    snap = make_snapshot()
    onchain = make_onchain()
    onchain.mint_authority = "SomeAuthority1111111111111111111111111111"
    flags, _, _ = evaluate(snap, onchain, compute_metrics(snap, onchain))
    assert "MINT_AUTHORITY" in {f.code for f in flags}


def make_bucket_onchain(top10_pct):
    onchain = make_onchain()
    onchain.holder_buckets = HolderBuckets(
        holder_count=912345,
        top10_pct=top10_pct,
        buckets_pct={"top_10": top10_pct, "11_20": 9.8518, "21_40": 11.3854, "rest": 38.0006},
        last_updated="2026-12-05T00:00:00Z",
    )
    return onchain


def test_bucket_concentration_marks_per_holder_fields_unavailable():
    conc = concentration([], 8_103_165_436.0, make_bucket_onchain(40.7622).holder_buckets)
    assert conc["top10_pct"] == 40.76
    assert conc["holder_count"] == 912345
    assert conc["source_kind"] == "coingecko_buckets"
    for field in ("top1_pct", "top5_pct", "hhi"):
        assert conc[field] is None
        assert "aggregate holder-distribution buckets" in conc["unavailable_reasons"][field]


def test_bucket_top10_40_fires_medium():
    snap = make_snapshot()
    onchain = make_bucket_onchain(40.7622)
    flags, _, _ = evaluate(snap, onchain, compute_metrics(snap, onchain))
    by_code = {f.code: f for f in flags}
    assert by_code["HOLDER_ELEVATED"].severity == "medium"
    assert "40.8%" in by_code["HOLDER_ELEVATED"].evidence
    assert "distribution_percentage.top_10" in by_code["HOLDER_ELEVATED"].evidence
    # No per-holder data: whale and unknown rules must stay silent.
    assert "HOLDER_WHALE" not in by_code
    assert "HOLDER_UNKNOWN" not in by_code


def test_bucket_top10_above_60_fires_high():
    snap = make_snapshot()
    onchain = make_bucket_onchain(65.5)
    flags, _, _ = evaluate(snap, onchain, compute_metrics(snap, onchain))
    by_code = {f.code: f for f in flags}
    assert by_code["HOLDER_CONCENTRATED"].severity == "high"
    assert "HOLDER_ELEVATED" not in by_code
