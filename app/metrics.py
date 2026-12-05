"""Derived metrics from a token snapshot plus onchain holder data."""
from __future__ import annotations

from datetime import datetime, timezone

from .models import OnchainSnapshot, TokenSnapshot


def _v(sourced) -> float | None:
    return sourced.value if sourced else None


def pool_age_days(created_at: str | None, now: datetime | None = None) -> float | None:
    if not created_at:
        return None
    try:
        created = datetime.fromisoformat(created_at.replace("Z", "+00:00"))
    except ValueError:
        return None
    now = now or datetime.now(timezone.utc)
    return round((now - created).total_seconds() / 86400, 2)


def concentration(holders, supply_ui: float | None) -> dict:
    """Top-holder shares and Herfindahl index over the largest accounts."""
    if not holders or not supply_ui:
        return {
            "top1_pct": None,
            "top5_pct": None,
            "top10_pct": None,
            "hhi": None,
            "holder_count_returned": 0,
        }
    pcts = sorted((h.pct_of_supply for h in holders), reverse=True)
    return {
        "top1_pct": round(pcts[0], 2) if pcts else None,
        "top5_pct": round(sum(pcts[:5]), 2),
        "top10_pct": round(sum(pcts[:10]), 2),
        "hhi": round(sum((p / 100) ** 2 for p in pcts), 4),
        "holder_count_returned": len(pcts),
    }


def compute_metrics(snap: TokenSnapshot, onchain: OnchainSnapshot) -> dict:
    liquidity = _v(snap.total_liquidity_usd)
    volume = _v(snap.volume_24h_usd)
    mcap = _v(snap.market_cap_usd)
    fdv = _v(snap.fdv_usd)
    supply_ui = _v(onchain.supply)

    pools = snap.pools
    dominant_share = None
    dominant_pool_age_days = None
    oldest_pool_days = None
    newest_pool_days = None
    # Pool reserve_in_usd counts BOTH sides of a pool, while the token-level
    # total_reserve_in_usd counts only this token's side. Pool-share and
    # volume ratios must therefore use the summed pool reserves as the
    # denominator, otherwise shares can exceed 100%.
    pool_reserve_total = sum(p.reserve_usd or 0 for p in pools) if pools else None
    if pools and pool_reserve_total:
        top_reserve = pools[0].reserve_usd or 0
        dominant_share = round(top_reserve / pool_reserve_total * 100, 2)
        dominant_pool_age_days = pool_age_days(pools[0].created_at)
    ages = [pool_age_days(p.created_at) for p in pools]
    ages = [a for a in ages if a is not None]
    if ages:
        oldest_pool_days = max(ages)
        newest_pool_days = min(ages)

    # Volume/liquidity uses the token-level pair (token 24h volume over
    # token-side total reserve): both are CoinGecko token aggregates, so
    # the ratio stays comparable across tokens. Pool-reserve sums are
    # distorted by quote-side stock pools and are only used for shares.
    return {
        "volume_to_liquidity": round(volume / liquidity, 4)
        if volume and liquidity
        else None,
        "fdv_to_mcap": round(fdv / mcap, 4) if fdv and mcap else None,
        "liquidity_to_mcap_pct": round(liquidity / mcap * 100, 2)
        if liquidity and mcap
        else None,
        "dominant_pool_share_pct": dominant_share,
        "dominant_pool_age_days": dominant_pool_age_days,
        "pool_reserve_total_usd": pool_reserve_total,
        "pool_count": len(pools),
        "oldest_pool_age_days": oldest_pool_days,
        "newest_pool_age_days": newest_pool_days,
        "concentration": concentration(onchain.holders, supply_ui),
    }
