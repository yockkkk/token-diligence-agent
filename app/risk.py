"""Deterministic risk rules over computed metrics.

Every flag carries the evidence number that triggered it, so the memo
never asserts a risk it cannot show. Thresholds are deliberately simple
and documented; they are heuristics for triage, not investment advice.
"""
from __future__ import annotations

from .models import OnchainSnapshot, RiskFlag, TokenSnapshot

SEVERITY_WEIGHT = {"info": 0, "low": 5, "medium": 12, "high": 22, "critical": 35}


def evaluate(
    snap: TokenSnapshot, onchain: OnchainSnapshot, metrics: dict
) -> tuple[list[RiskFlag], int, str]:
    flags: list[RiskFlag] = []

    def add(code, severity, title, detail, evidence):
        flags.append(RiskFlag(code, severity, title, detail, evidence))

    def v(s):
        return s.value if s else None

    liquidity = v(snap.total_liquidity_usd)
    if liquidity is not None:
        if liquidity < 10_000:
            add("LIQ_CRITICAL", "critical", "Liquidity critically low",
                "Total DEX reserve is below $10k; even small sells can crash the price.",
                f"total_reserve_in_usd=${liquidity:,.0f}")
        elif liquidity < 50_000:
            add("LIQ_LOW", "high", "Liquidity low",
                "Total DEX reserve is below $50k; slippage and exit risk are high.",
                f"total_reserve_in_usd=${liquidity:,.0f}")
        elif liquidity < 250_000:
            add("LIQ_THIN", "medium", "Liquidity thin",
                "Total DEX reserve is below $250k; position sizing must stay small.",
                f"total_reserve_in_usd=${liquidity:,.0f}")

    share = metrics.get("dominant_pool_share_pct")
    if share is not None and share > 80:
        add("POOL_DOMINANT", "high", "Single pool dominates",
            "One pool holds over 80% of liquidity; its removal or drain ends tradability.",
            f"dominant_pool_share={share:.1f}%")
    elif share is not None and share > 60:
        add("POOL_CONCENTRATED", "medium", "Liquidity concentrated in one pool",
            "The largest pool holds over 60% of liquidity.",
            f"dominant_pool_share={share:.1f}%")

    # Derived ratios disclose which provider served each side: in CMC
    # mode volume/FDV/market cap are CoinMarketCap quotes figures while
    # liquidity is CoinGecko onchain, and the evidence says so.
    fs = metrics.get("figure_sources") or {}
    vtl_src = (
        f" (volume: {fs['volume_24h']}; liquidity: {fs['liquidity']})"
        if fs.get("volume_24h") and fs.get("liquidity")
        else ""
    )
    fdv_src = (
        f" (FDV: {fs['fdv']}; market cap: {fs['market_cap']})"
        if fs.get("fdv") and fs.get("market_cap")
        else ""
    )

    vtl = metrics.get("volume_to_liquidity")
    if vtl is not None and vtl > 5:
        add("VOLUME_SPIKE", "medium", "Volume far exceeds liquidity",
            "24h volume is more than 5x token-side liquidity; churn or wash-trading pattern.",
            f"volume/liquidity={vtl:.2f}{vtl_src}")
    elif vtl is not None and vtl < 0.02:
        add("VOLUME_DEAD", "low", "Very low trading activity",
            "24h volume is under 2% of liquidity; interest appears minimal.",
            f"volume/liquidity={vtl:.4f}{vtl_src}")

    fdv_ratio = metrics.get("fdv_to_mcap")
    if fdv_ratio is not None and fdv_ratio > 5:
        add("FDV_HIGH", "high", "FDV far above market cap",
            "Fully diluted value is over 5x market cap; large future unlock overhang.",
            f"fdv/mcap={fdv_ratio:.2f}{fdv_src}")
    elif fdv_ratio is not None and fdv_ratio > 2:
        add("FDV_ELEVATED", "medium", "FDV elevated vs market cap",
            "Fully diluted value is over 2x market cap; check unlock schedule.",
            f"fdv/mcap={fdv_ratio:.2f}{fdv_src}")

    # Judge pool age by the DOMINANT pool, and only when that pool actually
    # matters (>=25% of tracked reserves): a young dust pool next to deep
    # old liquidity is noise, a young dominant pool is the real risk.
    dom_age = metrics.get("dominant_pool_age_days")
    dom_share = metrics.get("dominant_pool_share_pct")
    age_matters = dom_share is None or dom_share >= 25
    if age_matters and dom_age is not None and dom_age < 1:
        add("POOL_NEW", "high", "Dominant pool is brand-new",
            "The pool holding most liquidity is under a day old; rug and volatility risk peak early.",
            f"dominant_pool_age={dom_age:.2f}d, share={dom_share}%")
    elif age_matters and dom_age is not None and dom_age < 7:
        add("POOL_YOUNG", "medium", "Dominant pool is young",
            "The pool holding most liquidity is under a week old.",
            f"dominant_pool_age={dom_age:.1f}d, share={dom_share}%")

    conc = metrics.get("concentration") or {}
    top10 = conc.get("top10_pct")
    top1 = conc.get("top1_pct")
    # Bucket-mode top-10 comes from CoinGecko's aggregate distribution,
    # not from summing the ten largest accounts; say so in the evidence.
    top10_source = (
        " (CoinGecko token-info distribution_percentage.top_10)"
        if conc.get("source_kind") == "coingecko_buckets"
        else ""
    )
    if top1 is not None and top1 > 30:
        add("HOLDER_WHALE", "critical", "Single holder above 30%",
            "One account holds over 30% of supply (may be an exchange/pool wallet; verify owner).",
            f"top1={top1:.1f}%")
    if top10 is not None and top10 > 60:
        add("HOLDER_CONCENTRATED", "high", "Top 10 holders above 60%",
            "Supply is highly concentrated; coordinated sells can move price violently.",
            f"top10={top10:.1f}%{top10_source}")
    elif top10 is not None and top10 > 40:
        add("HOLDER_ELEVATED", "medium", "Top 10 holders above 40%",
            "Holder concentration is elevated.",
            f"top10={top10:.1f}%{top10_source}")
    if top10 is None:
        add("HOLDER_UNKNOWN", "info", "Holder concentration unavailable",
            onchain.holders_error or "Largest-accounts data could not be loaded.",
            "getTokenLargestAccounts")

    if onchain.mint_authority:
        add("MINT_AUTHORITY", "high", "Mint authority active",
            "The mint authority has not been renounced; new supply can be created.",
            f"mintAuthority={onchain.mint_authority}")
    if onchain.freeze_authority:
        add("FREEZE_AUTHORITY", "medium", "Freeze authority active",
            "A freeze authority exists; holder accounts can be frozen.",
            f"freezeAuthority={onchain.freeze_authority}")

    # Same-symbol impostors found during symbol resolution. The flag
    # fires whenever rejected same-symbol candidates with pools exist:
    # informational (low) when the chosen token is confirmed as the
    # highest-holder candidate, medium when it is not — identity is
    # less certain then, and a symbol alone never identifies a token.
    resolution = snap.extra.get("resolution") or {}
    rejected = [
        r
        for r in resolution.get("rejected", [])
        if ((r.get("pool_count") or 0) > 0 or r.get("reserve_usd"))
        and (
            not r.get("base_symbol")
            or r["base_symbol"] == (snap.symbol or "").upper()
        )
    ]
    if rejected:
        def _holders_text(r):
            h = r.get("holder_count")
            return f"{h:,} holders" if h is not None else "holder count unavailable"

        listing = "; ".join(
            f"{r['mint']} ({_holders_text(r)})" for r in rejected
        )
        crosscheck = resolution.get("cmc_crosscheck") or {}
        switch_note = ""
        if crosscheck.get("status") == "switched":
            switch_note = (
                f" CoinMarketCap's platform address disagreed with the "
                f"CoinGecko top candidate ({crosscheck.get('coingecko_top_mint')}); "
                f"this memo follows the CoinMarketCap mint."
            )
        highest = resolution.get("chosen_is_highest_holder", True)
        add(
            "IMPOSTOR_TOKENS",
            "low" if highest else "medium",
            "Same-symbol impostor tokens detected",
            f"{len(rejected)} other Solana token(s) trade under symbol "
            f"{snap.symbol} and were rejected during resolution: {listing}. "
            f"This memo covers mint {resolution.get('chosen_mint') or snap.mint} "
            f"({resolution.get('rationale', 'best-scoring candidate')})."
            f"{switch_note} Verify the mint address before trading; the "
            f"symbol alone does not identify a token.",
            "rejected=" + ",".join(
                f"{r['mint']}:{r.get('holder_count')}" for r in rejected
            ),
        )

    change = v(snap.price_change_24h_pct)
    if change is not None and abs(change) > 50:
        add("PRICE_SHOCK", "high", "Extreme 24h price move",
            "Price moved more than 50% in 24h; treat quotes as unstable.",
            f"price_change_24h={change:.1f}%")
    elif change is not None and abs(change) > 20:
        add("PRICE_VOLATILE", "medium", "Large 24h price move",
            "Price moved more than 20% in 24h.",
            f"price_change_24h={change:.1f}%")

    score = min(100, sum(SEVERITY_WEIGHT[f.severity] for f in flags))
    if score >= 60:
        grade = "HIGH RISK"
    elif score >= 35:
        grade = "ELEVATED RISK"
    elif score >= 15:
        grade = "MODERATE RISK"
    else:
        grade = "LOWER RISK"
    return flags, score, grade
