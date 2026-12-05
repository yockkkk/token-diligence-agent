"""Agent pipeline: resolve -> fetch market data -> fetch onchain data ->
compute metrics -> apply risk rules -> write the diligence memo.

The pipeline is a small explicit step machine (LangGraph-style nodes with
shared state) so every step can stream progress to the UI and be unit
tested in isolation. Memo narration uses deterministic templates by
default; when LLM_API_KEY is set, an OpenAI-compatible model rewrites the
narrative paragraph from the same sourced numbers (numbers never change).
"""
from __future__ import annotations

import re
from collections.abc import AsyncIterator

import httpx

from .config import settings
from .metrics import compute_metrics
from .models import OnchainSnapshot, TokenSnapshot, utcnow_iso
from .providers_cmc import CMCProvider
from .providers_coingecko import CoinGeckoProvider
from .risk import evaluate
from .solana_rpc import SolanaRPC

BASE58_RE = re.compile(r"^[1-9A-HJ-NP-Za-km-z]{32,44}$")


def fmt_usd(v: float | None) -> str:
    if v is None:
        return "n/a"
    if abs(v) >= 1e9:
        return f"${v / 1e9:.2f}B"
    if abs(v) >= 1e6:
        return f"${v / 1e6:.2f}M"
    if abs(v) >= 1e3:
        return f"${v / 1e3:.1f}K"
    if abs(v) < 0.01:
        return "$" + f"{v:.8f}".rstrip("0").rstrip(".")
    return f"${v:.4f}" if abs(v) < 1 else f"${v:,.2f}"


def fmt_pct(v: float | None) -> str:
    return "n/a" if v is None else f"{v:+.2f}%"


def sourced_rows(snap: TokenSnapshot, onchain: OnchainSnapshot) -> list[dict]:
    rows = []

    def push(label, sourced, formatter=fmt_usd):
        if sourced is None:
            return
        rows.append(
            {
                "label": label,
                "display": formatter(sourced.value),
                "value": sourced.value,
                "source": sourced.source,
                "fetched_at": sourced.fetched_at,
            }
        )

    push("Price", snap.price_usd)
    push("Market cap", snap.market_cap_usd)
    push("Fully diluted value", snap.fdv_usd)
    push("Total liquidity (DEX reserve)", snap.total_liquidity_usd)
    push("24h volume", snap.volume_24h_usd)
    push("24h price change", snap.price_change_24h_pct, fmt_pct)
    push("7d price change", snap.price_change_7d_pct, fmt_pct)
    push("Total supply", snap.total_supply, lambda v: "n/a" if v is None else f"{v:,.0f}")
    push("Onchain supply (RPC)", onchain.supply, lambda v: "n/a" if v is None else f"{v:,.0f}")
    return rows


def _attribution(snap: TokenSnapshot) -> str:
    if snap.provider == "coingecko":
        text = "Market data by CoinGecko / GeckoTerminal. Onchain data via Solana JSON-RPC."
    else:
        text = "Market data by CoinMarketCap. Onchain data via Solana JSON-RPC."
    sources = " ".join(p.source for p in snap.pools)
    if "dexscreener" in sources or "DexScreener" in str(
        snap.extra.get("served_by", "")
    ):
        text += " Pool/liquidity fallback data by DexScreener (disclosed per figure)."
    return text


def build_memo(
    snap: TokenSnapshot, onchain: OnchainSnapshot, metrics: dict, flags, score, grade
) -> dict:
    conc = metrics.get("concentration") or {}
    top10 = conc.get("top10_pct")
    if top10 is not None and conc.get("source_kind") == "coingecko_buckets":
        count_text = (
            f" across {conc['holder_count']:,} holders"
            if conc.get("holder_count")
            else ""
        )
        conc_text = (
            f"Top-10 holder concentration is {top10}%{count_text} "
            "(CoinGecko distribution buckets; per-holder detail unavailable)."
        )
    elif top10 is not None:
        conc_text = f"Top-10 holder concentration is {top10}%."
    else:
        conc_text = (
            "Holder concentration is unavailable right now (see holder section)."
        )
    impostor_flags = [f for f in flags if f.code == "IMPOSTOR_TOKENS"]
    impostor_text = (
        f"Resolution rejected same-symbol impostor candidate(s); verify the "
        f"mint address before trading. "
        if impostor_flags
        else ""
    )
    narrative = (
        impostor_text
        + f"{snap.name} ({snap.symbol}) trades at {fmt_usd(snap.price_usd.value if snap.price_usd else None)} "
        f"with a market cap of {fmt_usd(snap.market_cap_usd.value if snap.market_cap_usd else None)} and "
        f"{fmt_usd(snap.total_liquidity_usd.value if snap.total_liquidity_usd else None)} of tracked DEX liquidity. "
        f"24h volume is {fmt_usd(snap.volume_24h_usd.value if snap.volume_24h_usd else None)} "
        f"(volume/liquidity {metrics.get('volume_to_liquidity')}). "
        f"The largest pool holds {metrics.get('dominant_pool_share_pct')}% of tracked pool reserves across "
        f"{metrics.get('pool_count')} tracked pools. "
        f"{conc_text} "
        f"Overall assessment: {grade} (risk score {score}/100) with "
        f"{len([f for f in flags if f.severity in ('high', 'critical')])} high-severity flags. "
        "Every figure below carries its API source and fetch timestamp."
    )
    return {
        "token": {
            "name": snap.name,
            "symbol": snap.symbol,
            "mint": snap.mint or onchain.mint,
            "provider": snap.provider,
            "sample": snap.sample,
        },
        "generated_at": utcnow_iso(),
        "risk": {"score": score, "grade": grade, "flags": [f.as_dict() for f in flags]},
        "metrics": metrics,
        "figures": sourced_rows(snap, onchain),
        "pools": [
            {
                "address": p.address,
                "name": p.name,
                "dex": p.dex,
                "reserve_usd": p.reserve_usd,
                "volume_24h_usd": p.volume_24h_usd,
                "price_change_24h_pct": p.price_change_24h_pct,
                "created_at": p.created_at,
                "transactions_24h": p.transactions_24h,
                "source": p.source,
            }
            for p in snap.pools[:8]
        ],
        "holders": {
            "source": onchain.holders_source,
            "error": onchain.holders_error,
            "endpoint": onchain.holders_endpoint,
            "rpc_attempts": onchain.rpc_attempts,
            "granularity": conc.get("source_kind", "unavailable"),
            "buckets": (
                {
                    "holder_count": onchain.holder_buckets.holder_count,
                    "top10_pct": onchain.holder_buckets.top10_pct,
                    "buckets_pct": onchain.holder_buckets.buckets_pct,
                    "last_updated": onchain.holder_buckets.last_updated,
                }
                if onchain.holder_buckets is not None
                else None
            ),
            "unavailable": conc.get("unavailable_reasons") or {},
            "top": [
                {"address": h.address, "pct_of_supply": h.pct_of_supply}
                for h in onchain.holders[:10]
            ],
        },
        "authorities": {
            "mint_authority": onchain.mint_authority,
            "freeze_authority": onchain.freeze_authority,
        },
        "narrative": narrative,
        "resolution": snap.extra.get("resolution"),
        "fallback_notes": snap.extra.get("fallback_notes", []),
        "attribution": _attribution(snap),
    }


def _resolution_summary(resolution: dict) -> dict:
    """Compact, memo-ready record of how the mint was chosen: the
    chosen candidate's identity signals, every rejected same-symbol
    candidate, and the CoinMarketCap cross-check outcome. The risk
    engine reads this to raise the impostor-token flag."""
    chosen = resolution["chosen"]
    rejected = [
        {
            "mint": c["mint"],
            "base_symbol": c.get("base_symbol", ""),
            "holder_count": c.get("holder_count"),
            "coingecko_coin_id": c.get("coingecko_coin_id"),
            "reserve_usd": c.get("total_reserve_usd") or c.get("reserve_usd"),
            "volume_24h_usd": c.get("volume_24h_usd"),
            "pool_count": c.get("pool_count") or 0,
        }
        for c in resolution.get("rejected", [])
    ]
    chosen_holders = chosen.get("holder_count")
    known_rejected = [
        r["holder_count"] for r in rejected if r["holder_count"] is not None
    ]
    if not rejected:
        highest = True
    elif chosen_holders is None:
        # Cannot confirm the chosen token leads on holders when its own
        # count is unknown but a rejected candidate's is known.
        highest = not known_rejected
    else:
        highest = all(chosen_holders >= h for h in known_rejected)
    return {
        "query": resolution.get("query", ""),
        "chosen_mint": chosen["mint"],
        "chosen_holder_count": chosen_holders,
        "chosen_coingecko_coin_id": chosen.get("coingecko_coin_id"),
        "rationale": resolution.get("rationale", ""),
        "rejected": rejected,
        "chosen_is_highest_holder": highest,
        "cmc_crosscheck": resolution.get("cmc_crosscheck", {"status": "not_run"}),
    }


async def maybe_llm_narrative(memo: dict) -> str | None:
    if not settings.llm_api_key:
        return None
    prompt = (
        "Rewrite this token diligence narrative in 3 concise sentences for a "
        "risk memo. Keep every number exactly as given; do not add facts.\n\n"
        + memo["narrative"]
    )
    try:
        async with httpx.AsyncClient(timeout=30) as client:
            resp = await client.post(
                f"{settings.llm_base_url}/chat/completions",
                headers={"Authorization": f"Bearer {settings.llm_api_key}"},
                json={
                    "model": settings.llm_model,
                    "messages": [{"role": "user", "content": prompt}],
                    "temperature": 0.2,
                },
            )
            resp.raise_for_status()
            return resp.json()["choices"][0]["message"]["content"].strip()
    except Exception:
        return None


async def run_analysis(query: str, provider_name: str) -> AsyncIterator[dict]:
    """Yield progress events, then a final memo event."""
    query = query.strip()
    yield {"type": "step", "step": "resolve", "message": f"Resolving '{query}'"}

    cg = CoinGeckoProvider()
    mint: str | None = query if BASE58_RE.match(query) else None
    symbol: str | None = None if mint else query.upper()

    note_cursor = {"cg": 0, "cmc": 0}

    def drain_notes(provider, key: str) -> list[dict]:
        events = []
        notes = getattr(provider, "notes", [])
        while note_cursor[key] < len(notes):
            events.append(
                {"type": "step", "step": "market", "message": notes[note_cursor[key]]}
            )
            note_cursor[key] += 1
        return events

    resolution: dict | None = None

    if provider_name == "coinmarketcap":
        cmc = CMCProvider()
        resolved = None
        if mint and not symbol:
            yield {"type": "step", "step": "resolve",
                   "message": "CMC provider resolves by symbol; looking up mint on CoinGecko first"}
            cg_snap = await cg.fetch(mint)
            for ev in drain_notes(cg, "cg"):
                yield ev
            symbol = cg_snap.symbol
        elif cmc.live:
            # CMC-first symbol resolution: the CMC map endpoint resolves
            # the symbol without touching GeckoTerminal pool search.
            try:
                resolved = await cmc.resolve_symbol(symbol or "")
            except Exception as exc:  # noqa: BLE001
                yield {"type": "step", "step": "resolve",
                       "message": f"CoinMarketCap map lookup failed ({exc}); "
                                  "falling back to CoinGecko pool search"}
            if resolved:
                mint = mint or resolved.get("mint") or None
                yield {"type": "step", "step": "resolve",
                       "message": f"Resolved {symbol} via CoinMarketCap map "
                                  f"(CMC id {resolved.get('id')}) to mint {mint}"}
            else:
                yield {"type": "step", "step": "resolve",
                       "message": "CoinMarketCap map has no exact match; "
                                  "falling back to scored CoinGecko resolution"}
                resolution = await cg.resolve_token(query)
                for ev in drain_notes(cg, "cg"):
                    yield ev
                if resolution:
                    mint = resolution["chosen"]["mint"]
                    yield {"type": "step", "step": "resolve",
                           "message": f"Resolved to mint {mint} "
                                      f"({resolution['rationale']})"}
        yield {"type": "step", "step": "market", "message": f"Fetching CoinMarketCap quotes for {symbol}"}
        snap = await cmc.fetch_by_symbol(symbol or "", resolved=resolved)
        for ev in drain_notes(cmc, "cmc"):
            yield ev
        mint = mint or snap.mint
        if resolution:
            snap.extra["resolution"] = _resolution_summary(resolution)
        if mint:
            yield {"type": "step", "step": "market",
                   "message": "Enriching with CoinGecko onchain pools for liquidity structure"}
            try:
                cg_snap = await cg.fetch(mint)
                for ev in drain_notes(cg, "cg"):
                    yield ev
                snap.pools = cg_snap.pools
                if snap.total_liquidity_usd is None or snap.total_liquidity_usd.value is None:
                    snap.total_liquidity_usd = cg_snap.total_liquidity_usd
            except Exception as exc:
                snap.extra["pool_enrichment_error"] = str(exc)
    else:
        if not mint:
            # Scored resolution: every same-symbol candidate is scored on
            # holders, CoinGecko coin id, gt_score, volume and
            # volume-discounted reserve — never pool depth alone, which
            # impostor tokens can fake with one deep idle pool.
            resolution = await cg.resolve_token(query)
            for ev in drain_notes(cg, "cg"):
                yield ev
            if not resolution:
                yield {"type": "error", "message": f"No Solana token found for '{query}'"}
                return
            mint = resolution["chosen"]["mint"]
            yield {"type": "step", "step": "resolve",
                   "message": f"Resolved to mint {mint} ({resolution['rationale']})"}

            # Cross-check against CoinMarketCap's canonical platform
            # address when a CMC key is configured. CMC's map is an
            # independent identity source: if it names a different
            # Solana mint for this symbol, the CMC mint wins and the
            # switch is disclosed in the step stream and the memo.
            cmc = CMCProvider()
            if cmc.live:
                cmc_resolved = None
                try:
                    cmc_resolved = await cmc.resolve_symbol(symbol or "")
                except Exception as exc:  # noqa: BLE001
                    yield {"type": "step", "step": "resolve",
                           "message": f"CoinMarketCap cross-check unavailable ({exc}); "
                                      "keeping CoinGecko resolution"}
                cmc_mint = (cmc_resolved or {}).get("mint") or ""
                if cmc_mint and cmc_mint == mint:
                    resolution["cmc_crosscheck"] = {
                        "status": "agree",
                        "cmc_mint": cmc_mint,
                        "cmc_id": cmc_resolved.get("id"),
                    }
                    yield {"type": "step", "step": "resolve",
                           "message": f"CoinMarketCap map agrees: {symbol} "
                                      f"platform address matches {mint}"}
                elif cmc_mint:
                    cg_top = mint
                    yield {"type": "step", "step": "resolve",
                           "message": f"CoinMarketCap map lists a different Solana "
                                      f"address for {symbol} ({cmc_mint}); switching "
                                      f"from CoinGecko candidate {cg_top} to the "
                                      f"CoinMarketCap mint"}
                    mint = cmc_mint
                    switched = next(
                        (c for c in resolution["candidates"] if c["mint"] == cmc_mint),
                        None,
                    )
                    if switched is None:
                        switched = {
                            "mint": cmc_mint,
                            "base_symbol": symbol or "",
                            "exact_symbol_match": True,
                            "reserve_usd": None,
                            "total_reserve_usd": None,
                            "volume_24h_usd": None,
                            "pool_count": 0,
                            "holder_count": None,
                            "coingecko_coin_id": None,
                            "gt_score": None,
                            "source": "GET /v1/cryptocurrency/map (CoinMarketCap)",
                        }
                        info = await cg.fetch_token_info(cmc_mint)
                        for ev in drain_notes(cg, "cg"):
                            yield ev
                        if info:
                            switched["holder_count"] = info.get("holder_count")
                            switched["coingecko_coin_id"] = info.get(
                                "coingecko_coin_id"
                            )
                            switched["gt_score"] = info.get("gt_score")
                    resolution["rejected"] = [
                        c for c in resolution["candidates"] if c["mint"] != cmc_mint
                    ]
                    resolution["chosen"] = switched
                    resolution["cmc_crosscheck"] = {
                        "status": "switched",
                        "cmc_mint": cmc_mint,
                        "cmc_id": cmc_resolved.get("id"),
                        "coingecko_top_mint": cg_top,
                    }
                    resolution["rationale"] = (
                        f"CoinMarketCap platform address for {symbol}; "
                        f"CoinGecko top candidate {cg_top} rejected"
                    )
                else:
                    resolution["cmc_crosscheck"] = {"status": "no_cmc_match"}
                    yield {"type": "step", "step": "resolve",
                           "message": f"CoinMarketCap map has no Solana address for "
                                      f"{symbol}; keeping CoinGecko resolution"}
        yield {"type": "step", "step": "market",
               "message": f"Fetching CoinGecko onchain data ({settings.coingecko_mode})"}
        snap = await cg.fetch(mint)
        for ev in drain_notes(cg, "cg"):
            yield ev
        if resolution:
            snap.extra["resolution"] = _resolution_summary(resolution)

    yield {"type": "step", "step": "onchain",
           "message": "Reading Solana RPC: supply, authorities, largest accounts"}
    onchain = await SolanaRPC().fetch(mint or snap.mint)

    yield {"type": "step", "step": "metrics", "message": "Computing liquidity, concentration and valuation metrics"}
    metrics = compute_metrics(snap, onchain)

    yield {"type": "step", "step": "risk", "message": "Applying risk rules"}
    flags, score, grade = evaluate(snap, onchain, metrics)

    yield {"type": "step", "step": "memo", "message": "Writing diligence memo with sourced figures"}
    memo = build_memo(snap, onchain, metrics, flags, score, grade)
    llm_text = await maybe_llm_narrative(memo)
    if llm_text:
        memo["narrative"] = llm_text
        memo["narrative_source"] = f"LLM ({settings.llm_model}) over sourced figures"
    else:
        memo["narrative_source"] = "Deterministic template over sourced figures"
    yield {"type": "memo", "memo": memo}
