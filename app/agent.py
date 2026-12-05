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
    narrative = (
        f"{snap.name} ({snap.symbol}) trades at {fmt_usd(snap.price_usd.value if snap.price_usd else None)} "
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
        "fallback_notes": snap.extra.get("fallback_notes", []),
        "attribution": _attribution(snap),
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
                                  "falling back to CoinGecko pool search"}
                candidates = await cg.search_token(query)
                for ev in drain_notes(cg, "cg"):
                    yield ev
                if candidates:
                    mint = candidates[0]["mint"]
                    yield {"type": "step", "step": "resolve",
                           "message": f"Resolved to mint {mint} via "
                                      f"{candidates[0].get('source', 'pool search')}"}
        yield {"type": "step", "step": "market", "message": f"Fetching CoinMarketCap quotes for {symbol}"}
        snap = await cmc.fetch_by_symbol(symbol or "", resolved=resolved)
        for ev in drain_notes(cmc, "cmc"):
            yield ev
        mint = mint or snap.mint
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
            candidates = await cg.search_token(query)
            for ev in drain_notes(cg, "cg"):
                yield ev
            if not candidates:
                yield {"type": "error", "message": f"No Solana token found for '{query}'"}
                return
            mint = candidates[0]["mint"]
            yield {"type": "step", "step": "resolve",
                   "message": f"Resolved to mint {mint} (deepest pool, "
                              f"{candidates[0].get('source', 'pool search')})"}
        yield {"type": "step", "step": "market",
               "message": f"Fetching CoinGecko onchain data ({settings.coingecko_mode})"}
        snap = await cg.fetch(mint)
        for ev in drain_notes(cg, "cg"):
            yield ev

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
