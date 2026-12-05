# Token Diligence Agent

An AI agent that turns a Solana token (mint address or symbol) into a
structured due-diligence memo: price and market cap, liquidity depth and
main pools, pool age, volume/liquidity ratio, FDV/market-cap ratio,
holder concentration (top-10 share), price moves, and risk flags
(low liquidity, single-pool dominance, concentrated holders, young
dominant pool, active mint/freeze authorities). **Every figure in the
memo carries its API source and fetch timestamp**, and every risk flag
carries the evidence number that triggered it.

Built during the hackathon window (from 2026-12-05) as the shared core
for two submissions:

- **CoinMarketCap API Hackathon** (DoraHacks, AI Agents & Automation track)
- **Superteam Long Tail: AI Agents with CoinGecko Data** (Solana)

## Demo flow

1. Paste a Solana mint address (or a symbol like `BONK`).
2. Pick a data provider: CoinGecko (onchain) or CoinMarketCap.
3. Watch the agent pipeline stream its steps: resolve → market data →
   onchain data → metrics → risk rules → memo.
4. Read the memo: risk grade + score, sourced figure cards, risk flags
   with evidence, top liquidity pools, holder concentration table,
   mint/freeze authority status.
5. Optionally connect a Phantom wallet (read-only; address display only,
   no signing, no transactions).

## Architecture

```mermaid
flowchart LR
    UI[Vue 3 frontend<br/>static/index.html] -->|SSE /api/analyze/stream| API[FastAPI app]
    API --> AGENT[Agent pipeline<br/>app/agent.py]
    AGENT --> CG[CoinGecko provider<br/>GeckoTerminal public or<br/>CoinGecko Onchain API]
    AGENT --> CMC[CoinMarketCap provider<br/>quotes / info / listings]
    AGENT --> RPC[Solana JSON-RPC<br/>supply, authorities,<br/>largest accounts]
    AGENT --> MET[Metrics<br/>ratios, concentration, HHI]
    MET --> RISK[Risk rules<br/>flags + score + grade]
    RISK --> MEMO[Memo builder<br/>sourced figures + narrative]
    MEMO --> UI
```

## How CoinGecko API is used

CoinGecko onchain data is the core of the product: token price, market
cap, FDV, total DEX reserve (liquidity), 24h volume, and the full pool
structure (per-pool reserve, volume, price change, creation time, DEX)
all come from CoinGecko's onchain endpoints. The agent derives
volume/liquidity, FDV/market-cap, dominant-pool share and pool age from
this data, and the risk engine scores liquidity depth and pool
concentration from it.

Endpoints called (Solana network):

- `GET /networks/solana/tokens/{address}` — price, market cap, FDV,
  total reserve, volume, supply.
- `GET /networks/solana/tokens/{address}/pools` — pool list with
  reserves, volumes, price changes, creation timestamps (2 pages).
- `GET /search/pools?query={symbol}&network=solana` — finds candidate
  tokens for a symbol (pools aggregated per mint).
- `GET /networks/solana/tokens/{address}/info` — identity signals for
  resolution scoring (holder count, CoinGecko coin id, gt_score), and
  the holder-distribution fallback (aggregate buckets: top-10 share,
  holder count) used when Solana RPC largest-accounts data is
  unavailable.

Symbol resolution scores identity, never pool depth alone. Every
same-symbol candidate is scored on holder count, CoinGecko coin id
presence, gt_score, 24h volume, and reserve discounted by the volume
that validates it (a deep pool with negligible volume — the classic
impostor pattern — earns almost no reserve credit). The step stream
states the rationale (e.g. "Resolved to mint DezXAZ… (1,015,140
holders, CoinGecko coin id 'bonk'; 1 same-symbol candidate(s)
rejected)"), rejected same-symbol candidates raise a "Same-symbol
impostor tokens detected" risk flag listing their mints and holder
counts, and when a CoinMarketCap key is configured the CMC map's
Solana platform address cross-checks the result — on disagreement the
CMC mint wins and the switch is disclosed. Direct mint input is
always exact and skips scoring.

Modes: without a key the agent uses the public GeckoTerminal endpoints
(real data, rate-limited). With `COINGECKO_API_KEY` set it switches to
the CoinGecko Onchain API (Analyst plan, `x-cg-pro-api-key` header) —
same paths and payload shape, higher limits. Data attribution is shown
in the UI footer and in every memo.

Rate-limit resilience: public endpoints throttle shared egress IPs
(HTTP 429), so every CoinGecko/GeckoTerminal call retries with backoff
(`Retry-After` honored, waits capped at 8s) and then walks a disclosed
fallback chain — CoinGecko Onchain API (when a key is set) →
GeckoTerminal public → CoinGecko public onchain endpoints →
DexScreener public API for pool/liquidity data. Fallbacks are never
silent: the step stream announces each hop, every figure keeps the
source string of the endpoint that actually served it, and the memo
carries `fallback_notes` plus a DexScreener attribution line whenever
DexScreener data is used. With `COINGECKO_API_PLAN=demo`, the key is
sent as `x-cg-demo-api-key` to the public CoinGecko onchain endpoints
instead of the Analyst endpoints.

## How Solana is used

- **Solana onchain data**: all market data is Solana DEX data via the
  CoinGecko onchain API above.
- **Solana JSON-RPC reads** (`SOLANA_RPC_URL`, public mainnet by default):
  - `getTokenSupply` — onchain supply and decimals.
  - `getAccountInfo` (jsonParsed) — mint authority and freeze authority
    status (active mint authority = inflation risk flag).
  - `getTokenLargestAccounts` — top-10 holder concentration and HHI.
    Public endpoints throttle this heavy indexed method (HTTP 429 /
    method blocks), so the RPC client walks an ordered fallback chain
    with exponential backoff: `SOLANA_RPC_URL` first, then built-in
    keyless public endpoints (mainnet-beta, PublicNode, OnFinality,
    Alchemy demo, ExtrNode, BlastAPI, Stakely, FluxRPC, Nodies,
    Pocket, Dwellir, BNB48, GSR). `SOLANA_RPC_URLS` (comma-separated)
    replaces the chain entirely. The last endpoint that served a
    method is tried first next time; failed endpoints cool down
    (30s rate-limit / 60s timeout / 120s transport or block) and are
    skipped meanwhile. Every attempt is logged into the memo
    (`holders.rpc_attempts`) and the serving endpoint is named in the
    holder source string. If every RPC endpoint fails and
    `COINGECKO_API_KEY` is set, the CoinGecko Onchain token-info
    endpoint is tried as a final fallback: it reports an aggregate
    holder distribution (top-10 share, holder count), so the memo
    shows bucket data and marks top-1/top-5/HHI unavailable rather
    than inventing per-holder rows. Point `SOLANA_RPC_URL` at a
    dedicated RPC (e.g. a free Helius key) for the most reliable
    holder data.
- **Wallet connection**: the UI connects Phantom read-only and displays
  the address. No signing, no transactions, no funds are ever touched.

## CoinMarketCap edition

With `CMC_API_KEY` set, the CoinMarketCap provider calls:

- `GET /v1/cryptocurrency/map` — symbol resolution (exact symbol on the
  Solana platform with the best rank wins; quotes are then fetched by
  CMC id, never by slug, so BONK resolves to Bonk, not megaBONK).
  GeckoTerminal pool search is only a last resort when the CMC map has
  no exact match.
- `GET /v1/cryptocurrency/quotes/latest` — price, market cap, FDV, 24h
  volume, 24h/7d percent changes, circulating/total supply.
- `GET /v1/cryptocurrency/info` — description, tags, platform contract.
- `GET /v1/cryptocurrency/listings/latest` — rank context (available in
  the provider layer).

**Figure sourcing in CMC mode** is split by what each API actually
provides, and every figure's source string names its real endpoint:

| Memo figure | Source in CMC mode |
|---|---|
| Price, market cap, FDV, 24h volume, 24h/7d % change, circulating/total supply | CMC `quotes/latest` (fetched by CMC id) |
| Description, tags, rank | CMC `info` + `quotes/latest` |
| Total liquidity (DEX reserve), pool list/structure | CoinGecko onchain (CMC does not expose DEX pool reserves) |
| Holder concentration, mint/freeze authorities, onchain supply cross-check | Solana JSON-RPC |

Derived ratios disclose mixed sourcing: volume/liquidity divides the
CMC 24h volume by CoinGecko onchain liquidity, and the metric's
`figure_sources` plus the risk-flag evidence name both sides. The memo
attribution credits CoinMarketCap for market data, CoinGecko /
GeckoTerminal for pool data, and Solana RPC for onchain data. Provider
aliases are normalized on the API and in UI deep links: `cmc` and
`coinmarketcap` select CMC mode, `cg` and `coingecko` select CoinGecko
mode, and unknown values default to CoinGecko with a disclosed step
note — so `/?q=BONK&provider=cmc` runs a CMC-sourced analysis.

Pool structure is enriched from CoinGecko onchain data in CMC mode
(CMC does not expose DEX pool reserves), and holder concentration still
comes from Solana RPC. Without a key the CMC provider runs in **SAMPLE
mode**: recorded payloads from `app/cmc_sample.json`, with a visible
SAMPLE badge in the UI and `[SAMPLE]` in every source string. Sample
mode is for offline development only — the hackathon submission runs
with a real key. Switching is one environment variable.

## Agent pipeline

`app/agent.py` runs an explicit step machine with shared state
(LangGraph-style nodes):

1. **Resolve** — mint passthrough (exact), or scored symbol → mint
   resolution over all same-symbol candidates (holders, coin id,
   gt_score, volume, volume-discounted reserve) with a CoinMarketCap
   map cross-check when a CMC key is configured.
2. **Market data** — selected provider snapshot (sourced figures).
3. **Onchain data** — Solana RPC supply/authorities/holders.
4. **Metrics** — volume/liquidity, FDV/mcap, liquidity/mcap, dominant
   pool share and age, top-1/5/10 concentration, HHI.
5. **Risk rules** — deterministic thresholds (documented in
   `app/risk.py`) producing flags with evidence, a 0–100 score and a
   grade (LOWER / MODERATE / ELEVATED / HIGH RISK).
6. **Memo** — sourced figure cards + narrative. The narrative is a
   deterministic template by default; with `LLM_API_KEY` set, an
   OpenAI-compatible model rewrites it from the same sourced numbers
   (numbers are never altered by the LLM).

## Run locally

```bash
cp .env.example .env        # optional: add API keys
./run.sh                    # creates .venv, installs deps, starts server
# open http://127.0.0.1:8000
```

Manual equivalent:

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
.venv/bin/python -m app.main
```

Tests (offline, recorded fixtures):

```bash
.venv/bin/python -m pytest tests/ -q
```

## Configuration

See `.env.example`. Keys are read from environment variables only;
`.env.example` contains no real keys.

| Variable | Purpose |
|---|---|
| `COINGECKO_API_KEY` | CoinGecko Onchain API (Analyst). Empty = public GeckoTerminal with disclosed fallbacks. |
| `COINGECKO_API_PLAN` | `analyst` (default) or `demo` (key sent as `x-cg-demo-api-key` to public onchain endpoints). |
| `CMC_API_KEY` | CoinMarketCap live mode. Empty = SAMPLE mode. |
| `SOLANA_RPC_URL` | Primary Solana JSON-RPC endpoint (tried first). |
| `SOLANA_RPC_URLS` | Optional comma-separated RPC fallback chain replacing the built-in public endpoints. |
| `LLM_API_KEY` / `LLM_BASE_URL` / `LLM_MODEL` | Optional memo narration. |
| `HOST` / `PORT` | Server bind (default 127.0.0.1:8000). |

## Project layout

```
app/
  main.py               FastAPI app: /api/health, /api/search,
                        /api/analyze, /api/analyze/stream (SSE)
  agent.py              pipeline + memo builder
  providers_coingecko.py
  providers_cmc.py      + cmc_sample.json (recorded sample payloads)
  solana_rpc.py
  metrics.py  risk.py  models.py  config.py
static/index.html       Vue 3 UI (vendored locally, no CDN), Phantom read-only connect
tests/                  pytest: metrics, risk rules, provider parsing, API
tests/fixtures/         recorded GeckoTerminal + RPC payloads
screenshots/            UI screenshots for the submission
```

## Screenshots

![Landing view](screenshots/01-landing.png)

![USDC memo with sourced figures and risk flags](screenshots/02-usdc-memo.png)

![BONK memo with live holder concentration](screenshots/03-bonk-memo.png)

Regenerate after UI changes by running the server and capturing the page.

## Limitations

- Pool coverage is the first two GeckoTerminal pool pages (40 pools);
  reserve totals are labelled "tracked".
- Public GeckoTerminal/CoinGecko endpoints rate-limit shared egress
  IPs (e.g. free-tier hosting). The provider retries 429s with capped
  backoff, then falls back CoinGecko public onchain → DexScreener,
  disclosing each hop in the step stream and per-figure source
  strings. `/api/analyze` returns an error JSON (HTTP 200) instead of
  a 500 when every provider fails.
- Public Solana RPC endpoints rate-limit `getTokenLargestAccounts`
  (HTTP 429 / method blocks). The client retries across a 13-endpoint
  fallback chain with backoff, per-endpoint cooldown, and extra
  passes over rate-limited endpoints (shared quotas reset in
  windows), then tries the CoinGecko Onchain token-info endpoint
  (holder distribution buckets) when a CoinGecko key is set.
  Measured 2026-12-05 from a datacenter egress:
  the chain served real BONK holder data via the Alchemy demo
  endpoint (Top-10 40.75%, HHI 0.0279; see
  `screenshots/03-bonk-memo.png`), while other runs in the same window
  degraded gracefully with the full attempt log in the memo. A
  dedicated RPC key in `SOLANA_RPC_URL` (free tiers exist) removes
  this limit.
- Risk thresholds are triage heuristics, not investment advice. Holder
  concentration counts token accounts, which include pool/exchange
  wallets — verify owners before acting on whale flags.
- CMC SAMPLE mode must not be used for the final submission.
