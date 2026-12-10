"""Runtime configuration, read from environment variables only."""
from __future__ import annotations

import os
from dataclasses import dataclass

from dotenv import load_dotenv

load_dotenv()

# Some sandboxes export NO_PROXY entries like "[::1]" that httpx cannot
# parse ("Invalid port"). Strip bracketed entries so proxy env handling
# stays intact for outbound API calls.
for _var in ("NO_PROXY", "no_proxy"):
    if os.environ.get(_var):
        os.environ[_var] = ",".join(
            e for e in os.environ[_var].split(",") if not e.strip().startswith("[")
        )


@dataclass
class Settings:
    coingecko_api_key: str = os.getenv("COINGECKO_API_KEY", "")
    coingecko_api_plan: str = os.getenv("COINGECKO_API_PLAN", "analyst")
    cmc_api_key: str = os.getenv("CMC_API_KEY", "")
    solana_rpc_url: str = os.getenv(
        "SOLANA_RPC_URL", "https://api.mainnet-beta.solana.com"
    )
    # Optional comma-separated override of the whole RPC fallback chain.
    solana_rpc_urls_env: str = os.getenv("SOLANA_RPC_URLS", "")
    llm_api_key: str = os.getenv("LLM_API_KEY", "")
    llm_base_url: str = os.getenv("LLM_BASE_URL", "https://api.openai.com/v1")
    llm_model: str = os.getenv("LLM_MODEL", "gpt-4o-mini")
    host: str = os.getenv("HOST", "127.0.0.1")
    port: int = int(os.getenv("PORT", "8000"))
    # Finished memos are cached briefly so repeat views of the same
    # token return instantly; the memo keeps its original fetch
    # timestamps, and the step stream discloses cache hits.
    analysis_cache_ttl_s: int = int(os.getenv("ANALYSIS_CACHE_TTL_S", "600"))

    @property
    def coingecko_mode(self) -> str:
        return "coingecko-onchain" if self.coingecko_api_key else "geckoterminal-public"

    @property
    def cmc_mode(self) -> str:
        return "live" if self.cmc_api_key else "sample"

    @property
    def solana_rpc_urls(self) -> list[str]:
        """Ordered RPC fallback chain.

        SOLANA_RPC_URLS (comma-separated) replaces the chain entirely.
        Otherwise SOLANA_RPC_URL goes first, followed by the built-in
        keyless public endpoints, de-duplicated.
        """
        if self.solana_rpc_urls_env.strip():
            return [u.strip() for u in self.solana_rpc_urls_env.split(",") if u.strip()]
        chain = [self.solana_rpc_url]
        for url in DEFAULT_SOLANA_RPC_ENDPOINTS:
            if url not in chain:
                chain.append(url)
        return chain


# Keyless public Solana mainnet endpoints, ordered by measured
# reliability. getTokenLargestAccounts is a heavy indexed method that
# public endpoints throttle aggressively (HTTP 429 / method blocks),
# so the RPC client walks this chain with backoff until one answers.
# Endpoints that now require an API key (BlockPI, dRPC, Ankr, RPCPool)
# are deliberately excluded.
DEFAULT_SOLANA_RPC_ENDPOINTS = [
    "https://api.mainnet-beta.solana.com",
    "https://solana-rpc.publicnode.com",
    "https://solana.api.onfinality.io/public",
    "https://solana-mainnet.g.alchemy.com/v2/demo",
    "https://solana-mainnet.rpc.extrnode.com",
    "https://solana-mainnet.public.blastapi.io",
    "https://solana-mainnet.rpc.stakely.io",
    "https://solana-mainnet.rpc.fluxrpc.com",
    "https://solana-mainnet-rpc.nodies.app",
    "https://solana-mainnet.rpc.pocket.network",
    "https://solana-mainnet.rpc.dwellir.com",
    "https://solana-mainnet.rpc.bnb48.club",
    "https://solana-mainnet.rpc.gsr.io",
]


settings = Settings()
