"""Data models shared across providers, metrics, risk rules and the memo."""
from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone


def utcnow_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


@dataclass
class Sourced:
    """A numeric value with provenance: which endpoint, fetched when."""

    value: float | None
    source: str
    fetched_at: str = field(default_factory=utcnow_iso)
    note: str = ""

    def as_dict(self) -> dict:
        return {
            "value": self.value,
            "source": self.source,
            "fetched_at": self.fetched_at,
            "note": self.note,
        }


@dataclass
class PoolInfo:
    address: str
    name: str
    dex: str
    reserve_usd: float | None
    volume_24h_usd: float | None
    price_change_24h_pct: float | None
    created_at: str | None
    transactions_24h: int | None = None
    source: str = ""


@dataclass
class TokenSnapshot:
    """Normalized token view produced by a market-data provider."""

    provider: str
    sample: bool
    mint: str
    name: str
    symbol: str
    decimals: int | None = None
    price_usd: Sourced | None = None
    market_cap_usd: Sourced | None = None
    fdv_usd: Sourced | None = None
    total_liquidity_usd: Sourced | None = None
    volume_24h_usd: Sourced | None = None
    price_change_24h_pct: Sourced | None = None
    price_change_7d_pct: Sourced | None = None
    total_supply: Sourced | None = None
    circulating_supply: Sourced | None = None
    pools: list[PoolInfo] = field(default_factory=list)
    extra: dict = field(default_factory=dict)


@dataclass
class HolderInfo:
    address: str
    ui_amount: float
    pct_of_supply: float


@dataclass
class OnchainSnapshot:
    mint: str
    rpc_url: str
    supply: Sourced | None = None
    decimals: int | None = None
    mint_authority: str | None = None
    freeze_authority: str | None = None
    holders: list[HolderInfo] = field(default_factory=list)
    holders_source: str = ""
    holders_error: str = ""
    # Endpoint that served the holder data ("" when unavailable) and a
    # human-readable log of every RPC attempt made during fetch().
    holders_endpoint: str = ""
    rpc_attempts: list[str] = field(default_factory=list)


@dataclass
class RiskFlag:
    code: str
    severity: str  # info | low | medium | high | critical
    title: str
    detail: str
    evidence: str

    def as_dict(self) -> dict:
        return {
            "code": self.code,
            "severity": self.severity,
            "title": self.title,
            "detail": self.detail,
            "evidence": self.evidence,
        }
