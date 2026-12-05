import json
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from app import agent as agent_module
from app.main import app
from app.models import OnchainSnapshot, Sourced
from app.providers_coingecko import CoinGeckoProvider
from app.solana_rpc import SolanaRPC

FIX = Path(__file__).parent / "fixtures"
USDC_MINT = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"


def load(name):
    return json.loads((FIX / name).read_text(encoding="utf-8"))


@pytest.fixture()
def client(monkeypatch):
    async def fake_fetch(self, mint):
        snap = self.parse_token(load("gt_token_usdc.json"), mint)
        snap.pools = self.parse_pools(load("gt_pools_usdc.json"))
        return snap

    async def fake_onchain(self, mint):
        supply, decimals = self.parse_supply(load("rpc_supply_usdc.json")["result"])
        holders = self.parse_holders(load("rpc_largest_usdc.json")["result"], supply)
        return OnchainSnapshot(
            mint=mint,
            rpc_url="test",
            supply=Sourced(supply, "Solana RPC getTokenSupply"),
            decimals=decimals,
            holders=holders,
            holders_source="Solana RPC getTokenLargestAccounts",
        )

    monkeypatch.setattr(CoinGeckoProvider, "fetch", fake_fetch)
    monkeypatch.setattr(SolanaRPC, "fetch", fake_onchain)
    return TestClient(app)


def test_health(client):
    r = client.get("/api/health")
    assert r.status_code == 200
    assert r.json()["status"] == "ok"


def test_analyze_returns_sourced_memo(client):
    r = client.get("/api/analyze", params={"q": USDC_MINT, "provider": "coingecko"})
    assert r.status_code == 200
    memo = r.json()["memo"]
    assert memo["token"]["symbol"] == "USDC"
    assert memo["risk"]["grade"]
    assert memo["figures"], "memo must carry sourced figures"
    for fig in memo["figures"]:
        assert fig["source"] and fig["fetched_at"]
    assert memo["holders"]["top"], "holder concentration must be present"
    assert memo["metrics"]["concentration"]["top10_pct"] is not None
    assert "CoinGecko" in memo["attribution"]


def test_analyze_stream_emits_steps_then_memo(client):
    with client.stream(
        "GET", "/api/analyze/stream", params={"q": USDC_MINT}
    ) as resp:
        body = "".join(resp.iter_text())
    assert '"type": "step"' in body
    assert '"type": "memo"' in body


def test_index_served(client):
    r = client.get("/")
    assert r.status_code == 200
    assert "Token Diligence Agent" in r.text
    assert "Connect Phantom" in r.text
