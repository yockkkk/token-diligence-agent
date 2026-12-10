"""Solana RPC multi-endpoint fallback: retry, backoff, sticky, degrade."""
import asyncio
import json
from pathlib import Path

import httpx
import pytest

from app.solana_rpc import RPCError, SolanaRPC

BONK = "DezXAZ8z7PnrnRJjz3wXBoRgixCa6xjnB7YaB1pPB263"
EP_A = "https://rpc-a.example.com"
EP_B = "https://rpc-b.example.com"
EP_C = "https://rpc-c.example.com"

SUPPLY_OK = {
    "jsonrpc": "2.0",
    "id": 1,
    "result": {"value": {"amount": "1000000", "decimals": 5, "uiAmount": 10.0}},
}
LARGEST_OK = {
    "jsonrpc": "2.0",
    "id": 1,
    "result": {
        "value": [
            {"address": "HolderOne111111111111111111111111111111", "amount": "500000", "decimals": 5, "uiAmount": 5.0},
            {"address": "HolderTwo111111111111111111111111111111", "amount": "100000", "decimals": 5, "uiAmount": 1.0},
        ]
    },
}
ACCT_OK = {
    "jsonrpc": "2.0",
    "id": 1,
    "result": {"value": {"data": {"parsed": {"info": {"mintAuthority": None, "freezeAuthority": None, "decimals": 5}}}}},
}


def ok_for(method):
    return {"getTokenSupply": SUPPLY_OK, "getTokenLargestAccounts": LARGEST_OK, "getAccountInfo": ACCT_OK}[method]


def make_rpc(handler, urls=(EP_A, EP_B, EP_C), **kw):
    sleeps = []

    async def fake_sleep(delay):
        sleeps.append(delay)

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    rpc = SolanaRPC(urls=list(urls), client=client, sleep=fake_sleep, **kw)
    return rpc, sleeps


def method_of(request):
    return json.loads(request.content)["method"]


def test_429_retries_same_endpoint_then_succeeds():
    calls = {"n": 0}

    def handler(request):
        if str(request.url) == EP_A and method_of(request) == "getTokenLargestAccounts":
            calls["n"] += 1
            if calls["n"] == 1:
                return httpx.Response(429, json={"error": {"code": 429, "message": "Too many requests"}})
        return httpx.Response(200, json=ok_for(method_of(request)))

    rpc, sleeps = make_rpc(handler)
    snap = asyncio.run(rpc.fetch(BONK))
    assert len(snap.holders) == 2
    assert snap.holders[0].pct_of_supply == 50.0
    assert snap.holders_endpoint == EP_A
    assert "rpc-a.example.com" in snap.holders_source
    assert sleeps and sleeps[0] == 0.5  # first backoff step


def test_blocked_endpoint_falls_through_to_next():
    def handler(request):
        if str(request.url) == EP_A:
            return httpx.Response(
                403,
                json={"jsonrpc": "2.0", "error": {"code": -32602, "message": "Request blocked"}, "id": 1},
            )
        return httpx.Response(200, json=ok_for(method_of(request)))

    rpc, sleeps = make_rpc(handler)
    snap = asyncio.run(rpc.fetch(BONK))
    assert snap.holders_endpoint == EP_B
    assert len(snap.holders) == 2
    assert snap.holders_error == ""
    assert any("rpc-a.example.com" in a for a in snap.rpc_attempts)
    assert any("rpc-b.example.com" in a and a.endswith(": ok") for a in snap.rpc_attempts)


def test_timeout_then_next_endpoint():
    def handler(request):
        if str(request.url) == EP_A:
            raise httpx.ConnectTimeout("slow", request=request)
        return httpx.Response(200, json=ok_for(method_of(request)))

    rpc, sleeps = make_rpc(handler)
    snap = asyncio.run(rpc.fetch(BONK))
    assert snap.holders_endpoint == EP_B
    assert len(sleeps) >= 1  # timeouts are retryable: one backoff on A


def test_retry_after_header_is_honored():
    calls = {"n": 0}

    def handler(request):
        if str(request.url) == EP_A and method_of(request) == "getTokenLargestAccounts":
            calls["n"] += 1
            if calls["n"] == 1:
                return httpx.Response(429, headers={"retry-after": "2"}, text="slow down")
        return httpx.Response(200, json=ok_for(method_of(request)))

    rpc, sleeps = make_rpc(handler)
    asyncio.run(rpc.fetch(BONK))
    assert 2.0 in sleeps


def test_sticky_endpoint_reused_on_next_call():
    seen = []

    def handler(request):
        seen.append((str(request.url), method_of(request)))
        if str(request.url) == EP_A:
            return httpx.Response(403, text="forbidden")
        return httpx.Response(200, json=ok_for(method_of(request)))

    rpc, _ = make_rpc(handler)
    asyncio.run(rpc.fetch(BONK))
    seen.clear()
    asyncio.run(rpc.fetch(BONK))
    largest_hosts = [u for u, m in seen if m == "getTokenLargestAccounts"]
    assert largest_hosts[0] == EP_B  # sticky: B tried first


def test_all_endpoints_fail_degrades_gracefully():
    def handler(request):
        return httpx.Response(429, json={"error": {"code": 429, "message": "Too many requests"}})

    rpc, _ = make_rpc(handler, cg_api_key="")
    snap = asyncio.run(rpc.fetch(BONK))
    assert snap.holders == []
    assert "all 3 RPC endpoint(s)" in snap.holders_error
    assert "SOLANA_RPC_URL" in snap.holders_error
    assert snap.rpc_attempts  # attempt log preserved for disclosure


def test_rpc_error_rate_limit_code_is_retryable():
    calls = {"n": 0}

    def handler(request):
        if method_of(request) == "getTokenLargestAccounts":
            calls["n"] += 1
            if calls["n"] == 1:
                return httpx.Response(
                    200,
                    json={"jsonrpc": "2.0", "error": {"code": -32029, "message": "Too Many Requests"}, "id": 1},
                )
        return httpx.Response(200, json=ok_for(method_of(request)))

    rpc, sleeps = make_rpc(handler)
    snap = asyncio.run(rpc.fetch(BONK))
    assert len(snap.holders) == 2
    assert sleeps  # backed off once


CG_INFO_BONK = json.loads(
    (Path(__file__).parent / "fixtures" / "cg_token_info_bonk.json").read_text(encoding="utf-8")
)


def test_cg_token_info_fallback_when_rpc_fails():
    def handler(request):
        url = str(request.url)
        if "pro-api.coingecko.com" in url:
            assert request.headers.get("x-cg-pro-api-key") == "test-key"
            assert url.endswith(f"/tokens/{BONK}/info")  # /holders is dead (404)
            return httpx.Response(200, json=CG_INFO_BONK)
        if method_of(request) == "getTokenLargestAccounts":
            return httpx.Response(429, text="limited")
        return httpx.Response(200, json=ok_for(method_of(request)))

    rpc, _ = make_rpc(handler, cg_api_key="test-key")
    snap = asyncio.run(rpc.fetch(BONK))
    # Bucket data must never be dressed up as per-holder rows.
    assert snap.holders == []
    buckets = snap.holder_buckets
    assert buckets is not None
    assert buckets.top10_pct == 40.7622
    assert buckets.holder_count == 912345
    assert buckets.buckets_pct["11_20"] == 9.8518
    assert buckets.buckets_pct["rest"] == 38.0006
    assert "CoinGecko Onchain API token info" in snap.holders_source
    assert snap.holders_error == ""
    assert any("CoinGecko token info holders: ok" in a for a in snap.rpc_attempts)


def test_parse_cg_holder_buckets_bonk_fixture():
    rpc, _ = make_rpc(lambda r: httpx.Response(200, json={}))
    buckets = rpc.parse_cg_holder_buckets(CG_INFO_BONK)
    assert buckets is not None
    assert buckets.holder_count == 912345
    assert buckets.top10_pct == 40.7622
    assert buckets.buckets_pct == {
        "top_10": 40.7622,
        "11_20": 9.8518,
        "21_40": 11.3854,
        "rest": 38.0006,
    }
    assert buckets.last_updated == "2026-12-05T00:00:00Z"


def test_parse_cg_holder_buckets_missing_block():
    rpc, _ = make_rpc(lambda r: httpx.Response(200, json={}))
    assert rpc.parse_cg_holder_buckets({}) is None
    assert rpc.parse_cg_holder_buckets({"data": {"attributes": {}}}) is None
    # Holders block present but no distribution: parse survives, top10 None.
    partial = rpc.parse_cg_holder_buckets(
        {"data": {"attributes": {"holders": {"count": "42"}}}}
    )
    assert partial is not None
    assert partial.holder_count == 42
    assert partial.top10_pct is None


def test_cg_fallback_missing_holders_block_degrades():
    def handler(request):
        url = str(request.url)
        if "pro-api.coingecko.com" in url:
            return httpx.Response(
                200, json={"data": {"attributes": {"name": "Bonk"}}}
            )
        if method_of(request) == "getTokenLargestAccounts":
            return httpx.Response(429, text="limited")
        return httpx.Response(200, json=ok_for(method_of(request)))

    rpc, _ = make_rpc(handler, cg_api_key="test-key")
    snap = asyncio.run(rpc.fetch(BONK))
    assert snap.holders == []
    assert snap.holder_buckets is None
    assert "no holder distribution" in snap.holders_error
    assert "SOLANA_RPC_URL" in snap.holders_error


def test_call_raises_after_chain_exhausted():
    def handler(request):
        return httpx.Response(500, text="boom")

    rpc, _ = make_rpc(handler, urls=(EP_A,))
    with pytest.raises(RPCError):
        asyncio.run(rpc._call("getTokenSupply", [BONK]))


def test_single_url_constructor_keeps_single_endpoint():
    rpc = SolanaRPC(url="https://only.example.com")
    assert rpc.endpoints == ["https://only.example.com"]
    assert rpc.url == "https://only.example.com"


def test_default_chain_starts_with_configured_url():
    from app.config import settings

    rpc = SolanaRPC()
    assert rpc.endpoints[0] == settings.solana_rpc_url
    assert len(rpc.endpoints) >= 5
    assert len(set(rpc.endpoints)) == len(rpc.endpoints)


def test_cooldown_skips_failed_endpoint_until_expiry():
    now = [1000.0]
    seen = []
    state = {"b_down": False}

    def handler(request):
        seen.append((str(request.url), method_of(request)))
        if str(request.url) == EP_A:
            raise httpx.ConnectError("refused", request=request)
        if str(request.url) == EP_B and state["b_down"]:
            return httpx.Response(403, text="forbidden")
        return httpx.Response(200, json=ok_for(method_of(request)))

    rpc, _ = make_rpc(handler, urls=(EP_A, EP_B), clock=lambda: now[0])
    asyncio.run(rpc.fetch(BONK))
    seen.clear()
    asyncio.run(rpc.fetch(BONK))
    assert all(u != EP_A for u, _ in seen)  # A cooling down: skipped
    now[0] += 121  # transport cooldown is 120s
    state["b_down"] = True
    seen.clear()
    asyncio.run(rpc.fetch(BONK))
    assert any(u == EP_A for u, _ in seen)  # eligible again after expiry


def test_second_pass_retries_rate_limited_endpoints():
    calls = {"largest": 0}

    def handler(request):
        if method_of(request) == "getTokenLargestAccounts":
            calls["largest"] += 1
            # Pass 1: both attempts on A and B rate-limit (4 calls).
            # Pass 2: first retry succeeds.
            if calls["largest"] <= 4:
                return httpx.Response(429, text="limited")
        return httpx.Response(200, json=ok_for(method_of(request)))

    rpc, sleeps = make_rpc(handler, urls=(EP_A, EP_B), rate_pass_delays=(4.0,))
    snap = asyncio.run(rpc.fetch(BONK))
    assert len(snap.holders) == 2
    assert snap.holders_endpoint == EP_A
    assert 4.0 in sleeps  # second-pass pause
    assert any("pass 2: ok" in a for a in snap.rpc_attempts)


def test_second_pass_skips_transport_dead_endpoints():
    calls = {"a": 0}

    def handler(request):
        if str(request.url) == EP_A:
            calls["a"] += 1
            raise httpx.ConnectError("refused", request=request)
        if method_of(request) == "getTokenLargestAccounts":
            return httpx.Response(429, text="limited")
        return httpx.Response(200, json=ok_for(method_of(request)))

    rpc, _ = make_rpc(handler, urls=(EP_A, EP_B), cg_api_key="")
    snap = asyncio.run(rpc.fetch(BONK))
    assert snap.holders == []
    # A fails transport on getTokenSupply (2 attempts) and cools down,
    # so later methods skip it; pass 2 retries only rate-limited B.
    assert calls["a"] == 2
    assert any("pass 2" in a and "rpc-b" in a for a in snap.rpc_attempts)
    assert not any("pass 2" in a and "rpc-a" in a for a in snap.rpc_attempts)


def test_third_pass_succeeds_after_two_rate_limit_rounds():
    calls = {"largest": 0}

    def handler(request):
        if method_of(request) == "getTokenLargestAccounts":
            calls["largest"] += 1
            # Pass 1: 4 calls (2 endpoints x 2 attempts). Pass 2: 2
            # calls. Pass 3: first call succeeds.
            if calls["largest"] <= 6:
                return httpx.Response(429, text="limited")
        return httpx.Response(200, json=ok_for(method_of(request)))

    rpc, sleeps = make_rpc(
        handler, urls=(EP_A, EP_B), rate_pass_delays=(4.0, 10.0), largest_budget_s=60.0
    )
    snap = asyncio.run(rpc.fetch(BONK))
    assert len(snap.holders) == 2
    assert 4.0 in sleeps and 10.0 in sleeps
    assert any("pass 3: ok" in a for a in snap.rpc_attempts)


def test_largest_accounts_budget_skips_late_passes():
    calls = {"largest": 0}

    def handler(request):
        if method_of(request) == "getTokenLargestAccounts":
            calls["largest"] += 1
            return httpx.Response(429, text="limited")
        return httpx.Response(200, json=ok_for(method_of(request)))

    # Default 7s budget: pass 1 backoffs (0.5+0.5) plus the 4s pass-2
    # pause fit, but pass 3's 10s pause would overrun the budget, so
    # the walk stops and holder data degrades instead of waiting.
    rpc, sleeps = make_rpc(handler, urls=(EP_A, EP_B), cg_api_key="")
    snap = asyncio.run(rpc.fetch(BONK))
    assert snap.holders == []
    assert 10.0 not in sleeps
    assert any("pass 3 skipped" in a for a in snap.rpc_attempts)
    assert "all 2 RPC endpoint(s)" in snap.holders_error


def test_all_cooled_down_still_tries_chain():
    now = [1000.0]

    def handler(request):
        return httpx.Response(429, text="limited")

    rpc, _ = make_rpc(handler, urls=(EP_A,), clock=lambda: now[0], cg_api_key="")
    snap1 = asyncio.run(rpc.fetch(BONK))
    assert snap1.holders == []
    # A is in 30s rate-limit cooldown, but it is the only endpoint:
    # the chain must still be attempted rather than skipped entirely.
    snap2 = asyncio.run(rpc.fetch(BONK))
    assert any("rpc-a.example.com" in a for a in snap2.rpc_attempts)
