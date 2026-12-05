"""FastAPI entrypoint: JSON + SSE analysis API and static Vue frontend."""
from __future__ import annotations

import json
from pathlib import Path

from fastapi import FastAPI, Query
from fastapi.responses import FileResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles

from .agent import run_analysis
from .config import settings
from .providers_coingecko import CoinGeckoProvider

BASE_DIR = Path(__file__).resolve().parent.parent
STATIC_DIR = BASE_DIR / "static"

app = FastAPI(title="Token Diligence Agent", version="1.0.0")


@app.get("/api/health")
async def health() -> dict:
    return {
        "status": "ok",
        "coingecko_mode": settings.coingecko_mode,
        "cmc_mode": settings.cmc_mode,
        "solana_rpc_url": settings.solana_rpc_url,
        "solana_rpc_urls": settings.solana_rpc_urls,
        "llm_enabled": bool(settings.llm_api_key),
    }


@app.get("/api/search")
async def search(q: str = Query(min_length=1)) -> dict:
    try:
        resolution = await CoinGeckoProvider().resolve_token(q)
    except Exception as exc:  # noqa: BLE001 - API must degrade, not 500
        return {"query": q, "results": [], "error": str(exc)}
    if not resolution:
        return {"query": q, "results": []}
    return {
        "query": q,
        "results": resolution["candidates"][:10],
        "chosen_mint": resolution["chosen"]["mint"],
        "rationale": resolution["rationale"],
    }


@app.get("/api/analyze/stream")
async def analyze_stream(
    q: str = Query(min_length=1), provider: str = Query("coingecko")
) -> StreamingResponse:
    async def events():
        try:
            async for event in run_analysis(q, provider):
                yield f"data: {json.dumps(event, ensure_ascii=False)}\n\n"
        except Exception as exc:
            yield f"data: {json.dumps({'type': 'error', 'message': str(exc)}, ensure_ascii=False)}\n\n"

    return StreamingResponse(events(), media_type="text/event-stream")


@app.get("/api/analyze")
async def analyze(q: str = Query(min_length=1), provider: str = Query("coingecko")) -> dict:
    memo = None
    steps: list[str] = []
    try:
        async for event in run_analysis(q, provider):
            if event.get("type") == "memo":
                memo = event.get("memo")
            elif event.get("type") == "error":
                return {"error": event.get("message", "analysis failed"), "steps": steps}
            else:
                steps.append(event.get("message", ""))
    except Exception as exc:  # noqa: BLE001 - never surface a bare 500
        return {"error": str(exc) or type(exc).__name__, "steps": steps}
    return {"steps": steps, "memo": memo}


app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")


@app.get("/")
async def index() -> FileResponse:
    return FileResponse(STATIC_DIR / "index.html")


if __name__ == "__main__":
    import uvicorn

    uvicorn.run(app, host=settings.host, port=settings.port)
