"""RDX Solana Pre-Trade & Tokenized Stocks Guard: FastAPI app and web terminal.

Local:   uvicorn main:app --reload --port 8000
Vercel:  exported as ``app`` (see vercel.json)
"""
from __future__ import annotations

import hmac
import logging
from pathlib import Path
from typing import Optional

from fastapi import FastAPI, Header, HTTPException, Query, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse, JSONResponse
from pydantic import BaseModel, Field

import market_engine as engine
import payments
import telegram_brief
from config import PRESET_MINTS, USDC_MINT, settings

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("rdx.api")

VERSION = "1.0.0"
INDEX_PATH = Path(__file__).resolve().parent / "static" / "index.html"

app = FastAPI(
    title="RDX Solana Pre-Trade & Tokenized Stocks Guard",
    version=VERSION,
    description=(
        "Pre-trade risk audits for Solana swaps (long-tail DEX pools and tokenized stocks / RWA), "
        "built on the CoinGecko On-Chain API, Solana RPC and the RDX Data Network. "
        "Market data by CoinGecko (https://www.coingecko.com/en/api). Not financial advice."
    ),
)
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["GET", "POST"], allow_headers=["*"])


@app.middleware("http")
async def security_headers(request: Request, call_next):
    response = await call_next(request)
    response.headers.setdefault("X-Content-Type-Options", "nosniff")
    response.headers.setdefault("Referrer-Policy", "no-referrer")
    response.headers.setdefault("X-Frame-Options", "DENY")
    return response


@app.exception_handler(engine.EngineError)
async def engine_error_handler(_: Request, exc: engine.EngineError) -> JSONResponse:
    return JSONResponse(status_code=exc.status_code, content={"error": exc.code, "message": str(exc)})


# --------------------------------------------------------------------------- #
# UI and metadata
# --------------------------------------------------------------------------- #
@app.get("/", response_class=HTMLResponse, include_in_schema=False)
async def index() -> HTMLResponse:
    try:
        html = INDEX_PATH.read_text(encoding="utf-8")
    except OSError:
        return HTMLResponse(
            "<h1>UI file missing</h1><p>static/index.html was not found. The JSON API is still available at "
            "<a href='/docs'>/docs</a>.</p>", status_code=500)
    return HTMLResponse(html, headers={"Cache-Control": "no-store"})


@app.get("/api/health")
async def health() -> dict:
    return {"status": "ok", "version": VERSION, "time": engine.now_iso()}


@app.get("/api/config")
async def public_config() -> dict:
    """Non-secret runtime configuration for the UI (never returns API keys)."""
    return {
        "name": app.title,
        "version": VERSION,
        "presets": PRESET_MINTS,
        "capabilities": {
            "coingecko_key": bool(settings.COINGECKO_API_KEY),
            "rdx_authenticated": bool(settings.RDX_SKYFIRE_API_KEY),
            "ai_notes": settings.ai_configured,
            "telegram": settings.telegram_configured,
            "telegram_send_endpoint": bool(settings.ADMIN_TOKEN),
        },
        "thresholds": {
            "impact_warn_pct": settings.IMPACT_WARN_PCT,
            "impact_block_pct": settings.IMPACT_BLOCK_PCT,
            "whale_top10_warn_pct": settings.WHALE_TOP10_WARN_PCT,
            "new_pool_min_liquidity_usd": settings.NEW_POOL_MIN_LIQUIDITY_USD,
        },
        "payment": {
            "required": settings.REQUIRE_PAYMENT,
            "price_usdc": settings.AUDIT_PRICE_USDC,
            "usdc_mint": USDC_MINT,
            "merchant_wallet": settings.SOLANA_MERCHANT_WALLET or None,
            "solana_pay_url": payments.solana_pay_url(),
        },
    }


# --------------------------------------------------------------------------- #
# Pre-trade audit
# --------------------------------------------------------------------------- #
@app.get("/api/pre-trade")
async def pre_trade(
    request: Request,
    mint: str = Query(..., description="Solana SPL token mint address"),
    size_usd: float = Query(1000.0, gt=0, le=1_000_000_000, description="Intended trade size in USD"),
    ai: bool = Query(False, description="Add an LLM desk note (needs NVIDIA_API_KEY or OPENROUTER_API_KEY)"),
    x_payment_signature: Optional[str] = Header(default=None),
):
    """Deterministic pre-trade risk audit. Verdict: EXECUTE_SAFE, REDUCE_SIZE or BLOCK_HIGH_RISK."""
    payment = None
    if x_payment_signature:
        payment = await payments.verify_usdc_payment(x_payment_signature)
    if settings.REQUIRE_PAYMENT and not (payment and payment["verified"]):
        if not settings.SOLANA_MERCHANT_WALLET:
            raise HTTPException(503, "REQUIRE_PAYMENT is on but SOLANA_MERCHANT_WALLET is not configured.")
        body = payments.payment_requirements(str(request.url))
        if payment:
            body["reason"] = payment["reason"]
        return JSONResponse(status_code=402, content=body)

    result = await engine.analyze_solana_pre_trade(mint, size_usd, include_ai_note=ai)
    if payment:
        if payment["verified"]:
            payments.redeem(payment["signature"])  # only consume after a successful audit
        result["payment"] = payment
    return result


class VerifyRequest(BaseModel):
    signature: str = Field(..., min_length=20, max_length=120)


@app.post("/api/payments/verify")
async def verify_payment(body: VerifyRequest) -> dict:
    """Check a Solana USDC payment without consuming it (used by the UI's pay-per-audit modal)."""
    return await payments.verify_usdc_payment(body.signature)


# --------------------------------------------------------------------------- #
# Tokenized stocks, scanner, Telegram
# --------------------------------------------------------------------------- #
@app.get("/api/tokenized-stocks")
async def tokenized_stocks() -> dict:
    return await engine.fetch_tokenized_stocks_terminal()


@app.get("/api/new-pools")
async def new_pools(
    min_liquidity_usd: Optional[float] = Query(None, ge=0, description="Defaults to NEW_POOL_MIN_LIQUIDITY_USD"),
    limit: int = Query(20, ge=1, le=50),
) -> dict:
    return await engine.scout_new_solana_pools(min_liquidity_usd, limit)


@app.get("/api/telegram-brief/preview")
async def telegram_preview(
    top_n: int = Query(3, ge=0, le=10, description="New pools to audit in the preview"),
    ai: bool = Query(False),
) -> dict:
    """Builds the daily brief exactly as it would be sent, without sending it."""
    return await telegram_brief.build_daily_brief(top_n=top_n, include_ai=ai)


@app.post("/api/telegram-brief/send")
async def telegram_send(x_admin_token: Optional[str] = Header(default=None)) -> dict:
    """Send the brief to the configured chat. Disabled unless ADMIN_TOKEN is set."""
    if not settings.ADMIN_TOKEN:
        raise HTTPException(503, "Sending over HTTP is disabled. Set ADMIN_TOKEN, or run `python telegram_brief.py`.")
    if not hmac.compare_digest((x_admin_token or "").encode(), settings.ADMIN_TOKEN.encode()):
        raise HTTPException(401, "Invalid or missing X-Admin-Token header.")
    if not settings.telegram_configured:
        raise HTTPException(503, "TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID must both be set.")
    brief = await telegram_brief.build_daily_brief()
    try:
        sent = await telegram_brief.send_telegram(brief["html"])
    except RuntimeError as exc:
        raise HTTPException(502, str(exc)) from exc
    return {"sent": True, **sent, "generated_at": brief["generated_at"]}


if __name__ == "__main__":
    import uvicorn

    uvicorn.run("main:app", host="127.0.0.1", port=8000, reload=True)
