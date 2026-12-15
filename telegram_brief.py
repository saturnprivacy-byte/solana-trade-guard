"""Daily Solana New-Pool & Pre-Trade Risk Digest for Telegram.

Run directly (this is what the GitHub Actions workflow does):

    python telegram_brief.py              # build and send
    python telegram_brief.py --dry-run    # build and print, send nothing
"""
from __future__ import annotations

import argparse
import asyncio
import html
import logging
import re
import sys
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

import httpx

import market_engine as engine
from config import settings

log = logging.getLogger("rdx.telegram")

TELEGRAM_LIMIT = 4000  # hard cap is 4096 characters
VERDICT_ICON = {"EXECUTE_SAFE": "✅", "REDUCE_SIZE": "⚠️", "BLOCK_HIGH_RISK": "⛔"}


def _e(value: Any) -> str:
    return html.escape(str(value if value is not None else "n/a"), quote=True)


def _age(minutes: Optional[float]) -> str:
    if minutes is None:
        return "n/a"
    return f"{minutes:.0f}m" if minutes < 90 else f"{minutes / 60:.1f}h"


def _plain(text: str) -> str:
    return html.unescape(re.sub(r"<[^>]+>", "", text))


async def _audit_pools(pools: List[Dict[str, Any]], size: float) -> List[Dict[str, Any]]:
    sem = asyncio.Semaphore(2)

    async def one(pool: Dict[str, Any]) -> Dict[str, Any]:
        mint = pool.get("base_token_mint")
        if not mint:
            return {"pool": pool, "audit": None, "error": "base token mint unavailable"}
        async with sem:
            try:
                return {"pool": pool, "audit": await engine.analyze_solana_pre_trade(mint, size), "error": None}
            except engine.EngineError as exc:
                return {"pool": pool, "audit": None, "error": str(exc)}
            except Exception as exc:  # noqa: BLE001 - one bad pool must not sink the brief
                log.warning("audit failed for %s: %s", mint, exc)
                return {"pool": pool, "audit": None, "error": f"{type(exc).__name__}"}

    return list(await asyncio.gather(*[one(p) for p in pools]))


async def build_daily_brief(top_n: Optional[int] = None, include_ai: bool = True) -> Dict[str, Any]:
    top_n = settings.BRIEF_TOP_N if top_n is None else max(0, min(int(top_n), 10))
    size = settings.BRIEF_TRADE_SIZE_USD
    now = datetime.now(timezone.utc)

    pools_res, stocks_res, net_res = await asyncio.gather(
        engine.scout_new_solana_pools(),
        engine.fetch_tokenized_stocks_terminal(),
        engine.fetch_solana_network_snapshot(),
        return_exceptions=True,
    )
    pools_data = pools_res if isinstance(pools_res, dict) else None
    stocks_data = stocks_res if isinstance(stocks_res, dict) else None
    network = net_res if isinstance(net_res, dict) else None

    audited = await _audit_pools((pools_data or {}).get("pools", [])[:top_n], size) if pools_data and top_n else []

    lines: List[str] = [f"<b>RDX Solana Pre-Trade Brief</b>  {now:%d %b %Y, %H:%M} UTC", ""]

    # Network
    if network:
        fee = network.get("priority_fee_micro_lamports")
        lines.append(
            f"<b>Network</b>  priority fee {_e(f'{fee:,.0f}' if fee is not None else 'n/a')} µ-lamports/CU, "
            f"MEV risk <b>{_e(network.get('mev_level'))}</b> "
            f'(<a href="{_e(network.get("url"))}">{_e(network.get("source"))}</a>)'
        )
    else:
        lines.append("<b>Network</b>  fee and MEV telemetry unavailable")
    lines.append("")

    # New pools
    lines.append(f"<b>New Solana pools above {_e(engine.fmt_usd(settings.NEW_POOL_MIN_LIQUIDITY_USD))} liquidity</b>")
    if pools_data is None:
        lines.append(f"Scanner unavailable: {_e(pools_res)}")
    elif not audited:
        lines.append("No qualifying pools right now." if not pools_data["pools"] else "Audits skipped.")
    for item in audited:
        pool, audit = item["pool"], item["audit"]
        symbol = _e(pool.get("symbol") or "?")
        link = f'<a href="{_e(pool.get("url"))}">{symbol}</a>' if pool.get("url") else symbol
        lines.append(
            f"• {link}  liq {_e(engine.fmt_usd(pool.get('liquidity_usd')))}, "
            f"vol24h {_e(engine.fmt_usd(pool.get('volume_24h_usd')))}, age {_e(_age(pool.get('age_minutes')))}"
        )
        if audit:
            flags = [f["code"] for f in audit["red_flags"] if f["severity"] != "info"]
            lines.append(
                f"   {VERDICT_ICON.get(audit['verdict'], '')} <b>{_e(audit['verdict'])}</b>, "
                f"impact {_e(engine.fmt_pct(audit['price_impact_pct']))} on {_e(engine.fmt_usd(size))}"
                + (f", {_e(', '.join(flags))}" if flags else "")
            )
        else:
            lines.append(f"   audit unavailable: {_e(item['error'])}")
    lines.append("")

    # Tokenized stocks / RWA
    lines.append("<b>Tokenized stocks and RWA</b>")
    if stocks_data is None:
        lines.append(f"Terminal unavailable: {_e(stocks_res)}")
    else:
        rows = stocks_data["rows"]
        flagged = sorted(
            (r for r in rows if r["nav_premium_pct"] is not None and "NAV_DISLOCATION" in r["alerts"] or "NAV_WATCH" in r["alerts"]),
            key=lambda r: abs(r["nav_premium_pct"] or 0), reverse=True)[:4]
        s = stocks_data["summary"]
        lines.append(
            f"{s['assets']} assets tracked, {s['nav_dislocations']} NAV dislocations, "
            f"{s['wide_spreads']} wide spreads, {s['thin_liquidity']} thin"
        )
        for r in flagged:
            lines.append(f"• {_e(r['symbol'])}  {_e(engine.fmt_pct(r['nav_premium_pct'], signed=True))} vs NAV, "
                         f"vol24h {_e(engine.fmt_usd(r['volume_24h_usd']))}")
        if not stocks_data["sources"]["rdx_rwa"]["ok"]:
            lines.append("<i>NAV comparison offline: RDX RWA feed unavailable.</i>")
    lines.append("")

    # Optional LLM note, appended after deterministic data
    ai_note = None
    if include_ai and settings.ai_configured and (audited or stocks_data):
        ai_note = await engine.generate_desk_note(
            "daily_brief",
            {
                "network": {k: (network or {}).get(k) for k in ("priority_fee_micro_lamports", "mev_level", "source")},
                "pools": [engine.compact_audit(a["audit"]) | {"pool_liquidity_usd": a["pool"].get("liquidity_usd")}
                          for a in audited if a["audit"]],
                "tokenized_summary": (stocks_data or {}).get("summary"),
            },
        )
    if ai_note:
        lines += [f"<b>Desk note</b>\n{_e(ai_note)}", ""]

    footer = ('<i>Data: <a href="https://www.coingecko.com/en/api">CoinGecko API</a>, GeckoTerminal, '
              'RDX Data Network. Automated risk screening, not financial advice.</i>')
    body = "\n".join(lines)
    while len(body) + len(footer) + 1 > TELEGRAM_LIMIT and len(lines) > 6:
        lines.pop()  # drop lowest-priority lines (end of brief) until it fits
        body = "\n".join(lines)
    text = body.rstrip() + "\n" + footer
    return {
        "html": text,
        "plain": _plain(text),
        "generated_at": now.isoformat(timespec="seconds"),
        "stats": {"pools_audited": len(audited), "ai_note": bool(ai_note)},
    }


async def send_telegram(text_html: str) -> Dict[str, Any]:
    if not settings.telegram_configured:
        raise RuntimeError("TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID must both be set.")
    url = f"https://api.telegram.org/bot{settings.TELEGRAM_BOT_TOKEN}/sendMessage"
    payload = {
        "chat_id": settings.TELEGRAM_CHAT_ID,
        "text": text_html,
        "parse_mode": "HTML",
        "disable_web_page_preview": True,
    }
    async with httpx.AsyncClient(timeout=20.0) as client:
        resp = await client.post(url, json=payload)
    try:
        body = resp.json()
    except ValueError:
        body = {}
    if resp.status_code != 200 or not body.get("ok"):
        raise RuntimeError(f"Telegram rejected the message (HTTP {resp.status_code}): {body.get('description', 'no detail')}")
    return {"message_id": (body.get("result") or {}).get("message_id")}


async def _run(args: argparse.Namespace) -> int:
    brief = await build_daily_brief(top_n=args.top_n, include_ai=not args.no_ai)
    if args.dry_run:
        print(brief["plain"])
        return 0
    sent = await send_telegram(brief["html"])
    log.info("Telegram brief sent (message_id=%s)", sent["message_id"])
    return 0


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    parser = argparse.ArgumentParser(description="Send the daily Solana pre-trade risk brief to Telegram.")
    parser.add_argument("--dry-run", action="store_true", help="print the brief instead of sending it")
    parser.add_argument("--top-n", type=int, default=None, help="new pools to audit (default BRIEF_TOP_N)")
    parser.add_argument("--no-ai", action="store_true", help="skip the optional LLM desk note")
    args = parser.parse_args()
    try:
        sys.exit(asyncio.run(_run(args)))
    except (RuntimeError, engine.EngineError) as exc:
        log.error("%s", exc)
        sys.exit(1)


if __name__ == "__main__":
    main()
