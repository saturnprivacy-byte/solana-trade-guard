"""Fusion engine: CoinGecko / GeckoTerminal on-chain data + RDX gas & RWA feeds + Solana RPC.

Public API
----------
analyze_solana_pre_trade(mint_address, trade_size_usd)   deterministic pre-trade audit
fetch_tokenized_stocks_terminal()                         tokenized stocks / RWA comparison
scout_new_solana_pools()                                  newly created long-tail pools
fetch_solana_network_snapshot()                           priority fees + MEV level
generate_desk_note(kind, payload)                         optional LLM commentary (never changes a verdict)

Every verdict is computed from deterministic rules over fetched data. The LLM, when
configured, only writes a short note that explains the numbers.
"""
from __future__ import annotations

import asyncio
import json
import logging
import math
import re
import time
from datetime import datetime, timezone
from typing import Any, Dict, Iterable, List, Optional, Tuple

import httpx

from config import settings

log = logging.getLogger("rdx.engine")

BASE58_RE = re.compile(r"^[1-9A-HJ-NP-Za-km-z]{32,44}$")
LEVELS = ["low", "moderate", "elevated", "high"]

CG_API_URL = "https://www.coingecko.com/en/api"
GT_URL = "https://www.geckoterminal.com"
RPC_FEES_DOC = "https://solana.com/docs/rpc/http/getrecentprioritizationfees"
RDX_GAS_PAGE = "https://gas.rdxdata.xyz"
RDX_RWA_PAGE = "https://rwa.rdxdata.xyz"


# --------------------------------------------------------------------------- #
# Errors
# --------------------------------------------------------------------------- #
class EngineError(Exception):
    status_code = 500
    code = "engine_error"


class InvalidInput(EngineError):
    status_code = 422
    code = "invalid_input"


class TokenNotFound(EngineError):
    status_code = 404
    code = "token_not_found"


class UpstreamError(EngineError):
    status_code = 502
    code = "upstream_unavailable"


class HTTPFailure(Exception):
    def __init__(self, status: Optional[int], message: str, url: str = ""):
        super().__init__(message)
        self.status = status
        self.url = url


# --------------------------------------------------------------------------- #
# Small utilities
# --------------------------------------------------------------------------- #
def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _f(value: Any, default: Optional[float] = None) -> Optional[float]:
    try:
        if value is None or value == "" or isinstance(value, bool):
            return default
        x = float(value)
        return x if math.isfinite(x) else default
    except (TypeError, ValueError):
        return default


def fmt_usd(x: Optional[float]) -> str:
    if x is None:
        return "n/a"
    ax = abs(x)
    for limit, suffix in ((1e9, "B"), (1e6, "M"), (1e3, "K")):
        if ax >= limit:
            return f"${x / limit:,.2f}{suffix}" if limit >= 1e6 else f"${x / limit:,.1f}{suffix}"
    return f"${x:,.2f}"


def fmt_pct(x: Optional[float], signed: bool = False) -> str:
    if x is None:
        return "n/a"
    if x != 0 and abs(x) < 0.01:
        return "<0.01%"
    return f"{x:+.2f}%" if signed else f"{x:.2f}%"


def _csv(value: str) -> List[str]:
    return [v.strip() for v in value.split(",") if v.strip()]


def _first(d: Dict[str, Any], keys: Iterable[str]) -> Any:
    lowered = {str(k).lower(): v for k, v in d.items()}
    for key in keys:
        if key in lowered and lowered[key] is not None:
            return lowered[key]
    return None


def _walk(obj: Any, depth: int = 0):
    if depth > 6:
        return
    if isinstance(obj, dict):
        for k, v in obj.items():
            yield str(k).lower(), v
            yield from _walk(v, depth + 1)
    elif isinstance(obj, list):
        for v in obj[:50]:
            yield from _walk(v, depth + 1)


def _deep_find(obj: Any, keys: Iterable[str]) -> Any:
    items = list(_walk(obj))
    for key in keys:
        for k, v in items:
            if k == key and v is not None:
                return v
    return None


# --- links used for per-metric attribution ----------------------------------
def gt_token_url(mint: str) -> str:
    return f"{GT_URL}/solana/tokens/{mint}"


def gt_pool_url(pool: str) -> str:
    return f"{GT_URL}/solana/pools/{pool}"


def cg_coin_url(coin_id: str) -> str:
    return f"https://www.coingecko.com/en/coins/{coin_id}"


def solscan_token_url(mint: str) -> str:
    return f"https://solscan.io/token/{mint}"


# --------------------------------------------------------------------------- #
# HTTP layer (httpx) with TTL cache and 429 handling
# --------------------------------------------------------------------------- #
_CACHE: Dict[str, Tuple[float, Any]] = {}


def _cache_get(key: str) -> Any:
    hit = _CACHE.get(key)
    if hit and hit[0] > time.monotonic():
        return hit[1]
    _CACHE.pop(key, None)
    return None


def _cache_set(key: str, value: Any, ttl: float) -> None:
    if len(_CACHE) > 512:
        now = time.monotonic()
        for k in [k for k, (exp, _) in _CACHE.items() if exp <= now]:
            _CACHE.pop(k, None)
    _CACHE[key] = (time.monotonic() + ttl, value)


def http_client() -> httpx.AsyncClient:
    return httpx.AsyncClient(
        timeout=httpx.Timeout(settings.HTTP_TIMEOUT_SECONDS, connect=6.0),
        headers={"User-Agent": "rdx-solana-trade-guard/1.0", "Accept": "application/json"},
        follow_redirects=True,
    )


def _retry_after(resp: httpx.Response) -> float:
    try:
        return min(max(float(resp.headers.get("retry-after", "1.5")), 0.5), 4.0)
    except ValueError:
        return 1.5


async def _get_json(
    client: httpx.AsyncClient,
    url: str,
    params: Optional[Dict[str, Any]] = None,
    headers: Optional[Dict[str, str]] = None,
    retries: int = 1,
) -> Any:
    for attempt in range(retries + 1):
        try:
            resp = await client.get(url, params=params, headers=headers)
        except httpx.HTTPError as exc:
            if attempt < retries:
                await asyncio.sleep(0.6)
                continue
            raise HTTPFailure(None, f"{type(exc).__name__}: {exc}", url) from exc
        if resp.status_code == 429 and attempt < retries:
            await asyncio.sleep(_retry_after(resp))
            continue
        if resp.status_code >= 400:
            raise HTTPFailure(resp.status_code, f"HTTP {resp.status_code}", url)
        try:
            return resp.json()
        except ValueError as exc:
            raise HTTPFailure(resp.status_code, "response was not valid JSON", url) from exc
    raise HTTPFailure(None, "retries exhausted", url)


async def rpc_call(client: httpx.AsyncClient, method: str, params: List[Any]) -> Any:
    """Minimal Solana JSON-RPC helper. Raises HTTPFailure on transport or RPC errors."""
    url = settings.SOLANA_RPC_URL
    try:
        resp = await client.post(
            url, json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params}
        )
    except httpx.HTTPError as exc:
        raise HTTPFailure(None, f"{type(exc).__name__}: {exc}", url) from exc
    if resp.status_code >= 400:
        raise HTTPFailure(resp.status_code, f"RPC HTTP {resp.status_code}", url)
    try:
        body = resp.json()
    except ValueError as exc:
        raise HTTPFailure(resp.status_code, "RPC response was not valid JSON", url) from exc
    if isinstance(body, dict) and body.get("error"):
        msg = body["error"].get("message", "RPC error") if isinstance(body["error"], dict) else "RPC error"
        raise HTTPFailure(None, f"RPC {method}: {msg}", url)
    return body.get("result") if isinstance(body, dict) else None


# --- CoinGecko routing --------------------------------------------------------
def _cg_headers() -> Optional[Dict[str, str]]:
    key = settings.COINGECKO_API_KEY
    if not key:
        return None
    return {("x-cg-pro-api-key" if settings.coingecko_plan_is_pro else "x-cg-demo-api-key"): key}


def _cg_base() -> str:
    if settings.COINGECKO_API_KEY and settings.coingecko_plan_is_pro:
        return settings.COINGECKO_PRO_BASE
    return settings.COINGECKO_PUBLIC_BASE


def _onchain_base() -> str:
    return f"{_cg_base()}/onchain"


async def _onchain_get(
    client: httpx.AsyncClient, path: str, params: Optional[Dict[str, Any]] = None
) -> Tuple[Any, str]:
    """GET a CoinGecko on-chain path. Tries the keyed CoinGecko API first, then GeckoTerminal.

    Returns (json, via) where via is "coingecko-onchain" or "geckoterminal".
    """
    cache_key = f"oc:{path}:{json.dumps(params, sort_keys=True, default=str)}:{bool(_cg_headers())}"
    cached = _cache_get(cache_key)
    if cached is not None:
        return cached

    errors: List[HTTPFailure] = []
    headers = _cg_headers()
    if headers:
        try:
            result = (await _get_json(client, f"{_onchain_base()}{path}", params, headers), "coingecko-onchain")
            _cache_set(cache_key, result, settings.CACHE_TTL_SECONDS)
            return result
        except HTTPFailure as exc:
            log.info("CoinGecko on-chain %s failed (%s); falling back to GeckoTerminal", path, exc.status)
            errors.append(exc)
    try:
        result = (await _get_json(client, f"{settings.GECKOTERMINAL_BASE}{path}", params), "geckoterminal")
        _cache_set(cache_key, result, settings.CACHE_TTL_SECONDS)
        return result
    except HTTPFailure as exc:
        errors.append(exc)
    for exc in errors:
        if exc.status == 404:
            raise exc
    raise errors[-1]


# --------------------------------------------------------------------------- #
# Solana network telemetry: gas.rdxdata.xyz with public-RPC fallback
# --------------------------------------------------------------------------- #
def _level_from_score(x: float) -> str:
    if 0 <= x <= 1:
        x *= 100
    if x < 25:
        return "low"
    if x < 50:
        return "moderate"
    if x < 70:
        return "elevated"
    return "high"


def _level_from_text(s: str) -> Optional[str]:
    t = s.strip().lower()
    if not t:
        return None
    num = _f(t)
    if num is not None:
        return _level_from_score(num)
    if any(k in t for k in ("critical", "severe", "extreme", "high")):
        return "high"
    if "elevated" in t:
        return "elevated"
    if any(k in t for k in ("moderate", "medium", "mid")):
        return "moderate"
    if any(k in t for k in ("low", "minimal", "none", "calm")):
        return "low"
    return None


def _risk_from_any(v: Any) -> Tuple[Optional[str], Optional[float]]:
    if v is None:
        return None, None
    if isinstance(v, dict):
        score = _f(_first(v, ("score", "risk_score", "value")))
        raw = _first(v, ("level", "risk", "label", "rating", "status"))
        level = _level_from_text(str(raw)) if raw is not None else None
        if level is None and score is not None:
            level = _level_from_score(score)
        return level, score
    if isinstance(v, bool):
        return ("high" if v else "low"), None
    if isinstance(v, (int, float)):
        return _level_from_score(float(v)), float(v)
    if isinstance(v, str):
        return _level_from_text(v), _f(v)
    return None, None


def _fee_from_any(v: Any) -> Optional[float]:
    if isinstance(v, dict):
        for key in ("recommended", "p75", "high", "median", "p50", "medium", "value", "micro_lamports"):
            x = _f(_first(v, (key,)))
            if x is not None:
                return x
        for val in v.values():
            x = _f(val)
            if x is not None:
                return x
        return None
    return _f(v)


def _level_from_fee(fee: float) -> str:
    if fee >= 1_000_000:
        return "high"
    if fee >= 100_000:
        return "elevated"
    if fee >= 5_000:
        return "moderate"
    return "low"


def _fee_stats(rows: Any) -> Optional[Dict[str, Any]]:
    if not isinstance(rows, list):
        return None
    fees = sorted(int(r.get("prioritizationFee", 0) or 0) for r in rows if isinstance(r, dict))
    if not fees:
        return None
    n = len(fees)

    def pct(p: int) -> int:
        return fees[min(n - 1, max(0, math.ceil(p / 100 * n) - 1))]

    return {
        "samples": n,
        "min": fees[0],
        "median": pct(50),
        "p75": pct(75),
        "p95": pct(95),
        "max": fees[-1],
        "nonzero_ratio": round(sum(1 for f in fees if f > 0) / n, 3),
    }


def _level_from_stats(stats: Dict[str, Any]) -> str:
    p95, med, nz = stats["p95"], stats["median"], stats["nonzero_ratio"]
    if p95 >= 1_000_000 or (nz >= 0.9 and med >= 100_000):
        return "high"
    if p95 >= 100_000 or med >= 20_000:
        return "elevated"
    if p95 >= 5_000 or nz >= 0.5:
        return "moderate"
    return "low"


def _parse_gas_payload(payload: Any) -> Optional[Dict[str, Any]]:
    mev_raw = _deep_find(payload, ("mev_sandwich_risk", "sandwich_risk", "mev_risk_level", "mev_risk", "mev"))
    cong_raw = _deep_find(payload, ("congestion_level", "network_congestion", "congestion"))
    fee_raw = _deep_find(
        payload,
        (
            "recommended_priority_fee_micro_lamports",
            "priority_fee_micro_lamports",
            "recommended_priority_fee",
            "priority_fee",
            "median_priority_fee",
            "priority_fees",
        ),
    )
    mev_level, mev_score = _risk_from_any(mev_raw)
    cong_level, _ = _risk_from_any(cong_raw)
    fee = _fee_from_any(fee_raw)
    if mev_level is None and fee is None:
        return None
    basis = "feed"
    if mev_level is None:
        mev_level = cong_level or _level_from_fee(fee or 0.0)
        basis = "congestion/fee heuristic"
    return {
        "priority_fee_micro_lamports": fee,
        "mev_level": mev_level,
        "mev_score": mev_score,
        "mev_basis": basis,
        "congestion": cong_level,
    }


async def _gas_from_feed(client: httpx.AsyncClient) -> Dict[str, Any]:
    key = settings.RDX_SKYFIRE_API_KEY
    headers = {"kyapay-token": key} if key else None
    try:
        payload = await _get_json(client, settings.RDX_GAS_URL, headers=headers, retries=0)
    except HTTPFailure as exc:
        if exc.status == 402:
            raise HTTPFailure(402, "gas feed requires payment (set RDX_SKYFIRE_API_KEY)", exc.url) from exc
        raise
    parsed = _parse_gas_payload(payload)
    if parsed is None:
        raise HTTPFailure(None, "gas feed payload had no recognizable fee or MEV fields", settings.RDX_GAS_URL)
    parsed.update(source="gas.rdxdata.xyz", authenticated=bool(key), url=RDX_GAS_PAGE, scope="chain")
    return parsed


async def _gas_from_rpc(client: httpx.AsyncClient, accounts: Optional[List[str]] = None) -> Dict[str, Any]:
    rows: Any = None
    scope = "global"
    if accounts:
        try:
            rows = await rpc_call(client, "getRecentPrioritizationFees", [accounts])
            scope = "pool"
        except HTTPFailure:
            rows = None
        if rows and not any(int(r.get("prioritizationFee", 0) or 0) for r in rows if isinstance(r, dict)):
            rows = None  # quiet account: fall back to the network-wide fee market
            scope = "global"
    if not rows:
        rows = await rpc_call(client, "getRecentPrioritizationFees", [])
        scope = "global"
    stats = _fee_stats(rows)
    if stats is None:
        raise HTTPFailure(None, "RPC returned no prioritization-fee samples", settings.SOLANA_RPC_URL)
    return {
        "source": "solana-rpc",
        "authenticated": False,
        "url": RPC_FEES_DOC,
        "scope": scope,
        "priority_fee_micro_lamports": float(stats["p75"]),
        "mev_level": _level_from_stats(stats),
        "mev_score": None,
        "mev_basis": "priority-fee heuristic (p95 / median / non-zero ratio)",
        "congestion": _level_from_stats(stats),
        "fee_stats": stats,
    }


def _finish_gas(gas: Dict[str, Any]) -> Dict[str, Any]:
    fee = gas.get("priority_fee_micro_lamports")
    # A typical swap budgets ~200k compute units; fee (micro-lamports per CU) * CU / 1e6 = lamports.
    gas["est_priority_fee_sol_200k_cu"] = (fee * 200_000 / 1e6 / 1e9) if fee is not None else None
    return gas


async def fetch_solana_network_snapshot() -> Optional[Dict[str, Any]]:
    """Live Solana priority-fee / MEV snapshot. None when every source is unavailable."""
    async with http_client() as client:
        try:
            return _finish_gas(await _gas_from_feed(client))
        except (HTTPFailure, ValueError) as exc:
            log.info("gas feed unavailable (%s); using public RPC", exc)
        try:
            return _finish_gas(await _gas_from_rpc(client))
        except HTTPFailure as exc:
            log.warning("RPC fee fallback failed: %s", exc)
            return None


# --------------------------------------------------------------------------- #
# Token / pool parsing
# --------------------------------------------------------------------------- #
_INACTIVE = {"", "no", "none", "null", "false", "revoked", "disabled", "n/a", "0"}
_ACTIVE = {"yes", "true", "active", "enabled"}


def _authority_state(attrs: Dict[str, Any], key: str) -> Tuple[Optional[bool], Optional[str]]:
    """Returns (active?, authority_address). active None means "could not tell"."""
    if key not in attrs or attrs[key] is None:
        return None, None
    v = attrs[key]
    if isinstance(v, bool):
        return v, None
    s = str(v).strip()
    low = s.lower()
    if low in _INACTIVE:
        return False, None
    if low in _ACTIVE:
        return True, None
    if BASE58_RE.match(s):
        return True, s
    return None, None


async def _rpc_mint_authorities(client: httpx.AsyncClient, mint: str) -> Optional[Dict[str, Any]]:
    res = await rpc_call(client, "getAccountInfo", [mint, {"encoding": "jsonParsed", "commitment": "confirmed"}])
    value = (res or {}).get("value") if isinstance(res, dict) else None
    data = value.get("data") if isinstance(value, dict) else None
    parsed = data.get("parsed") if isinstance(data, dict) else None
    if not isinstance(parsed, dict) or parsed.get("type") != "mint":
        return None
    info = parsed.get("info") or {}
    return {
        "mint_authority": info.get("mintAuthority"),
        "freeze_authority": info.get("freezeAuthority"),
        "program": value.get("owner"),
    }


def _norm_pool(item: Dict[str, Any]) -> Dict[str, Any]:
    attrs = item.get("attributes") or {}
    rel = item.get("relationships") or {}

    def rel_id(name: str) -> Optional[str]:
        data = (rel.get(name) or {}).get("data") or {}
        rid = data.get("id")
        return rid.split("_", 1)[1] if isinstance(rid, str) and "_" in rid else rid

    vol = attrs.get("volume_usd") or {}
    tx = (attrs.get("transactions") or {}).get("h24") or {}
    chg = attrs.get("price_change_percentage") or {}
    name = attrs.get("name") or ""
    created = attrs.get("pool_created_at")
    created_dt = _parse_iso(created)
    age_min = (datetime.now(timezone.utc) - created_dt).total_seconds() / 60 if created_dt else None
    address = attrs.get("address") or rel_id("pool")
    return {
        "address": address,
        "name": name,
        "symbol": name.split(" / ")[0].strip() if name else None,
        "dex": rel_id("dex"),
        "base_token_mint": rel_id("base_token"),
        "liquidity_usd": _f(attrs.get("reserve_in_usd")),
        "volume_24h_usd": _f(vol.get("h24")),
        "fdv_usd": _f(attrs.get("fdv_usd")),
        "price_change_24h_pct": _f(chg.get("h24")),
        "buys_24h": tx.get("buys"),
        "sells_24h": tx.get("sells"),
        "created_at": created,
        "age_minutes": round(age_min, 1) if age_min is not None else None,
        "url": gt_pool_url(address) if address else None,
    }


def _parse_iso(ts: Any) -> Optional[datetime]:
    if not isinstance(ts, str) or not ts:
        return None
    try:
        dt = datetime.fromisoformat(ts.replace("Z", "+00:00"))
        return dt if dt.tzinfo else dt.replace(tzinfo=timezone.utc)
    except ValueError:
        return None


# --------------------------------------------------------------------------- #
# 1) Pre-trade analysis
# --------------------------------------------------------------------------- #
def _flag(code: str, severity: str, message: str, url: str) -> Dict[str, str]:
    return {"code": code, "severity": severity, "message": message, "source_url": url}


def _metric(key: str, label: str, value: Any, display: str, source: str, url: str, status: str = "info") -> Dict[str, Any]:
    return {"key": key, "label": label, "value": value, "display": display, "source": source, "url": url, "status": status}


async def analyze_solana_pre_trade(
    mint_address: str, trade_size_usd: float = 1000.0, include_ai_note: bool = False
) -> Dict[str, Any]:
    """Run a deterministic pre-trade risk audit for a Solana token mint."""
    mint = (mint_address or "").strip()
    if not BASE58_RE.match(mint):
        raise InvalidInput("mint_address must be a base58 Solana mint address (32-44 characters).")
    size = _f(trade_size_usd)
    if size is None or size <= 0 or size > 1_000_000_000:
        raise InvalidInput("trade_size_usd must be a positive number up to 1,000,000,000.")

    warnings: List[str] = []
    async with http_client() as client:
        gas_task = asyncio.create_task(_gas_from_feed(client))
        try:
            info_res, tok_res, pools_res = await asyncio.gather(
                _onchain_get(client, f"/networks/solana/tokens/{mint}/info"),
                _onchain_get(client, f"/networks/solana/tokens/{mint}"),
                _onchain_get(client, f"/networks/solana/tokens/{mint}/pools", {"page": 1}),
                return_exceptions=True,
            )

            if isinstance(tok_res, HTTPFailure) and tok_res.status == 404:
                raise TokenNotFound(
                    "No token or pool data for this mint on CoinGecko On-Chain / GeckoTerminal. "
                    "Check the address, or the token may be too new to be indexed."
                )
            if isinstance(pools_res, HTTPFailure) and pools_res.status != 404:
                raise UpstreamError(
                    f"Pool data is temporarily unavailable ({pools_res}). Retry shortly; no verdict was issued."
                )
            if isinstance(pools_res, BaseException) and not isinstance(pools_res, HTTPFailure):
                raise pools_res

            via_set = set()
            tok_attrs: Dict[str, Any] = {}
            info_attrs: Dict[str, Any] = {}
            if isinstance(tok_res, tuple):
                tok_attrs = ((tok_res[0] or {}).get("data") or {}).get("attributes") or {}
                via_set.add(tok_res[1])
            else:
                warnings.append(f"Token overview unavailable ({tok_res}).")
            if isinstance(info_res, tuple):
                info_attrs = ((info_res[0] or {}).get("data") or {}).get("attributes") or {}
                via_set.add(info_res[1])
            else:
                warnings.append(f"Token info (authorities, holders) unavailable ({info_res}).")

            pool_rows: List[Dict[str, Any]] = []
            if isinstance(pools_res, tuple):
                via_set.add(pools_res[1])
                pool_rows = [_norm_pool(p) for p in ((pools_res[0] or {}).get("data") or []) if isinstance(p, dict)]
            pool_rows.sort(key=lambda p: p["liquidity_usd"] or 0.0, reverse=True)
            top = pool_rows[0] if pool_rows else None
            liquidity = (top or {}).get("liquidity_usd") or 0.0

            # ---- authorities: CoinGecko first, on-chain RPC when not explicit ----
            mint_active, mint_auth_addr = _authority_state(info_attrs, "mint_authority")
            freeze_active, freeze_auth_addr = _authority_state(info_attrs, "freeze_authority")
            auth_via = "coingecko-onchain" if (mint_active is not None and freeze_active is not None) else None
            if mint_active is None or freeze_active is None:
                try:
                    rpc_info = await _rpc_mint_authorities(client, mint)
                except HTTPFailure as exc:
                    rpc_info = None
                    warnings.append(f"Mint account could not be read from Solana RPC ({exc}).")
                if rpc_info:
                    if mint_active is None:
                        mint_auth_addr = rpc_info["mint_authority"]
                        mint_active = mint_auth_addr is not None
                    if freeze_active is None:
                        freeze_auth_addr = rpc_info["freeze_authority"]
                        freeze_active = freeze_auth_addr is not None
                    auth_via = "solana-rpc"

            holders = info_attrs.get("holders") or {}
            top10 = _f((holders.get("distribution_percentage") or {}).get("top_10"))
            holder_count = holders.get("count")
            if top10 is None:
                warnings.append("Holder distribution is not available for this token.")
            honeypot = str(info_attrs.get("is_honeypot", "")).strip().lower() in _ACTIVE
            gt_score = _f(info_attrs.get("gt_score"))

            # ---- network telemetry: RDX feed, then public RPC -------------------
            gas: Optional[Dict[str, Any]] = None
            try:
                gas = await gas_task
            except (HTTPFailure, ValueError) as exc:
                warnings.append(f"gas.rdxdata.xyz unavailable ({exc}); used public Solana RPC.")
                try:
                    gas = await _gas_from_rpc(client, [top["address"]] if top and top.get("address") else None)
                except HTTPFailure as rpc_exc:
                    warnings.append(f"Solana RPC priority-fee fallback failed ({rpc_exc}).")
            if gas:
                gas = _finish_gas(gas)
        finally:
            if not gas_task.done():
                gas_task.cancel()
            elif not gas_task.cancelled():
                gas_task.exception()  # mark retrieved

    # ---- deterministic metrics -------------------------------------------------
    price_impact = round((size / max(liquidity, 1.0)) * 100, 4)
    cp_impact = round(size / (max(liquidity, 1.0) / 2 + size) * 100, 4)
    max_size_warn = liquidity * settings.IMPACT_WARN_PCT / 100

    mev_effective = None
    mev_bumped = False
    if gas:
        base = gas["mev_level"]
        mev_effective = base
        if price_impact >= settings.MEV_IMPACT_BUMP_PCT and LEVELS.index(base) < len(LEVELS) - 1:
            mev_effective = LEVELS[LEVELS.index(base) + 1]
            mev_bumped = True

    token_url = gt_token_url(mint)
    pool_url = (top or {}).get("url") or token_url
    coin_id = tok_attrs.get("coingecko_coin_id") or info_attrs.get("coingecko_coin_id")
    trusted = mint in settings.issuer_controlled_mints

    # ---- red flags ---------------------------------------------------------------
    flags: List[Dict[str, str]] = []
    if top is None or liquidity < settings.MIN_POOL_LIQUIDITY_USD:
        flags.append(_flag("NO_LIQUID_POOL", "critical",
                           f"Best pool liquidity is {fmt_usd(liquidity)}, below the {fmt_usd(settings.MIN_POOL_LIQUIDITY_USD)} floor.",
                           pool_url))
    if mint_active:
        sev = "info" if trusted else "critical"
        who = f" ({mint_auth_addr})" if mint_auth_addr else ""
        flags.append(_flag("MINT_AUTHORITY_ACTIVE", sev,
                           "Mint authority is active" + who + (": issuer-controlled by design." if trusted
                                                                 else ": new supply can be minted at will."),
                           token_url))
    if freeze_active:
        sev = "info" if trusted else "critical"
        who = f" ({freeze_auth_addr})" if freeze_auth_addr else ""
        flags.append(_flag("FREEZE_AUTHORITY_ACTIVE", sev,
                           "Freeze authority is active" + who + (": issuer-controlled by design." if trusted
                                                                   else ": token accounts can be frozen."),
                           token_url))
    if mint_active is None or freeze_active is None:
        flags.append(_flag("AUTHORITY_UNVERIFIED", "warning",
                           "Mint/freeze authority state could not be verified from CoinGecko or Solana RPC.", token_url))
    if honeypot:
        flags.append(_flag("HONEYPOT_FLAGGED", "critical", "CoinGecko On-Chain marks this token as a honeypot.", token_url))
    if top is not None and price_impact >= settings.IMPACT_WARN_PCT:
        crit = price_impact >= settings.IMPACT_BLOCK_PCT
        flags.append(_flag("HIGH_SLIPPAGE_IMPACT", "critical" if crit else "warning",
                           f"Estimated price impact {fmt_pct(price_impact)} for {fmt_usd(size)} against {fmt_usd(liquidity)} pool liquidity.",
                           pool_url))
    if top10 is not None and top10 >= settings.WHALE_TOP10_WARN_PCT:
        crit = top10 >= settings.WHALE_TOP10_BLOCK_PCT
        flags.append(_flag("WHALE_CONCENTRATION", "critical" if crit else "warning",
                           f"Top 10 holders control {top10:.1f}% of supply.", token_url))
    if gas and mev_effective in ("elevated", "high"):
        extra = " (raised one step: this trade is large relative to pool depth)" if mev_bumped else ""
        flags.append(_flag("ELEVATED_MEV_RISK", "warning",
                           f"Effective MEV sandwich risk is {mev_effective}{extra}; network level is {gas['mev_level']}.",
                           gas.get("url") or RDX_GAS_PAGE))

    criticals = [f for f in flags if f["severity"] == "critical"]
    cautions = [f for f in flags if f["severity"] == "warning"]
    suggested: Optional[float] = None
    if criticals:
        verdict = "BLOCK_HIGH_RISK"
        reason = "Critical: " + ", ".join(f["code"] for f in criticals) + "."
    elif cautions:
        verdict = "REDUCE_SIZE"
        reason = "Caution: " + ", ".join(f["code"] for f in cautions) + "."
        suggested = size
        if any(f["code"] == "HIGH_SLIPPAGE_IMPACT" for f in cautions):
            suggested = min(suggested, max_size_warn)
        if any(f["code"] != "HIGH_SLIPPAGE_IMPACT" for f in cautions):
            suggested *= 0.5
        suggested = round(max(suggested, 0.0), 2)
    else:
        verdict = "EXECUTE_SAFE"
        reason = "No blocking or sizing flags at this trade size."

    # ---- metrics table with per-metric attribution ---------------------------------
    src_chain = "CoinGecko On-Chain API" if "coingecko-onchain" in via_set else "GeckoTerminal API"

    def st(code: str) -> str:
        for f in flags:
            if f["code"] == code:
                return {"critical": "critical", "warning": "warn"}.get(f["severity"], "info")
        return "ok"

    def auth_display(active: Optional[bool], addr: Optional[str]) -> str:
        if active is None:
            return "Unverified"
        return ("Active" + (f" ({addr[:4]}…{addr[-4:]})" if addr else "")) if active else "Revoked"

    top10_status = st("WHALE_CONCENTRATION") if top10 is not None else "info"
    metrics: List[Dict[str, Any]] = [
        _metric("trade_size_usd", "Intended trade size", size, fmt_usd(size), src_chain, pool_url),
        _metric("price_impact_pct", "Est. price impact (size ÷ pool liquidity)", price_impact, fmt_pct(price_impact),
                src_chain, pool_url, st("HIGH_SLIPPAGE_IMPACT")),
        _metric("cp_impact_pct", "Constant-product impact (50/50 pool)", cp_impact, fmt_pct(cp_impact), src_chain, pool_url),
        _metric("pool_liquidity_usd", "Top pool liquidity", liquidity, fmt_usd(liquidity), src_chain, pool_url, st("NO_LIQUID_POOL")),
        _metric("volume_24h_usd", "Top pool 24h volume", (top or {}).get("volume_24h_usd"),
                fmt_usd((top or {}).get("volume_24h_usd")), src_chain, pool_url),
        _metric("fdv_usd", "Fully diluted valuation",
                _f(tok_attrs.get("fdv_usd")) or (top or {}).get("fdv_usd"),
                fmt_usd(_f(tok_attrs.get("fdv_usd")) or (top or {}).get("fdv_usd")), src_chain, token_url),
        _metric("mint_authority", "Mint authority", mint_active, auth_display(mint_active, mint_auth_addr),
                "Solana RPC" if auth_via == "solana-rpc" else src_chain,
                solscan_token_url(mint) if auth_via == "solana-rpc" else token_url,
                "info" if trusted and mint_active else ("critical" if mint_active else ("warn" if mint_active is None else "ok"))),
        _metric("freeze_authority", "Freeze authority", freeze_active, auth_display(freeze_active, freeze_auth_addr),
                "Solana RPC" if auth_via == "solana-rpc" else src_chain,
                solscan_token_url(mint) if auth_via == "solana-rpc" else token_url,
                "info" if trusted and freeze_active else ("critical" if freeze_active else ("warn" if freeze_active is None else "ok"))),
        _metric("top10_holders_pct", "Top 10 holder concentration", top10,
                f"{top10:.1f}%" if top10 is not None else "n/a", src_chain, token_url, top10_status),
        _metric("holder_count", "Holder count", holder_count,
                f"{int(holder_count):,}" if isinstance(holder_count, (int, float)) else "n/a", src_chain, token_url),
        _metric("gt_score", "GeckoTerminal score", gt_score,
                f"{gt_score:.0f}/100" if gt_score is not None else "n/a", src_chain, token_url),
    ]
    if gas:
        fee = gas.get("priority_fee_micro_lamports")
        metrics.append(_metric(
            "priority_fee", "Priority fee (micro-lamports/CU)", fee,
            f"{fee:,.0f}" if fee is not None else "n/a", gas["source"], gas.get("url") or RDX_GAS_PAGE))
        metrics.append(_metric(
            "mev_risk", "MEV sandwich risk (effective)", mev_effective,
            mev_effective.capitalize() + (" (network " + gas["mev_level"] + ")" if mev_bumped else ""),
            gas["source"], gas.get("url") or RDX_GAS_PAGE, st("ELEVATED_MEV_RISK")))
    else:
        metrics.append(_metric("priority_fee", "Priority fee / MEV risk", None, "unavailable",
                               "Solana RPC", RPC_FEES_DOC, "warn"))

    result: Dict[str, Any] = {
        "mint": mint,
        "generated_at": now_iso(),
        "trade_size_usd": size,
        "verdict": verdict,
        "verdict_reason": reason,
        "suggested_trade_size_usd": suggested,
        "max_size_at_warn_impact_usd": round(max_size_warn, 2),
        "price_impact_pct": price_impact,
        "constant_product_impact_pct": cp_impact,
        "token": {
            "name": tok_attrs.get("name") or info_attrs.get("name"),
            "symbol": tok_attrs.get("symbol") or info_attrs.get("symbol") or (top or {}).get("symbol"),
            "image_url": tok_attrs.get("image_url") or info_attrs.get("image_url"),
            "price_usd": _f(tok_attrs.get("price_usd")),
            "coingecko_coin_id": coin_id,
            "coingecko_url": cg_coin_url(coin_id) if coin_id else None,
            "geckoterminal_url": token_url,
        },
        "pool": top,
        "pool_count": len(pool_rows),
        "authorities": {
            "mint_authority_active": mint_active,
            "freeze_authority_active": freeze_active,
            "issuer_controlled": trusted,
            "verified_via": auth_via,
        },
        "holders": {"top10_pct": top10, "count": holder_count},
        "network": (
            {**gas, "mev_level_effective": mev_effective, "mev_raised_for_trade_size": mev_bumped} if gas else None
        ),
        "red_flags": flags,
        "metrics": metrics,
        "warnings": warnings,
        "data_sources": {
            "onchain": sorted(via_set),
            "authorities": auth_via,
            "network": gas["source"] if gas else None,
        },
        "attribution": {"label": "Data by CoinGecko API / GeckoTerminal", "url": CG_API_URL},
        "ai_note": None,
    }
    if include_ai_note:
        result["ai_note"] = await generate_desk_note("pre_trade", compact_audit(result))
    return result


def compact_audit(r: Dict[str, Any]) -> Dict[str, Any]:
    """Small, LLM- and Telegram-friendly view of an audit."""
    pool = r.get("pool") or {}
    net = r.get("network") or {}
    return {
        "symbol": (r.get("token") or {}).get("symbol"),
        "mint": r.get("mint"),
        "verdict": r.get("verdict"),
        "trade_size_usd": r.get("trade_size_usd"),
        "price_impact_pct": r.get("price_impact_pct"),
        "pool_liquidity_usd": pool.get("liquidity_usd"),
        "volume_24h_usd": pool.get("volume_24h_usd"),
        "top10_holders_pct": (r.get("holders") or {}).get("top10_pct"),
        "mint_authority_active": (r.get("authorities") or {}).get("mint_authority_active"),
        "freeze_authority_active": (r.get("authorities") or {}).get("freeze_authority_active"),
        "flags": [f["code"] for f in r.get("red_flags", []) if f["severity"] != "info"],
        "priority_fee_micro_lamports": net.get("priority_fee_micro_lamports"),
        "mev_level": net.get("mev_level_effective"),
        "suggested_trade_size_usd": r.get("suggested_trade_size_usd"),
    }


# --------------------------------------------------------------------------- #
# 2) Tokenized stocks / RWA terminal
# --------------------------------------------------------------------------- #
_ALIASES = {
    "symbol": ("symbol", "ticker"),
    "name": ("name", "token_name", "asset_name"),
    "id": ("coingecko_id", "token_id", "id", "slug"),
    "price": ("price_usd", "price", "market_price", "onchain_price", "last_price"),
    "nav": ("nav_price", "nav", "nav_usd", "underlying_price", "underlying_price_usd", "reference_price", "fair_value"),
    "premium": ("premium_pct", "premium_percent", "premium_discount_pct", "nav_premium_pct", "premium_to_nav_pct", "premium"),
    "liquidity": ("liquidity_usd", "pool_liquidity_usd", "total_liquidity_usd", "tvl_usd", "liquidity", "tvl"),
    "volume": ("volume_24h_usd", "volume_usd_24h", "volume_24h", "volume"),
    "spread": ("bid_ask_spread_pct", "spread_pct", "spread"),
    "mint": ("solana_mint", "mint", "mint_address", "contract_address", "address"),
}


def _pick(d: Dict[str, Any], field: str) -> Any:
    return _first(d, _ALIASES[field])


def _norm_symbol(sym: Optional[str]) -> str:
    """TSLAx / TSLAon -> TSLA so xStocks / Ondo wrappers match the underlying ticker."""
    s = (sym or "").strip()
    if len(s) > 2 and s.endswith("x") and s[:-1].isupper():
        s = s[:-1]
    elif len(s) > 3 and s.endswith("on") and s[:-2].isupper():
        s = s[:-2]
    return s.upper()


def _extract_items(data: Any) -> List[Dict[str, Any]]:
    if isinstance(data, list):
        return [x for x in data if isinstance(x, dict)]
    if isinstance(data, dict):
        for key in ("tokens", "assets", "items", "results", "analytics", "rwa", "data"):
            v = data.get(key)
            if isinstance(v, list):
                return [x for x in v if isinstance(x, dict)]
            if isinstance(v, dict):
                nested = _extract_items(v)
                if nested:
                    return nested
    return []


async def _fetch_rdx_rwa(client: httpx.AsyncClient) -> Tuple[List[Dict[str, Any]], Optional[str]]:
    key = settings.RDX_SKYFIRE_API_KEY
    headers = {"kyapay-token": key} if key else None
    try:
        data = await _get_json(client, settings.RDX_RWA_URL, headers=headers, retries=0)
    except HTTPFailure as exc:
        if exc.status == 402:
            return [], "rwa.rdxdata.xyz requires payment: set RDX_SKYFIRE_API_KEY"
        return [], f"rwa.rdxdata.xyz unavailable ({exc})"
    items = _extract_items(data)
    return items, None if items else "rwa.rdxdata.xyz returned no assets"


async def _category_markets(client: httpx.AsyncClient, category: str, per_page: int) -> List[Dict[str, Any]]:
    data = await _get_json(
        client,
        f"{_cg_base()}/coins/markets",
        params={"vs_currency": "usd", "category": category, "order": "market_cap_desc",
                "per_page": per_page, "page": 1, "price_change_percentage": "24h"},
        headers=_cg_headers(),
    )
    return [x for x in data if isinstance(x, dict)] if isinstance(data, list) else []


async def _stock_markets(client: httpx.AsyncClient, per_page: int) -> Tuple[List[Dict[str, Any]], Optional[str], List[str]]:
    notes: List[str] = []
    for cat in _csv(settings.TOKENIZED_STOCK_CATEGORIES):
        try:
            rows = await _category_markets(client, cat, per_page)
        except HTTPFailure as exc:
            notes.append(f"{cat}: {exc}")
            continue
        if rows:
            return rows, cat, notes
        notes.append(f"{cat}: empty")
    try:  # discover the category id from CoinGecko's own category list
        cats = await _get_json(client, f"{_cg_base()}/coins/categories/list", headers=_cg_headers())
        ids = [c.get("category_id") for c in cats if isinstance(c, dict)
               and re.search(r"tokeni[sz]ed.?stock|xstock", f"{c.get('category_id', '')} {c.get('name', '')}", re.I)]
        for cat in [i for i in ids if i][:3]:
            rows = await _category_markets(client, cat, per_page)
            if rows:
                return rows, cat, notes
    except HTTPFailure as exc:
        notes.append(f"category discovery: {exc}")
    return [], None, notes


async def _ticker_spread(client: httpx.AsyncClient, coin_id: str, sem: asyncio.Semaphore) -> Optional[float]:
    async with sem:
        try:
            data = await _get_json(client, f"{_cg_base()}/coins/{coin_id}/tickers",
                                   params={"order": "volume_desc"}, headers=_cg_headers())
        except HTTPFailure:
            return None
    pairs = []
    for t in (data.get("tickers") or [])[:8] if isinstance(data, dict) else []:
        spread = _f(t.get("bid_ask_spread_percentage"))
        vol = _f((t.get("converted_volume") or {}).get("usd"), 0.0) or 0.0
        if spread is not None:
            pairs.append((spread, vol))
    if not pairs:
        return None
    total = sum(v for _, v in pairs)
    value = sum(s * v for s, v in pairs) / total if total > 0 else min(s for s, _ in pairs)
    return round(value, 3)


def _liquidity_tier(x: Optional[float]) -> str:
    if x is None:
        return "unknown"
    return "deep" if x >= 1_000_000 else "ok" if x >= 100_000 else "thin"


async def fetch_tokenized_stocks_terminal() -> Dict[str, Any]:
    """CoinGecko tokenized-stock / RWA markets fused with the RDX RWA analytics feed."""
    cached = _cache_get("stocks-terminal")
    if cached is not None:
        return cached

    async with http_client() as client:
        stock_task = _stock_markets(client, settings.STOCK_ROWS)
        rwa_task = _category_markets(client, _csv(settings.RWA_CATEGORIES)[0], settings.RWA_ROWS)
        rdx_task = _fetch_rdx_rwa(client)
        stock_res, rwa_res, rdx_res = await asyncio.gather(stock_task, rwa_task, rdx_task, return_exceptions=True)

        notes: List[str] = []
        stock_rows: List[Dict[str, Any]] = []
        stock_cat: Optional[str] = None
        if isinstance(stock_res, tuple):
            stock_rows, stock_cat, n = stock_res
            notes += n
        else:
            notes.append(f"tokenized stocks: {stock_res}")
        rwa_rows: List[Dict[str, Any]] = rwa_res if isinstance(rwa_res, list) else []
        if not isinstance(rwa_res, list):
            notes.append(f"RWA markets: {rwa_res}")
        rdx_items: List[Dict[str, Any]] = []
        rdx_error: Optional[str] = None
        if isinstance(rdx_res, tuple):
            rdx_items, rdx_error = rdx_res
        else:
            rdx_error = f"rwa.rdxdata.xyz: {rdx_res}"

        if not stock_rows and not rwa_rows and not rdx_items:
            raise UpstreamError("Neither CoinGecko markets nor the RDX RWA feed returned data. " + "; ".join(notes + ([rdx_error] if rdx_error else [])))

        # spread lookups for the first N tokenized stocks (CoinGecko tickers)
        sem = asyncio.Semaphore(3)
        lookups = stock_rows[: settings.STOCK_SPREAD_LOOKUPS]
        spreads = await asyncio.gather(*[_ticker_spread(client, r.get("id", ""), sem) for r in lookups]) if lookups else []
        spread_by_id = {r.get("id"): s for r, s in zip(lookups, spreads)}

    # index the RDX feed for joining
    rdx_index: Dict[str, Dict[str, Any]] = {}
    for item in rdx_items:
        for key in (str(_pick(item, "id") or "").lower(), _norm_symbol(str(_pick(item, "symbol") or "")),
                    str(_pick(item, "name") or "").lower()):
            if key:
                rdx_index.setdefault(key, item)
    used: set = set()

    def build_row(cg: Optional[Dict[str, Any]], rdx: Optional[Dict[str, Any]], category: str) -> Dict[str, Any]:
        price = _f((cg or {}).get("current_price")) or _f(_pick(rdx or {}, "price"))
        nav = _f(_pick(rdx or {}, "nav"))
        premium = None
        if price and nav and nav > 0:
            premium = round((price / nav - 1) * 100, 3)
        elif rdx is not None:
            premium = _f(_pick(rdx, "premium"))
        volume = _f((cg or {}).get("total_volume")) or _f(_pick(rdx or {}, "volume"))
        rdx_liq = _f(_pick(rdx or {}, "liquidity"))
        high, low = _f((cg or {}).get("high_24h")), _f((cg or {}).get("low_24h"))
        rng = round((high - low) / low * 100, 3) if high and low and low > 0 else None
        spread = spread_by_id.get((cg or {}).get("id"))
        if spread is None:
            spread = _f(_pick(rdx or {}, "spread"))
        mint_raw = str(_pick(rdx or {}, "mint") or "")
        liq_basis = rdx_liq if rdx_liq is not None else volume
        alerts: List[str] = []
        if premium is not None:
            if abs(premium) >= settings.NAV_ALERT_PCT:
                alerts.append("NAV_DISLOCATION")
            elif abs(premium) >= settings.NAV_WATCH_PCT:
                alerts.append("NAV_WATCH")
        if spread is not None and spread >= settings.WIDE_SPREAD_PCT:
            alerts.append("WIDE_SPREAD")
        if _liquidity_tier(liq_basis) == "thin":
            alerts.append("THIN_LIQUIDITY")
        cid = (cg or {}).get("id") or _pick(rdx or {}, "id")
        return {
            "id": cid,
            "symbol": ((cg or {}).get("symbol") or _pick(rdx or {}, "symbol") or "").upper() or None,
            "name": (cg or {}).get("name") or _pick(rdx or {}, "name"),
            "image": (cg or {}).get("image"),
            "category": category,
            "price_usd": price,
            "nav_price_usd": nav,
            "nav_premium_pct": premium,
            "change_24h_pct": _f((cg or {}).get("price_change_percentage_24h")),
            "range_24h_pct": rng,
            "bid_ask_spread_pct": spread,
            "volume_24h_usd": volume,
            "market_cap_usd": _f((cg or {}).get("market_cap")),
            "rdx_liquidity_usd": rdx_liq,
            "liquidity_tier": _liquidity_tier(liq_basis),
            "alerts": alerts,
            "solana_mint": mint_raw if BASE58_RE.match(mint_raw) else None,
            "in_coingecko": cg is not None,
            "in_rdx_feed": rdx is not None,
            "coingecko_url": cg_coin_url(cid) if cg and cid else None,
        }

    def match(cg: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        for key in (str(cg.get("id") or "").lower(), _norm_symbol(cg.get("symbol")), str(cg.get("name") or "").lower()):
            if key and key in rdx_index:
                used.add(id(rdx_index[key]))
                return rdx_index[key]
        return None

    rows: List[Dict[str, Any]] = [build_row(c, match(c), "tokenized-stock") for c in stock_rows]
    rows += [build_row(c, match(c), "rwa") for c in rwa_rows if c.get("id") not in {r["id"] for r in rows}]
    seen_rdx = set()
    for item in rdx_items:
        if id(item) in used or id(item) in seen_rdx:
            continue
        seen_rdx.add(id(item))
        rows.append(build_row(None, item, "rwa"))

    summary = {
        "assets": len(rows),
        "with_nav": sum(1 for r in rows if r["nav_premium_pct"] is not None),
        "nav_dislocations": sum(1 for r in rows if "NAV_DISLOCATION" in r["alerts"]),
        "nav_watch": sum(1 for r in rows if "NAV_WATCH" in r["alerts"]),
        "wide_spreads": sum(1 for r in rows if "WIDE_SPREAD" in r["alerts"]),
        "thin_liquidity": sum(1 for r in rows if "THIN_LIQUIDITY" in r["alerts"]),
    }
    result = {
        "generated_at": now_iso(),
        "rows": rows,
        "summary": summary,
        "thresholds": {"nav_watch_pct": settings.NAV_WATCH_PCT, "nav_alert_pct": settings.NAV_ALERT_PCT,
                       "wide_spread_pct": settings.WIDE_SPREAD_PCT},
        "sources": {
            "coingecko": {"ok": bool(stock_rows or rwa_rows), "stock_category": stock_cat,
                          "rwa_category": _csv(settings.RWA_CATEGORIES)[0], "notes": notes},
            "rdx_rwa": {"ok": bool(rdx_items), "error": rdx_error, "url": RDX_RWA_PAGE,
                        "authenticated": bool(settings.RDX_SKYFIRE_API_KEY)},
        },
        "attribution": {"label": "Market data by CoinGecko API", "url": CG_API_URL},
    }
    _cache_set("stocks-terminal", result, 60)
    return result


# --------------------------------------------------------------------------- #
# 3) New-pool scanner
# --------------------------------------------------------------------------- #
async def scout_new_solana_pools(min_liquidity_usd: Optional[float] = None, limit: int = 20) -> Dict[str, Any]:
    """Newly created Solana pools above a liquidity floor (default $5,000)."""
    min_liq = settings.NEW_POOL_MIN_LIQUIDITY_USD if min_liquidity_usd is None else float(min_liquidity_usd)
    cache_key = f"pools:{min_liq}:{limit}"
    cached = _cache_get(cache_key)
    if cached is not None:
        return cached

    def keep(p: Dict[str, Any]) -> bool:
        if (p["liquidity_usd"] or 0) <= min_liq:
            return False
        age = p["age_minutes"]
        return age is None or age <= settings.NEW_POOL_MAX_AGE_HOURS * 60

    pools: List[Dict[str, Any]] = []
    source = None
    errors: List[str] = []
    async with http_client() as client:
        headers = _cg_headers()
        if headers:  # megafilter is a keyed CoinGecko endpoint; ignore failures and fall back
            try:
                data = await _get_json(
                    client, f"{_onchain_base()}/pools/megafilter",
                    params={"networks": "solana", "sort": "pool_created_at_desc",
                            "reserve_in_usd_min": int(min_liq), "page": 1},
                    headers=headers, retries=0)
                pools = [p for p in (_norm_pool(x) for x in (data.get("data") or []) if isinstance(x, dict)) if keep(p)]
                source = "coingecko-megafilter" if pools else None
            except (HTTPFailure, AttributeError) as exc:
                errors.append(f"megafilter: {exc}")
        if not pools:
            results = await asyncio.gather(
                *[_onchain_get(client, "/networks/solana/new_pools", {"page": p}) for p in (1, 2, 3)],
                return_exceptions=True)
            for res in results:
                if isinstance(res, tuple):
                    source = "coingecko-new_pools" if res[1] == "coingecko-onchain" else "geckoterminal-new_pools"
                    pools += [p for p in (_norm_pool(x) for x in ((res[0] or {}).get("data") or []) if isinstance(x, dict)) if keep(p)]
                else:
                    errors.append(f"new_pools: {res}")
            if source is None:
                raise UpstreamError("New-pool data is temporarily unavailable. " + "; ".join(errors))

    unique = {p["address"]: p for p in pools if p["address"]}
    ordered = sorted(unique.values(), key=lambda p: p["created_at"] or "", reverse=True)[:limit]
    result = {
        "generated_at": now_iso(),
        "min_liquidity_usd": min_liq,
        "max_age_hours": settings.NEW_POOL_MAX_AGE_HOURS,
        "count": len(ordered),
        "pools": ordered,
        "source": source,
        "notes": errors,
        "attribution": {"label": "Pool data by CoinGecko API / GeckoTerminal", "url": CG_API_URL},
    }
    _cache_set(cache_key, result, 60)
    return result


# --------------------------------------------------------------------------- #
# Optional LLM desk note (explains numbers; never changes a verdict)
# --------------------------------------------------------------------------- #
def _ai_providers() -> List[Tuple[str, str, str, str]]:
    out: List[Tuple[str, str, str, str]] = []
    if settings.NVIDIA_API_KEY:
        for model in dict.fromkeys([settings.NVIDIA_MODEL, settings.NVIDIA_FALLBACK_MODEL]):
            if model:
                out.append(("nvidia", settings.NVIDIA_BASE_URL, settings.NVIDIA_API_KEY, model))
    if settings.OPENROUTER_API_KEY:
        out.append(("openrouter", settings.OPENROUTER_BASE_URL, settings.OPENROUTER_API_KEY, settings.OPENROUTER_MODEL))
    return out


_NOTE_PROMPTS = {
    "pre_trade": "Write a 2-3 sentence desk note for a Solana trader about this pre-trade audit.",
    "daily_brief": "Write a 3-4 sentence market-risk summary for a Solana trader's morning brief.",
}


async def generate_desk_note(kind: str, payload: Dict[str, Any]) -> Optional[str]:
    providers = _ai_providers()
    if not providers:
        return None
    try:
        from openai import AsyncOpenAI
    except ImportError:  # pragma: no cover
        log.warning("openai package missing; skipping desk note")
        return None
    system = (
        "You are a risk analyst on a Solana trading desk. "
        + _NOTE_PROMPTS.get(kind, _NOTE_PROMPTS["pre_trade"])
        + " Use only the numbers in the JSON. Never contradict or change the verdict, and never "
        "invent data. Plain prose, no markdown, no emojis, no investment advice."
    )
    user = json.dumps(payload, default=str)[:6000]
    for name, base_url, key, model in providers:
        try:
            ai = AsyncOpenAI(api_key=key, base_url=base_url, timeout=settings.AI_TIMEOUT_SECONDS, max_retries=0)
            resp = await ai.chat.completions.create(
                model=model, temperature=0.2, max_tokens=400,
                messages=[{"role": "system", "content": system}, {"role": "user", "content": user}],
            )
            text = (resp.choices[0].message.content or "").strip()
            text = re.sub(r"<think>.*?</think>", "", text, flags=re.S).strip()
            if text:
                return text
        except Exception as exc:  # noqa: BLE001 - any provider failure just moves to the next one
            log.warning("desk note via %s/%s failed: %s", name, model, exc)
    return None
