"""Optional Solana SPL-USDC pay-per-audit verification (x402-style receipt flow).

Flow
----
1. A client calls ``GET /api/pre-trade``. With ``REQUIRE_PAYMENT=true`` and no receipt the API
   answers ``402`` with an x402-style body that names the asset, amount and ``payTo`` wallet.
2. The client sends ``AUDIT_PRICE_USDC`` of Solana USDC to ``SOLANA_MERCHANT_WALLET`` and retries
   with the transaction signature in the ``X-Payment-Signature`` header.
3. The server calls RPC ``getTransaction`` (jsonParsed) and checks that the transaction succeeded,
   is recent, and increased the merchant's USDC token balance by at least the price.

Each signature buys exactly one audit. Redemptions are tracked in process memory, which is fine for
a single instance; use a shared store (Redis / KV) if you run several serverless instances.
"""
from __future__ import annotations

import re
import time
from typing import Any, Dict, Optional
from urllib.parse import quote, urlencode

from config import USDC_MINT, settings
from market_engine import HTTPFailure, http_client, rpc_call

USDC_DECIMALS = 6
SIGNATURE_RE = re.compile(r"^[1-9A-HJ-NP-Za-km-z]{64,90}$")
_REDEEMED: Dict[str, float] = {}


def price_atomic() -> int:
    return int(round(settings.AUDIT_PRICE_USDC * 10**USDC_DECIMALS))


def solana_pay_url() -> Optional[str]:
    wallet = settings.SOLANA_MERCHANT_WALLET
    if not wallet:
        return None
    query = urlencode(
        {
            "amount": f"{settings.AUDIT_PRICE_USDC:g}",
            "spl-token": USDC_MINT,
            "label": "RDX Solana Trade Guard",
            "message": "Pre-trade audit",
        },
        quote_via=quote,
    )
    return f"solana:{wallet}?{query}"


def payment_requirements(resource: str) -> Dict[str, Any]:
    return {
        "x402Version": 1,
        "error": "payment_required",
        "accepts": [
            {
                "scheme": "exact",
                "network": "solana",
                "asset": USDC_MINT,
                "payTo": settings.SOLANA_MERCHANT_WALLET or None,
                "maxAmountRequired": str(price_atomic()),
                "resource": resource,
                "description": f"RDX pre-trade audit, {settings.AUDIT_PRICE_USDC:g} USDC",
                "mimeType": "application/json",
                "extra": {
                    "decimals": USDC_DECIMALS,
                    "receiptHeader": "X-Payment-Signature",
                    "verification": "solana getTransaction (jsonParsed)",
                    "solanaPay": solana_pay_url(),
                },
            }
        ],
    }


def is_redeemed(signature: str) -> bool:
    return signature in _REDEEMED


def redeem(signature: str) -> None:
    _REDEEMED[signature] = time.time()
    if len(_REDEEMED) > 5000:
        cutoff = time.time() - 2 * settings.PAYMENT_MAX_AGE_SECONDS
        for sig in [s for s, ts in _REDEEMED.items() if ts < cutoff]:
            _REDEEMED.pop(sig, None)


async def verify_usdc_payment(signature: str) -> Dict[str, Any]:
    """Verify a Solana USDC payment to the merchant wallet. Never raises on bad input."""
    signature = (signature or "").strip()
    base: Dict[str, Any] = {
        "verified": False,
        "signature": signature,
        "asset": "USDC",
        "expected_amount_usdc": settings.AUDIT_PRICE_USDC,
        "received_usdc": None,
        "reason": None,
        "explorer_url": f"https://solscan.io/tx/{signature}" if signature else None,
    }
    merchant = settings.SOLANA_MERCHANT_WALLET
    if not merchant:
        return {**base, "reason": "SOLANA_MERCHANT_WALLET is not configured on the server."}
    if not SIGNATURE_RE.match(signature):
        return {**base, "reason": "That does not look like a Solana transaction signature (base58, 64-90 chars)."}
    if is_redeemed(signature):
        return {**base, "reason": "This signature was already used for an audit."}

    async with http_client() as client:
        try:
            tx = await rpc_call(
                client,
                "getTransaction",
                [signature, {"encoding": "jsonParsed", "commitment": "confirmed", "maxSupportedTransactionVersion": 0}],
            )
        except HTTPFailure as exc:
            return {**base, "reason": f"Solana RPC error: {exc}. Retry in a few seconds."}

    if not isinstance(tx, dict):
        return {**base, "reason": "Transaction not found yet. Wait for confirmation and try again."}
    meta = tx.get("meta") or {}
    if meta.get("err") is not None:
        return {**base, "reason": "The transaction failed on-chain."}

    block_time = tx.get("blockTime")
    if block_time and time.time() - float(block_time) > settings.PAYMENT_MAX_AGE_SECONDS:
        return {**base, "reason": f"Transaction is older than {settings.PAYMENT_MAX_AGE_SECONDS // 60} minutes; send a fresh payment."}

    def balances(key: str) -> Dict[int, int]:
        out: Dict[int, int] = {}
        for b in meta.get(key) or []:
            if b.get("mint") == USDC_MINT and b.get("owner") == merchant:
                try:
                    out[int(b["accountIndex"])] = int((b.get("uiTokenAmount") or {}).get("amount", 0))
                except (KeyError, TypeError, ValueError):
                    continue
        return out

    pre, post = balances("preTokenBalances"), balances("postTokenBalances")
    received = sum(amount - pre.get(idx, 0) for idx, amount in post.items())
    base["received_usdc"] = received / 10**USDC_DECIMALS
    if received < price_atomic():
        return {**base, "reason": f"Merchant USDC balance rose by {received / 10**USDC_DECIMALS:.6f}; {settings.AUDIT_PRICE_USDC:g} required."}

    keys = ((tx.get("transaction") or {}).get("message") or {}).get("accountKeys") or []
    payer = None
    if keys:
        first = keys[0]
        payer = first.get("pubkey") if isinstance(first, dict) else first
    return {
        **base,
        "verified": True,
        "reason": "Payment confirmed on-chain.",
        "payer": payer,
        "slot": tx.get("slot"),
        "block_time": block_time,
    }
