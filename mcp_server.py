"""MCP server so trading bots and agents can call the guard directly.

    python mcp_server.py                                  # stdio (Claude Desktop, Cursor, agent frameworks)
    python mcp_server.py --transport streamable-http      # HTTP on 127.0.0.1:8765
"""
from __future__ import annotations

import argparse
from typing import Any, Dict

from mcp.server.fastmcp import FastMCP

import market_engine as engine

mcp = FastMCP("rdx-solana-trade-guard")


@mcp.tool()
async def check_solana_pre_trade_risk(mint_address: str, trade_size_usd: float = 1000.0) -> Dict[str, Any]:
    """Audit a Solana token before swapping it.

    Returns a deterministic verdict (EXECUTE_SAFE, REDUCE_SIZE or BLOCK_HIGH_RISK) with estimated
    price impact for trade_size_usd, mint/freeze authority state, top-10 holder concentration,
    live Solana priority fees and MEV sandwich risk, red flags, and CoinGecko / GeckoTerminal
    source links for every metric.

    Args:
        mint_address: Base58 SPL token mint address.
        trade_size_usd: Intended swap size in USD (default 1000).
    """
    try:
        return await engine.analyze_solana_pre_trade(mint_address, trade_size_usd)
    except engine.EngineError as exc:
        return {"error": exc.code, "message": str(exc), "verdict": None}


@mcp.tool()
async def get_tokenized_stocks_spreads() -> Dict[str, Any]:
    """Compare tokenized stocks and RWAs: liquidity tier, 24h volume, bid/ask spread, and
    on-chain price premium or discount to underlying NAV, with alerts for dislocations."""
    try:
        return await engine.fetch_tokenized_stocks_terminal()
    except engine.EngineError as exc:
        return {"error": exc.code, "message": str(exc)}


def main() -> None:
    parser = argparse.ArgumentParser(description="RDX Solana Trade Guard MCP server")
    parser.add_argument("--transport", choices=["stdio", "sse", "streamable-http"], default="stdio")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8765)
    args = parser.parse_args()
    if args.transport != "stdio":
        mcp.settings.host = args.host
        mcp.settings.port = args.port
    mcp.run(transport=args.transport)


if __name__ == "__main__":
    main()
