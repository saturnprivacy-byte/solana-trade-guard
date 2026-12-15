# RDX Solana Pre-Trade & Tokenized Stocks Guard

**Hackathon:** Long Tail: A CoinGecko API Hackathon on Solana  **Track:** Trading & Financial Markets

A risk check that runs **before** a swap executes. Paste a Solana token mint and a trade size and get a deterministic verdict, `EXECUTE_SAFE`, `REDUCE_SIZE` or `BLOCK_HIGH_RISK`, with the numbers behind it and a CoinGecko / GeckoTerminal link for every metric. The same engine powers a dark-mode web terminal, a REST API, an MCP server for trading bots, and a daily Telegram brief.

> Market data by [CoinGecko API](https://www.coingecko.com/en/api). Automated risk screening, not financial advice.

## Why this fits the Trading & Financial Markets track

Long-tail Solana tokens are where traders lose money before the trade even settles: thin pools, live mint or freeze authority, concentrated holders, and sandwich bots. Tokenized stocks and RWAs add a second failure mode, trading at a premium or discount to the underlying NAV. This project turns CoinGecko's On-Chain data into a pre-trade gate for both, and exposes it where automated traders actually live (HTTP and MCP).

| Judging angle | What to look at |
|---|---|
| Use of CoinGecko data | Token info (authorities, holders), token and pool data, new pools / megafilter, coin markets by category, tickers for bid/ask spreads |
| Trading utility | One verdict per trade size, with a suggested smaller size when the answer is "reduce" |
| Reliability | Pro API, then public GeckoTerminal, then Solana RPC; nothing is invented when a source is down |
| Distribution | Web terminal, REST, MCP (`FastMCP`), Telegram digest, optional USDC pay-per-audit |

## Features

1. **Pre-Trade Swap & Rug Guard.** Estimated price impact, mint and freeze authority, top-10 holder concentration, honeypot flag, live priority fee and MEV sandwich risk.
2. **Tokenized Stocks & RWA terminal.** CoinGecko `tokenized-stock` and `real-world-assets-rwa` markets joined with the RDX RWA analytics feed: liquidity tier, 24h volume, bid/ask spread, and on-chain premium or discount to NAV, with alerts.
3. **New-Pool Scanner.** Newly created Solana pools above $5,000 liquidity, one click to audit the base token, plus a preview of the Telegram brief.
4. **Stretch: Solana SPL-USDC pay-per-audit ($0.02).** An x402-style receipt flow verified on-chain with RPC `getTransaction`.

## How the verdict is computed

Every rule is deterministic and every threshold lives in `config.py`. The optional LLM note never changes a verdict.

| Check | Rule | Severity |
|---|---|---|
| Price impact | `trade_size_usd / max(pool_liquidity_usd, 1) × 100` against the best pool | ≥ 1% warning, ≥ 5% critical (`HIGH_SLIPPAGE_IMPACT`) |
| Liquidity floor | Best pool below $1,000 or none found | critical (`NO_LIQUID_POOL`) |
| Mint authority | Active | critical (`MINT_AUTHORITY_ACTIVE`) |
| Freeze authority | Active | critical (`FREEZE_AUTHORITY_ACTIVE`) |
| Authority unknown | Neither CoinGecko nor RPC could confirm | warning (`AUTHORITY_UNVERIFIED`) |
| Holder concentration | Top 10 holders ≥ 50% / ≥ 90% | warning / critical (`WHALE_CONCENTRATION`) |
| MEV | Effective level `elevated` or `high` | warning (`ELEVATED_MEV_RISK`) |
| Honeypot | CoinGecko flags it | critical (`HONEYPOT_FLAGGED`) |

- Any critical flag gives `BLOCK_HIGH_RISK`. Otherwise any warning gives `REDUCE_SIZE`, with a suggested size (the size that keeps impact at 1%, halved when non-slippage warnings are present). Otherwise `EXECUTE_SAFE`.
- **Effective MEV level** is the network level from `gas.rdxdata.xyz` (or a priority-fee heuristic from RPC), raised one step when the trade's impact is ≥ 0.5%, because a trade that moves the price is one a sandwich bot can profit from.
- **Issuer-controlled mints** (USDC and USDT by default, extendable with `ISSUER_CONTROLLED_MINTS`) show authority flags as `info`, not critical, since those authorities are by design.
- **Authorities** come from CoinGecko first; when the response is not explicit, the mint account is read from Solana RPC (`getAccountInfo`, jsonParsed).
- The headline impact uses the formula above. The response also includes a stricter constant-product estimate for a 50/50 pool (`constant_product_impact_pct`, roughly twice as large for small trades) so you can see both.

## Architecture

```
Browser terminal ─┐
REST clients ─────┤        ┌─ CoinGecko Pro / Analyst On-Chain API ─► GeckoTerminal (fallback)
MCP bots ─────────┼─ main.py / market_engine.py ─┼─ gas.rdxdata.xyz (kyapay-token) ─► Solana RPC (fallback)
Telegram job ─────┘        ├─ rwa.rdxdata.xyz (kyapay-token)
                           └─ Solana RPC (authorities, USDC payment verification)
```

| File | Role |
|---|---|
| `config.py` | Pydantic `BaseSettings`; every key, URL and threshold |
| `market_engine.py` | `analyze_solana_pre_trade`, `fetch_tokenized_stocks_terminal`, `scout_new_solana_pools` |
| `main.py` | FastAPI app, web terminal at `/`, JSON API |
| `static/index.html` | Single-file terminal UI |
| `payments.py` | SPL-USDC verification via `getTransaction` |
| `telegram_brief.py` | Daily digest builder and sender (also a CLI) |
| `mcp_server.py` | `check_solana_pre_trade_risk`, `get_tokenized_stocks_spreads` |
| `vercel.json`, `.github/workflows/daily-brief.yml` | Deployment and schedule |

## API

| Route | Purpose |
|---|---|
| `GET /` | Web terminal |
| `GET /api/pre-trade?mint=…&size_usd=1000&ai=false` | Pre-trade audit. Optional header `X-Payment-Signature` |
| `GET /api/tokenized-stocks` | Tokenized stocks and RWA comparison |
| `GET /api/new-pools` | New Solana pools above the liquidity floor |
| `GET /api/telegram-brief/preview` | The brief as it would be sent |
| `POST /api/telegram-brief/send` | Sends it. Disabled unless `ADMIN_TOKEN` is set; send header `X-Admin-Token` |
| `POST /api/payments/verify` | Verify a USDC payment signature without consuming it |
| `GET /api/config`, `GET /api/health` | Non-secret UI config, health |
| `GET /docs` | OpenAPI docs |

Errors are JSON: `{"error": "token_not_found", "message": "…"}` with 404 (unknown token), 422 (bad input) or 502 (upstream down). The service does not issue a verdict when pool data is unavailable.

## Run locally

```bash
cd solana-trade-guard
python -m venv .venv && source .venv/bin/activate   # Windows: .venv\Scripts\activate
pip install -r requirements.txt
cp .env.example .env                                  # add COINGECKO_API_KEY at minimum
uvicorn main:app --reload --port 8000
```

Open http://127.0.0.1:8000. Without any key the app still works through public GeckoTerminal data and Solana RPC.

```bash
python telegram_brief.py --dry-run     # print the brief
python telegram_brief.py               # send it (needs TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID)
python mcp_server.py                   # MCP over stdio
```

MCP client config (Claude Desktop, Cursor and similar):

```json
{
  "mcpServers": {
    "rdx-solana-trade-guard": {
      "command": "python",
      "args": ["/absolute/path/to/solana-trade-guard/mcp_server.py"],
      "env": { "COINGECKO_API_KEY": "your-key" }
    }
  }
}
```

## Deploy to Vercel

```bash
npm i -g vercel
cd solana-trade-guard
vercel login
vercel link
vercel env add COINGECKO_API_KEY production      # repeat for each variable you use
vercel --prod
```

Variables: `COINGECKO_API_KEY`, `RDX_SKYFIRE_API_KEY`, `NVIDIA_API_KEY` or `OPENROUTER_API_KEY`, `TELEGRAM_BOT_TOKEN`, `TELEGRAM_CHAT_ID`, `SOLANA_RPC_URL`, `SOLANA_MERCHANT_WALLET`, and optionally `ADMIN_TOKEN` and `REQUIRE_PAYMENT`.

The terminal and API run as one serverless function. If an audit times out on a plan with a short function limit, raise the function duration in the Vercel project settings; the Telegram preview makes the most upstream calls.

## Daily Telegram brief (GitHub Actions)

1. Create a bot with [@BotFather](https://t.me/BotFather) and note the token; message the bot once, then read your chat id from `https://api.telegram.org/bot<TOKEN>/getUpdates`.
2. In the repository settings add the secrets `TELEGRAM_BOT_TOKEN` and `TELEGRAM_CHAT_ID`, plus any of `COINGECKO_API_KEY`, `RDX_SKYFIRE_API_KEY`, `NVIDIA_API_KEY`, `OPENROUTER_API_KEY`, `SOLANA_RPC_URL`.
3. `.github/workflows/daily-brief.yml` runs every day at 07:00 UTC. Use **Run workflow** with `dry_run` ticked to test without sending.

## Pay-per-audit (stretch)

Set `SOLANA_MERCHANT_WALLET`, click the **Simulate Solana SPL-USDC Pay-Per-Audit ($0.02)** switch in the terminal, send 0.02 USDC (mint `EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v`) via the Solana Pay link, and paste the signature. The server reads the transaction with `getTransaction` and checks that it succeeded, is less than 30 minutes old, and increased the merchant's USDC token balance by at least the price. Each signature buys one audit.

Set `REQUIRE_PAYMENT=true` to enforce it on `/api/pre-trade`: unpaid calls get an x402-style `402` body naming the asset, amount and `payTo`. This is a receipt-signature flow, not the full x402 facilitator protocol. Redeemed signatures are remembered in process memory, so use a shared store (Redis or KV) before running several instances.

## Data sources and attribution

- [CoinGecko API](https://www.coingecko.com/en/api): On-Chain (token info, tokens, pools, new pools, megafilter), coin markets, categories, tickers. Free fallback: [GeckoTerminal API](https://www.geckoterminal.com).
- `gas.rdxdata.xyz` (priority fees, MEV) and `rwa.rdxdata.xyz` (RWA analytics, NAV): sent your `RDX_SKYFIRE_API_KEY` as the `kyapay-token` header. The value must be a valid Skyfire KYAPay token. The parser accepts several response shapes and reports what it could not read.
- Solana JSON-RPC: mint authorities, priority-fee fallback, payment verification.

## Limitations

- The price-impact estimate uses the best single pool and ignores routing across pools, concentrated-liquidity ranges and fees. Treat it as a screening signal, not a quote.
- Top-10 holder share can include pool vaults and burn addresses.
- New tokens may not be indexed yet, in which case the API returns 404 rather than guessing.
- Tokenized-stock category ids can differ by CoinGecko plan; the engine tries `TOKENIZED_STOCK_CATEGORIES` and then discovers a matching category from CoinGecko's category list.
- The `megafilter` request is best effort; the scanner falls back to `new_pools` and filters locally.
