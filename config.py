"""Configuration for the RDX Solana Pre-Trade & Tokenized Stocks Guard.

All values are read from environment variables (or a local ``.env`` file).
Blank values (for example an unset GitHub Actions secret that expands to an
empty string) fall back to the defaults below instead of overriding them.
"""
from __future__ import annotations

from functools import lru_cache
from typing import Set

from pydantic import field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

USDC_MINT = "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v"
USDT_MINT = "Es9vMFrzaCERmJfrF4H2FYD4KCoNkY11McCe8BenwNYB"

PRESET_MINTS = {
    "BONK": "DezXAZ8z7PnrnRJjz3wXBoRgixCa6xjnB7YaB1pPB263",
    "JUP": "JUPyiwrYJFskUPiHa7hkeR8VUtAeFoSYbKedZNsDvCN",
    "WIF": "EKpQGSJtjMFqKZ9KQanSqYXRcF8fBopzLHYxdM65zcjm",
}


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env", env_file_encoding="utf-8", extra="ignore"
    )

    # --- Credentials and integrations -------------------------------------
    COINGECKO_API_KEY: str = ""            # sent as x-cg-pro-api-key (Analyst / Pro plans)
    COINGECKO_PLAN: str = "pro"            # "pro" -> x-cg-pro-api-key, "demo" -> x-cg-demo-api-key
    RDX_SKYFIRE_API_KEY: str = ""          # optional; sent as `kyapay-token` to *.rdxdata.xyz
    NVIDIA_API_KEY: str = ""               # optional LLM desk notes (NVIDIA NIM)
    OPENROUTER_API_KEY: str = ""           # optional LLM desk notes (fallback provider)
    TELEGRAM_BOT_TOKEN: str = ""
    TELEGRAM_CHAT_ID: str = ""
    SOLANA_RPC_URL: str = "https://api.mainnet-beta.solana.com"
    SOLANA_MERCHANT_WALLET: str = ""       # receives the optional SPL-USDC pay-per-audit

    # --- Upstream endpoints (override only for testing) -------------------
    COINGECKO_PRO_BASE: str = "https://pro-api.coingecko.com/api/v3"
    COINGECKO_PUBLIC_BASE: str = "https://api.coingecko.com/api/v3"
    GECKOTERMINAL_BASE: str = "https://api.geckoterminal.com/api/v2"
    RDX_GAS_URL: str = "https://gas.rdxdata.xyz/v1/gas/chain/solana"
    RDX_RWA_URL: str = "https://rwa.rdxdata.xyz/v1/rwa/analytics"

    # --- LLM desk notes (never influence the verdict) ----------------------
    NVIDIA_BASE_URL: str = "https://integrate.api.nvidia.com/v1"
    NVIDIA_MODEL: str = "z-ai/glm-5.3-flash"
    NVIDIA_FALLBACK_MODEL: str = "nvidia/nemotron-3.5-super-vl-120b-a12b"
    OPENROUTER_BASE_URL: str = "https://openrouter.ai/api/v1"
    OPENROUTER_MODEL: str = "deepseek/deepseek-chat"
    AI_TIMEOUT_SECONDS: float = 25.0

    # --- Deterministic risk thresholds -------------------------------------
    IMPACT_WARN_PCT: float = 1.0           # >= this -> HIGH_SLIPPAGE_IMPACT (warning)
    IMPACT_BLOCK_PCT: float = 5.0          # >= this -> HIGH_SLIPPAGE_IMPACT (critical)
    WHALE_TOP10_WARN_PCT: float = 50.0     # top-10 holders >= this -> WHALE_CONCENTRATION (warning)
    WHALE_TOP10_BLOCK_PCT: float = 90.0    # ... >= this -> critical
    MIN_POOL_LIQUIDITY_USD: float = 1000.0 # best pool below this -> NO_LIQUID_POOL (critical)
    MEV_IMPACT_BUMP_PCT: float = 0.5       # impact above this raises effective MEV level by one step
    ISSUER_CONTROLLED_MINTS: str = f"{USDC_MINT},{USDT_MINT}"  # authorities downgraded to info

    # --- Tokenized stocks / RWA terminal -----------------------------------
    TOKENIZED_STOCK_CATEGORIES: str = "tokenized-stock,tokenized-stocks"
    RWA_CATEGORIES: str = "real-world-assets-rwa"
    STOCK_ROWS: int = 25
    RWA_ROWS: int = 15
    STOCK_SPREAD_LOOKUPS: int = 6
    NAV_WATCH_PCT: float = 1.0
    NAV_ALERT_PCT: float = 3.0
    WIDE_SPREAD_PCT: float = 1.0

    # --- New-pool scanner ---------------------------------------------------
    NEW_POOL_MIN_LIQUIDITY_USD: float = 5000.0
    NEW_POOL_MAX_AGE_HOURS: float = 72.0

    # --- Pay-per-audit (optional) -------------------------------------------
    AUDIT_PRICE_USDC: float = 0.02
    REQUIRE_PAYMENT: bool = False          # True -> /api/pre-trade answers 402 until a USDC tx is verified
    PAYMENT_MAX_AGE_SECONDS: int = 1800

    # --- Operations -----------------------------------------------------------
    ADMIN_TOKEN: str = ""                  # enables POST /api/telegram-brief/send (header X-Admin-Token)
    BRIEF_TRADE_SIZE_USD: float = 1000.0
    BRIEF_TOP_N: int = 5
    HTTP_TIMEOUT_SECONDS: float = 12.0
    CACHE_TTL_SECONDS: int = 30

    @field_validator(
        "COINGECKO_PLAN",
        "SOLANA_RPC_URL",
        "COINGECKO_PRO_BASE",
        "COINGECKO_PUBLIC_BASE",
        "GECKOTERMINAL_BASE",
        "RDX_GAS_URL",
        "RDX_RWA_URL",
        "NVIDIA_BASE_URL",
        "NVIDIA_MODEL",
        "NVIDIA_FALLBACK_MODEL",
        "OPENROUTER_BASE_URL",
        "OPENROUTER_MODEL",
        "ISSUER_CONTROLLED_MINTS",
        "TOKENIZED_STOCK_CATEGORIES",
        "RWA_CATEGORIES",
        mode="before",
    )
    @classmethod
    def _blank_means_default(cls, value, info):  # type: ignore[no-untyped-def]
        if isinstance(value, str) and not value.strip():
            return cls.model_fields[info.field_name].default
        return value.strip() if isinstance(value, str) else value

    @property
    def issuer_controlled_mints(self) -> Set[str]:
        return {m.strip() for m in self.ISSUER_CONTROLLED_MINTS.split(",") if m.strip()}

    @property
    def coingecko_plan_is_pro(self) -> bool:
        return self.COINGECKO_PLAN.strip().lower() != "demo"

    @property
    def ai_configured(self) -> bool:
        return bool(self.NVIDIA_API_KEY or self.OPENROUTER_API_KEY)

    @property
    def telegram_configured(self) -> bool:
        return bool(self.TELEGRAM_BOT_TOKEN and self.TELEGRAM_CHAT_ID)


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()


settings = get_settings()
