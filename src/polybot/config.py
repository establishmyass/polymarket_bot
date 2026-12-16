"""Application configuration, secret handling, and log redaction."""

from __future__ import annotations

import ipaddress
import logging
import math
import os
import re
from collections.abc import Sequence
from pathlib import Path
from typing import Any, Literal
from urllib.parse import urlsplit

from pydantic import AliasChoices, BaseModel, Field, PrivateAttr, SecretStr, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from polybot.endpoints import local_host
from polybot.models import ConnectionMode, LLMProviderKind, TradingMode, WalletType

_PRIVATE_KEY_RE = re.compile(r"(?i)\b0x[a-f0-9]{64,}\b")
_BEARER_RE = re.compile(r"(?i)\bBearer\s+[A-Za-z0-9\-._~+/]+=*")
_TELEGRAM_TOKEN_RE = re.compile(r"\bbot\d{6,}:[A-Za-z0-9_-]{20,}\b")
_URL_RE = re.compile(r"https?://[^\s'\"<>]+", re.IGNORECASE)
_CREDENTIAL_RE = re.compile(
    r"""(?i)(\b(?:session_private_key|relayer_api_key|builder_api_(?:key|secret|passphrase)|tertiary_llm_api_key|"""
    r"""wallet_(?:keystore_)?password|(?:admin|dashboard)_password_hash|owner_credential|"""
    r"""password|private[_-]?key|(?:x-)?api[_-]?key|x-csrf-token|poly_signature|"""
    r"""poly_api_key|poly_passphrase|signature|raw_signed_hex|polybot_session)\b['"]?\s*[:=]\s*['"]?)[^\s'",;}]+"""
)


def mask_secret_value(value: str | SecretStr | None) -> str:
    """Return a masked representation of a secret for UI display."""
    raw = value.get_secret_value() if isinstance(value, SecretStr) else (value or "")
    raw = raw.strip()
    if not raw:
        return ""
    if len(raw) <= 8:
        return "****"
    return f"****{raw[-4:]}"


def sanitize_url(url: str) -> str:
    """Strip credentials, query strings, fragments, and token-like path segments from a URL."""
    if not url:
        return ""
    try:
        parts = urlsplit(url)
        host = parts.hostname
        port = parts.port
    except ValueError:
        return "[REDACTED_URL]"
    if not host or parts.scheme not in ("http", "https"):
        return "[REDACTED_URL]"
    if ":" in host:
        host = f"[{host}]"
    if port:
        host = f"{host}:{port}"
    path = parts.path
    if path.startswith("/bot") and host == "api.telegram.org":
        path = "/bot[REDACTED]"
    elif path not in ("", "/"):
        version = re.match(r"^/v[0-9]+(?=/|$)", path)
        prefix = version.group(0) if version else ""
        path = prefix if path == prefix else prefix + "/[REDACTED]"
    query = "?[REDACTED]" if parts.query else ""
    return f"{parts.scheme}://{host}{path}{query}"


def _secret_str_val(secret: SecretStr | None) -> str:
    if secret is None:
        return ""
    return secret.get_secret_value().strip()


ACCOUNT_SECRETS = frozenset({
    "session_private_key", "relayer_api_key", "builder_api_key", "builder_api_secret",
    "builder_api_passphrase",
})
SECRET_FIELDS = ACCOUNT_SECRETS | {
    "tavily_api_key", "exa_api_key", "brave_api_key", "telegram_bot_token", "webhook_url",
    "tertiary_llm_api_key",
}
SLOTS = ("primary", "fallback", "tertiary")
SESSION_ONLY = (
    "This bot holds a CLOB-only session key, which cannot withdraw. "
    "Move funds with the owner wallet on polymarket.com."
)
MODELS = {
    "openai_compat": ["gpt-4o-mini", "gpt-5.4", "gpt-5-mini"],
    "anthropic": ["claude-sonnet-5-5", "claude-opus-5-5", "claude-haiku-5-5"],
    "gemini": ["gemini-2.5-pro", "gemini-2.5-flash"],
    "codex_oauth": ["gpt-6.3-astra", "gpt-6.2-astra", "gpt-6.2-sol", "gpt-5.4"],
    "antigravity_oauth": ["gemini-4-neon", "gemini-4-carbon", "gemini-4-hydrogen", "claude-opus-5-5", "claude-sonnet-5-5"],
    "claude_oauth": ["claude-sonnet-5-5", "claude-opus-5-5", "claude-fable-5-2", "claude-haiku-5-5"],
}


def credential_status(secret: SecretStr | None) -> dict[str, Any]:
    masked = mask_secret_value(secret)
    return {"configured": bool(masked), "masked": masked}


class AIProvider(BaseModel, extra="forbid", hide_input_in_errors=True):
    enabled: bool = True
    auth_mode: Literal["api_key", "oauth"] = "api_key"
    provider: LLMProviderKind = LLMProviderKind.OPENAI_COMPAT
    model: str = Field(max_length=160, pattern=r"^[a-zA-Z0-9_][a-zA-Z0-9_./:@+-]*$")
    effort: Literal["low", "medium", "high", "xhigh", "max"] | None = None
    base_url: str = ""
    allow_local: bool = False
    api_key: SecretStr = SecretStr("")

    def public(self) -> dict[str, Any]:
        fields = self.model_dump(mode="json", exclude={"api_key"})
        if self.base_url and ("@" in self.base_url or "?" in self.base_url):
            fields["base_url"] = sanitize_url(self.base_url)
        return {**fields, "api_key": credential_status(self.api_key)}


class Settings(BaseSettings):
    """Typed environment settings for polybot with secret protection."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        hide_input_in_errors=True,
        allow_inf_nan=False,
    )

    # --- Deployment & Web Dashboard ------------------------------------------
    host: str = "0.0.0.0"
    port: int = Field(default=8080, ge=1, le=65535)
    host_port: int = Field(default=8090, ge=1, le=65535)
    caddy_domain: str = ""
    public_origin: str = "http://127.0.0.1:8090"
    caddy_mode: str = "host"
    forwarded_allow_ips: str = ""
    data_dir: str = "data"

    # --- Auth & Sessions -----------------------------------------------------
    dashboard_username: str = "admin"
    dashboard_password_hash: SecretStr | None = None
    dashboard_password: SecretStr | None = None
    session_secret: SecretStr | None = None
    session_idle_ttl_seconds: int = Field(default=43200, ge=60)
    session_absolute_ttl_seconds: int = Field(default=604800, ge=300)

    # --- Trading Mode & Wallet -----------------------------------------------
    trading_mode: TradingMode = TradingMode.PAPER
    paper_starting_balance_usd: float = Field(default=1000.0, gt=0.0)
    auto_create_wallet: bool = False
    connection_mode: ConnectionMode = ConnectionMode.OBSERVE
    holder_address: str = ""
    owner_address: str = ""
    session_private_key: SecretStr | None = None
    relayer_api_key: SecretStr | None = None
    relayer_api_key_address: str = ""
    builder_api_key: SecretStr | None = None
    builder_api_secret: SecretStr | None = None
    builder_api_passphrase: SecretStr | None = None
    builder_code: str = ""
    wallet_keystore_path: str = ""
    wallet_password_file: str = ""
    polymarket_private_key: SecretStr | None = None
    polymarket_funder_address: str = ""
    polymarket_wallet_type: WalletType = WalletType.EOA
    polymarket_verified_eoa: str = ""
    polymarket_allow_approvals: bool = False
    polymarket_allow_operator_approvals: bool = False
    polymarket_enable_heartbeat: bool = True
    polygon_rpc_url: str = "https://polygon-rpc.com"
    polygon_fallback_rpc_urls: str = (
        "https://polygon-bor-rpc.publicnode.com,https://1rpc.io/matic"
    )
    max_fee_per_gas_gwei: float = Field(default=150.0, gt=0.0)
    max_priority_fee_gwei: float = Field(default=40.0, gt=0.0)
    max_tx_gas_pol: float = Field(default=0.25, gt=0.0)
    default_withdraw_address: str = ""

    # --- AI Providers & Calibration ------------------------------------------
    primary: AIProvider | None = None
    fallback: AIProvider | None = None
    tertiary: AIProvider | None = None
    claude_code_oauth_token: SecretStr | None = None
    llm_timeout_seconds: float = Field(default=90, ge=1, le=600)
    _signed_in: set[str] = PrivateAttr(default_factory=set)
    _redactor: Any = PrivateAttr(default=None)
    llm_provider: LLMProviderKind = LLMProviderKind.OPENAI_COMPAT
    llm_base_url: str = "https://api.openai.com/v1"
    llm_primary_api_key: SecretStr | None = Field(
        default=None,
        validation_alias=AliasChoices(
            "llm_primary_api_key",
            "LLM_PRIMARY_API_KEY",
            "llm_api_key",
            "LLM_API_KEY",
        ),
    )
    llm_model: str = "gpt-4o-mini"

    anthropic_api_key: SecretStr | None = None
    anthropic_model: str = "claude-sonnet-4-5"

    gemini_api_key: SecretStr | None = None
    gemini_model: str = "gemini-2.5-pro"

    llm_fallback_provider: str = ""
    llm_fallback_base_url: str = ""
    llm_fallback_api_key: SecretStr | None = None
    llm_fallback_model: str = ""

    tertiary_llm_provider: LLMProviderKind | Literal[""] = ""
    tertiary_llm_base_url: str = ""
    tertiary_llm_api_key: SecretStr | None = None
    tertiary_llm_model: str = ""

    enable_ensemble_panel: bool = False
    platt_extremize_alpha: float = Field(default=1.25, gt=0)
    market_blend_weight_ai: float = Field(default=0.30, ge=0, le=1)
    max_plausible_edge: float = Field(default=0.35, gt=0, le=1)
    llm_prior_shrinkage: float = Field(default=0.35, ge=0.0, le=1.0)
    max_llm_calls_per_day: int = Field(default=150, ge=1)
    max_daily_llm_budget_usd: float = Field(default=5.0, ge=0.0)
    llm_price_move_trigger: float = Field(default=0.05, ge=0.0, le=1.0)

    # --- Research Providers --------------------------------------------------
    enable_rss_news: bool = True
    extra_rss_feeds: str = ""
    searxng_base_url: str = ""
    tavily_api_key: SecretStr | None = None
    exa_api_key: SecretStr | None = None
    brave_api_key: SecretStr | None = None

    # --- Hybrid Strategy & Risk Guardrails -----------------------------------
    enable_endgame_data_bonds: bool = False
    endgame_bond_max_price: float = Field(default=0.975, gt=0, le=0.98)
    enable_structural_scanner: bool = False
    max_factor_exposure_pct: float = Field(default=0.25, gt=0, le=1)
    quote_jump_cancel_cents: float = Field(default=0.03, gt=0, le=1)
    max_position_usd: float = Field(default=0, ge=0.0)
    max_daily_loss_pct: float = Field(default=0, ge=0.0, le=1.0)
    max_trade_usd: float = Field(default=25.0, gt=0.0)
    max_market_exposure_usd: float = Field(default=75.0, gt=0.0)
    max_event_exposure_usd: float = Field(default=120.0, gt=0.0)
    max_category_exposure_pct: float = Field(default=0.35, gt=0.0, le=1.0)
    max_total_exposure_pct: float = Field(default=0.60, gt=0.0, le=1.0)
    max_daily_loss_usd: float = Field(default=50.0, gt=0.0)
    min_edge: float = Field(default=0.06, ge=0.0, le=1.0)
    min_confidence: float = Field(default=0.65, ge=0.0, le=1.0)
    kelly_fraction: float = Field(default=0.25, gt=0.0, le=1.0)
    take_profit_pct: float = Field(default=0.25, gt=0.0)
    stop_loss_pct: float = Field(default=0.20, gt=0.0, le=1.0)
    min_market_liquidity_usd: float = Field(default=5000.0, ge=0.0)
    min_market_volume_24h_usd: float = Field(default=2000.0, ge=0.0)
    max_spread: float = Field(default=0.06, gt=0.0, le=1.0)
    min_hours_to_resolution: float = Field(default=4.0, ge=0.0)
    max_days_to_resolution: float = Field(default=90.0, gt=0.0)
    annual_capital_hurdle_rate: float = Field(default=0.20, ge=0.0)
    prefer_maker_post_only: bool = True
    resting_order_ttl_seconds: int = Field(default=900, ge=30)
    max_markets_per_scan: int = Field(default=8, ge=1)

    # --- Shadow promotion and hard canary ceilings ---------------------------
    enforce_shadow_promotion_gate: bool = True
    canary_max_bankroll_usd: float = Field(default=100.0, gt=0, le=100)
    canary_max_order_risk_usd: float = Field(default=5.0, gt=0, le=5)
    canary_daily_loss_limit_usd: float = Field(default=2.0, gt=0, le=2)
    canary_max_drawdown_usd: float = Field(default=5.0, gt=0, le=5)
    canary_max_open_positions: int = Field(default=1, ge=1, le=1)
    promotion_min_resolved_clusters: int = Field(default=30, ge=1)
    promotion_min_shadow_days: int = Field(default=7, ge=1)

    # --- Arbitrage Guardrails ------------------------------------------------
    enable_live_arb: bool = False
    min_net_arb_edge_per_share: float = Field(default=0.010, ge=0.0)
    max_book_age_ms: int = Field(default=5000, ge=100)
    max_pair_skew_ms: int = Field(default=1500, ge=50)
    max_unhedged_ms: int = Field(default=15000, ge=1000)
    max_unwind_loss_usd: float = Field(default=5.0, ge=0.0)

    # --- Wallet Lifecycle & Loop Cadence -------------------------------------
    profit_prompt_threshold_usd: float = Field(default=50.0, gt=0.0)
    min_pol_gas: float = Field(default=0.5, ge=0.0)
    auto_wrap_collateral: bool = True
    auto_redeem_positions: bool = True
    cancel_open_orders_on_shutdown: bool = True
    scan_interval_seconds: int = Field(default=300, ge=10)
    guardian_interval_seconds: int = Field(default=30, ge=5)
    wallet_sync_interval_seconds: int = Field(default=120, ge=15)

    # --- Notifications -------------------------------------------------------
    telegram_bot_token: SecretStr | None = None
    telegram_chat_id: str = ""
    telegram_user_id: str = ""
    enable_telegram_withdrawals: bool = False
    webhook_url: SecretStr | None = None

    # --- Path & Derived Helpers ----------------------------------------------
    @property
    def withdrawal_block(self) -> str | None:
        if self.connection_mode == ConnectionMode.SESSION_KEY:
            return SESSION_ONLY
        if self.trading_mode == TradingMode.SHADOW:
            return "Shadow mode records decisions without moving money. Switch to paper to practise a withdrawal."
        if self.trading_mode.uses_real_funds and self.connection_mode == ConnectionMode.OBSERVE:
            return "Observe mode cannot move funds."
        return None

    @property
    def can_auto_wrap(self) -> bool:
        return (
            self.trading_mode == TradingMode.LIVE
            and self.polymarket_wallet_type == WalletType.EOA
            and self.auto_wrap_collateral
            and self.polymarket_allow_approvals
        )

    @property
    def data_path(self) -> Path:
        return Path(self.data_dir)

    @property
    def db_path(self) -> Path:
        return self.data_path / "polybot.sqlite3"

    @property
    def keystore_path(self) -> Path:
        if self.wallet_keystore_path.strip():
            return Path(self.wallet_keystore_path.strip())
        return self.data_path / "wallet.json"

    @property
    def session_secret_path(self) -> Path:
        return self.data_path / "session.secret"

    @field_validator("forwarded_allow_ips")
    @classmethod
    def validate_forwarded_peers(cls, value: str) -> str:
        peers = []
        for entry in value.split(","):
            if entry.strip():
                address = ipaddress.ip_address(entry.strip())
                if address.is_unspecified or address.is_multicast:
                    raise ValueError("Set FORWARDED_ALLOW_IPS to individual verified proxy peers")
                peers.append(str(address))
        return ",".join(peers)

    @property
    def trusted_proxies(self) -> set[str]:
        return set(self.forwarded_allow_ips.split(",")) - {""}

    @property
    def is_secure_cookie(self) -> bool:
        return (
            self.public_origin.strip().lower().startswith("https://")
            or self.caddy_mode.strip().lower() != "local"
        )

    @property
    def rpc_urls(self) -> list[str]:
        urls: list[str] = []
        if self.polygon_rpc_url.strip():
            urls.append(self.polygon_rpc_url.strip())
        for item in self.polygon_fallback_rpc_urls.split(","):
            val = item.strip()
            if val and val not in urls:
                urls.append(val)
        return urls

    @property
    def extra_rss_feed_list(self) -> list[str]:
        return [u.strip() for u in self.extra_rss_feeds.split(",") if u.strip()]

    def ai_provider(self, slot: str, kind: str | None = None) -> AIProvider:
        """Use the saved slot or derive it from older .env settings until the first save."""
        saved = getattr(self, slot)
        if saved and (kind is None or saved.provider == kind):
            return saved
        if slot == "tertiary":
            provider, model = self.tertiary_llm_provider, self.tertiary_llm_model
            key = self.tertiary_llm_api_key
            url = self.tertiary_llm_base_url or "https://api.openai.com/v1"
        elif slot == "fallback":
            provider, model = self.llm_fallback_provider, self.llm_fallback_model
            key, url = self.llm_fallback_api_key, self.llm_fallback_base_url
        else:
            provider, model = self.llm_provider, ""
            key, url = self.llm_primary_api_key, self.llm_base_url
        name = kind or provider or "openai_compat"
        oauth = name.endswith("_oauth")
        base_url = ""
        if name == "openai_compat":
            base_url = url or self.llm_base_url
            model = model or self.llm_model
        elif name in ("anthropic", "gemini"):
            credential = getattr(self, f"{name}_api_key")
            key = (credential or key) if slot == "primary" else (key or credential)
            model = model or getattr(self, f"{name}_model")
        elif oauth:
            key = None
        return AIProvider(
            enabled=bool(provider),
            auth_mode="oauth" if oauth else "api_key", provider=name,
            model=model or MODELS[name][0], effort="high" if oauth else None,
            base_url=base_url, allow_local=local_host(urlsplit(base_url).hostname or ""),
            api_key=key or SecretStr(""),
        )

    def ai_configured(self, slot: str = "primary") -> bool:
        config = self.ai_provider(slot)
        if not config.enabled:
            return False
        if config.auth_mode == "oauth":
            return config.provider in self._signed_in
        return bool(_secret_str_val(config.api_key)) or (
            config.allow_local and local_host(urlsplit(config.base_url).hostname or "")
        )

    def daily_loss_limit(self, equity: float) -> float:
        limit = self.max_daily_loss_usd
        if self.trading_mode == TradingMode.CANARY:
            limit = min(limit, self.canary_daily_loss_limit_usd)
        if self.max_daily_loss_pct and equity > 0:
            limit = min(limit, equity * self.max_daily_loss_pct)
        return limit

    def canary_order_risk_limit(
        self, *, current_nav_usd: float, daily_pnl_usd: float, peak_drawdown_usd: float,
        open_positions: int, working_orders: int,
    ) -> float:
        """Worst-case dollars available for a new entry after promotion and reconciliation."""
        if (
            not all(math.isfinite(v) for v in (current_nav_usd, daily_pnl_usd, peak_drawdown_usd))
            or not 0 < current_nav_usd <= self.canary_max_bankroll_usd
            or peak_drawdown_usd < 0
            or open_positions != 0 or working_orders != 0
        ):
            return 0.0
        return max(0.0, min(
            self.max_trade_usd, self.canary_max_order_risk_usd, current_nav_usd * 0.05,
            min(self.canary_daily_loss_limit_usd, self.daily_loss_limit(current_nav_usd)) + daily_pnl_usd,
            self.canary_max_drawdown_usd - peak_drawdown_usd,
        ))

    def collect_secret_values(self) -> list[str]:
        """Collect all non-empty raw secret strings for log scrubbing."""
        secrets = [value for value in vars(self).values() if isinstance(value, SecretStr)]
        secrets.extend(value.api_key for value in vars(self).values() if isinstance(value, AIProvider))
        values = [raw for item in secrets if (raw := _secret_str_val(item))]
        for key in (self.session_private_key, self.polymarket_private_key):
            if raw := _secret_str_val(key):
                values.append(raw.removeprefix("0x"))
        values.extend(os.getenv(k, "") for k in ("WALLET_PASSWORD", "WALLET_KEYSTORE_PASSWORD", "ADMIN_PASSWORD_HASH"))
        return [v for v in values if v]

    def to_public_dict(self) -> dict[str, Any]:
        """Export masked settings safe for GET /api/settings responses."""
        providers = {
            slot: self.ai_provider(slot).public() | {
                "configured": self.ai_configured(slot), "saved": getattr(self, slot) is not None,
            }
            for slot in SLOTS
        }
        providers["tertiary"]["api_key"].pop("masked")
        return {
            "providers": providers,
            "models": MODELS,
            "secrets": {
                key: {"configured": bool(getattr(self, key))} if key in ACCOUNT_SECRETS or key == "tertiary_llm_api_key"
                else credential_status(getattr(self, key))
                for key in SECRET_FIELDS
            },
            "mutable": {
                "connection_mode": self.connection_mode.value,
                "holder_address": self.holder_address,
                "owner_address": self.owner_address,
                "relayer_api_key_address": self.relayer_api_key_address,
                "builder_code": self.builder_code,
                "enable_ensemble_panel": self.enable_ensemble_panel,
                "platt_extremize_alpha": self.platt_extremize_alpha,
                "market_blend_weight_ai": self.market_blend_weight_ai,
                "max_plausible_edge": self.max_plausible_edge,
                "enable_endgame_data_bonds": self.enable_endgame_data_bonds,
                "endgame_bond_max_price": self.endgame_bond_max_price,
                "enable_structural_scanner": self.enable_structural_scanner,
                "max_factor_exposure_pct": self.max_factor_exposure_pct,
                "quote_jump_cancel_cents": self.quote_jump_cancel_cents,
                "canary_max_bankroll_usd": self.canary_max_bankroll_usd,
                "canary_max_order_risk_usd": self.canary_max_order_risk_usd,
                "canary_daily_loss_limit_usd": self.canary_daily_loss_limit_usd,
                "canary_max_drawdown_usd": self.canary_max_drawdown_usd,
                "canary_max_open_positions": self.canary_max_open_positions,
                "promotion_min_resolved_clusters": self.promotion_min_resolved_clusters,
                "promotion_min_shadow_days": self.promotion_min_shadow_days,
                "paper_starting_balance_usd": self.paper_starting_balance_usd,
                "llm_timeout_seconds": self.llm_timeout_seconds,
                "enable_rss_news": self.enable_rss_news,
                "extra_rss_feeds": ", ".join(
                    sanitize_url(url) if "@" in url or "?" in url else url for url in self.extra_rss_feed_list
                ),
                "searxng_base_url": sanitize_url(self.searxng_base_url)
                if "@" in self.searxng_base_url or "?" in self.searxng_base_url else self.searxng_base_url,
                "telegram_chat_id": self.telegram_chat_id,
                "telegram_user_id": self.telegram_user_id,
                "enable_telegram_withdrawals": self.enable_telegram_withdrawals,
                "enable_telegram_withdraw_confirm": self.enable_telegram_withdrawals,
                "default_withdraw_address": self.default_withdraw_address,
                "polymarket_funder_address": self.polymarket_funder_address,
                "polymarket_verified_eoa": self.polymarket_verified_eoa,
                "polymarket_allow_approvals": self.polymarket_allow_approvals,
                "polymarket_allow_operator_approvals": self.polymarket_allow_operator_approvals,
                "max_position_usd": self.max_position_usd,
                "max_daily_loss_pct": self.max_daily_loss_pct,
                "max_book_age_ms": self.max_book_age_ms,
                "max_pair_skew_ms": self.max_pair_skew_ms,
                "max_unhedged_ms": self.max_unhedged_ms,
                "max_unwind_loss_usd": self.max_unwind_loss_usd,
                "max_fee_per_gas_gwei": self.max_fee_per_gas_gwei,
                "max_priority_fee_gwei": self.max_priority_fee_gwei,
                "max_tx_gas_pol": self.max_tx_gas_pol,
                "cancel_open_orders_on_shutdown": self.cancel_open_orders_on_shutdown,
                "max_trade_usd": self.max_trade_usd,
                "max_market_exposure_usd": self.max_market_exposure_usd,
                "max_event_exposure_usd": self.max_event_exposure_usd,
                "max_category_exposure_pct": self.max_category_exposure_pct,
                "max_total_exposure_pct": self.max_total_exposure_pct,
                "max_daily_loss_usd": self.max_daily_loss_usd,
                "min_edge": self.min_edge,
                "min_confidence": self.min_confidence,
                "kelly_fraction": self.kelly_fraction,
                "take_profit_pct": self.take_profit_pct,
                "stop_loss_pct": self.stop_loss_pct,
                "min_market_liquidity_usd": self.min_market_liquidity_usd,
                "min_market_volume_24h_usd": self.min_market_volume_24h_usd,
                "max_spread": self.max_spread,
                "min_hours_to_resolution": self.min_hours_to_resolution,
                "max_days_to_resolution": self.max_days_to_resolution,
                "annual_capital_hurdle_rate": self.annual_capital_hurdle_rate,
                "prefer_maker_post_only": self.prefer_maker_post_only,
                "resting_order_ttl_seconds": self.resting_order_ttl_seconds,
                "max_markets_per_scan": self.max_markets_per_scan,
                "llm_prior_shrinkage": self.llm_prior_shrinkage,
                "max_llm_calls_per_day": self.max_llm_calls_per_day,
                "max_daily_llm_budget_usd": self.max_daily_llm_budget_usd,
                "llm_price_move_trigger": self.llm_price_move_trigger,
                "enable_live_arb": self.enable_live_arb,
                "min_net_arb_edge_per_share": self.min_net_arb_edge_per_share,
                "profit_prompt_threshold_usd": self.profit_prompt_threshold_usd,
                "min_pol_gas": self.min_pol_gas,
                "auto_wrap_collateral": self.auto_wrap_collateral,
                "auto_redeem_positions": self.auto_redeem_positions,
                "scan_interval_seconds": self.scan_interval_seconds,
                "guardian_interval_seconds": self.guardian_interval_seconds,
                "wallet_sync_interval_seconds": self.wallet_sync_interval_seconds,
            },
            "readonly": {
                "trading_mode": self.trading_mode.value,
                "caddy_domain": self.caddy_domain,
                "public_origin": sanitize_url(self.public_origin),
                "caddy_mode": self.caddy_mode,
                "dashboard_username": self.dashboard_username,
                "has_password_hash": bool(_secret_str_val(self.dashboard_password_hash)),
                "wallet_type": self.polymarket_wallet_type.value,
                "funder_address": self.polymarket_funder_address,
                "default_withdraw_address": self.default_withdraw_address,
                "polygon_rpc_url": sanitize_url(self.polygon_rpc_url),
                "polygon_fallback_rpc_urls": [
                    sanitize_url(u) for u in self.rpc_urls[1:]
                ],
                "has_wallet": bool(self.polymarket_private_key or self.keystore_path.exists()),
                "llm_primary_api_key_masked": mask_secret_value(self.ai_provider("primary").api_key),
            },
        }


class RedactingLogFilter(logging.Filter):
    """Logging filter that scrubs secrets, private keys, bearer tokens, and URL secrets."""

    def __init__(self, secret_values: Sequence[str] = ()) -> None:
        super().__init__()
        self.update(secret_values)

    def update(self, secret_values: Sequence[str]) -> None:
        self._secrets: list[str] = sorted(
            {s for s in secret_values if s},
            key=len,
            reverse=True,
        )

    def scrub_public(self, value: Any) -> Any:
        """Remove credentials echoed by external services without changing public URLs or IDs."""
        if isinstance(value, dict):
            return {k: self.scrub_public(v) for k, v in value.items()}
        if isinstance(value, list):
            return [self.scrub_public(v) for v in value]
        if isinstance(value, str):
            for secret in self._secrets:
                if value == secret or (len(secret) >= 8 and secret in value):
                    value = value.replace(secret, "[REDACTED]")
            return _CREDENTIAL_RE.sub(r"\1[REDACTED]", value)
        return value

    def scrub_text(self, text: str) -> str:
        if not text:
            return text
        out = text
        for secret in self._secrets:
            if secret in out:
                out = out.replace(secret, "[REDACTED]")
        out = _PRIVATE_KEY_RE.sub("[REDACTED_KEY]", out)
        out = _CREDENTIAL_RE.sub(r"\1[REDACTED]", out)
        out = _BEARER_RE.sub("Bearer [REDACTED]", out)
        out = _TELEGRAM_TOKEN_RE.sub("bot[REDACTED]", out)
        out = _URL_RE.sub(lambda m: sanitize_url(m.group(0)), out)
        return out

    def _scrub_arg(self, value: Any) -> Any:
        if isinstance(value, str):
            return self.scrub_text(value)
        if isinstance(value, (int, float, bool)) or value is None:
            return value
        return self.scrub_text(str(value))

    def filter(self, record: logging.LogRecord) -> bool:
        if record.args:
            if isinstance(record.args, dict):
                record.args = {k: self._scrub_arg(v) for k, v in record.args.items()}
            elif isinstance(record.args, tuple):
                record.args = tuple(self._scrub_arg(v) for v in record.args)
                if record.name == "uvicorn.access" and len(record.args) == 5:
                    peer, method, target, version, status = record.args
                    if isinstance(target, str) and "?" in target:
                        record.args = (peer, method, target.split("?", 1)[0] + "?[REDACTED]", version, status)
            else:
                record.args = self._scrub_arg(record.args)
        try:
            rendered = record.getMessage()
            scrubbed = self.scrub_text(rendered)
            if scrubbed != rendered:
                # Formatting across msg % args formed a secret/URL pattern; pre-render safely.
                record.msg = scrubbed
                record.args = ()
        except Exception:
            record.msg = self.scrub_text(str(record.msg))
            record.args = ()
        if record.exc_info:
            # Format before handlers do it. Otherwise exception chains bypass message redaction.
            record.exc_text = logging.Formatter().formatException(record.exc_info)
            record.exc_info = None
        if record.exc_text:
            record.exc_text = self.scrub_text(record.exc_text)
        if record.stack_info:
            record.stack_info = self.scrub_text(record.stack_info)
        return True


def install_log_redaction(
    settings: Settings,
    logger_names: Sequence[str] | None = None,
) -> RedactingLogFilter:
    """Attach RedactingLogFilter to the root logger, its handlers, and named loggers."""
    if logger_names is None and not logging.getLogger().handlers:
        logging.basicConfig()
    log_filter = settings._redactor = RedactingLogFilter(settings.collect_secret_values())
    targets = list(logger_names) if logger_names is not None else [
        "",
        "polybot",
        "httpx",
        "httpcore",
        "uvicorn",
        "uvicorn.access",
        "uvicorn.error",
    ]
    for name in targets:
        logger = logging.getLogger(name)
        logger.addFilter(log_filter)
        for handler in logger.handlers:
            handler.addFilter(log_filter)
    return log_filter
