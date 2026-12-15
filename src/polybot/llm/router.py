"""Primary -> Fallback LLM router with daily budget/call enforcement and open-position reserve."""

from __future__ import annotations

import logging
from datetime import UTC, datetime
from typing import Any

import httpx

from polybot.config import Settings
from polybot.db import Database
from polybot.llm.anthropic_client import AnthropicLLMClient
from polybot.llm.base import LLMClient, LLMError, LLMQuotaExceededError
from polybot.llm.gemini_client import GeminiLLMClient
from polybot.llm.openai_compat import OpenAICompatLLMClient
from polybot.models import (
    ForecastResult,
    LLMProviderKind,
    MarketCandidate,
    OrderBookSnapshot,
    PositionRecord,
    ResearchBundle,
)

logger = logging.getLogger(__name__)


def _secret_value(secret: Any) -> str:
    if secret is None:
        return ""
    if hasattr(secret, "get_secret_value"):
        return str(secret.get_secret_value()).strip()
    return str(secret).strip()


def build_llm_client(
    provider_kind: LLMProviderKind | str,
    *,
    settings: Settings,
    is_fallback: bool = False,
    http_client: httpx.AsyncClient | None = None,
) -> LLMClient:
    """Instantiate an LLMClient for the requested provider from Settings."""
    kind = str(provider_kind.value if hasattr(provider_kind, "value") else provider_kind).strip().lower()

    if kind == LLMProviderKind.ANTHROPIC.value:
        api_key = (
            _secret_value(settings.llm_fallback_api_key) or _secret_value(settings.anthropic_api_key)
            if is_fallback
            else _secret_value(settings.anthropic_api_key) or _secret_value(settings.llm_primary_api_key)
        )
        model = (
            settings.llm_fallback_model.strip() or settings.anthropic_model
            if is_fallback
            else settings.anthropic_model
        )
        base_url = (
            settings.llm_fallback_base_url.strip() or "https://api.anthropic.com"
            if is_fallback
            else "https://api.anthropic.com"
        )
        return AnthropicLLMClient(
            api_key=api_key,
            model=model,
            base_url=base_url,
            http_client=http_client,
        )

    if kind == LLMProviderKind.GEMINI.value:
        api_key = (
            _secret_value(settings.llm_fallback_api_key) or _secret_value(settings.gemini_api_key)
            if is_fallback
            else _secret_value(settings.gemini_api_key) or _secret_value(settings.llm_primary_api_key)
        )
        model = (
            settings.llm_fallback_model.strip() or settings.gemini_model
            if is_fallback
            else settings.gemini_model
        )
        base_url = (
            settings.llm_fallback_base_url.strip() or "https://generativelanguage.googleapis.com"
            if is_fallback
            else "https://generativelanguage.googleapis.com"
        )
        return GeminiLLMClient(
            api_key=api_key,
            model=model,
            base_url=base_url,
            http_client=http_client,
        )

    # Default: OpenAI-compatible (OpenAI, OpenRouter, DeepSeek, Groq, vLLM, Ollama, llama.cpp)
    base_url = (
        settings.llm_fallback_base_url.strip() or settings.llm_base_url
        if is_fallback
        else settings.llm_base_url
    )
    api_key = (
        _secret_value(settings.llm_fallback_api_key)
        if is_fallback
        else _secret_value(settings.llm_primary_api_key)
    )
    model = (
        settings.llm_fallback_model.strip() or settings.llm_model
        if is_fallback
        else settings.llm_model
    )
    return OpenAICompatLLMClient(
        base_url=base_url,
        api_key=api_key,
        model=model,
        http_client=http_client,
    )


class FallbackLLMRouter:
    """Routes forecast requests from primary to fallback LLM with daily budget & call limits.

    Reserves ``open_position_reserve_ratio`` (default 20%) of daily LLM budget and call
    capacity exclusively for open-position re-evaluations so open risk is never stranded.
    """

    def __init__(
        self,
        *,
        primary: LLMClient,
        fallback: LLMClient | None = None,
        settings: Settings | None = None,
        db: Database | None = None,
        open_position_reserve_ratio: float = 0.20,
    ) -> None:
        self.primary = primary
        self.fallback = fallback
        self.settings = settings or Settings()
        self.db = db
        self.open_position_reserve_ratio = max(0.0, min(0.5, open_position_reserve_ratio))

        # Telemetry for health.py (derived from real calls, never paid probes)
        self.last_call_at: datetime | None = None
        self.last_call_ok: bool | None = None
        self.last_error: str | None = None
        self.last_provider: str = primary.provider_name
        self.last_model: str = primary.model_name
        self.last_used_fallback: bool = False
        self.last_latency_ms: int = 0

    @classmethod
    def from_settings(
        cls,
        settings: Settings,
        *,
        db: Database | None = None,
        http_client: httpx.AsyncClient | None = None,
    ) -> FallbackLLMRouter:
        primary = build_llm_client(
            settings.llm_provider,
            settings=settings,
            is_fallback=False,
            http_client=http_client,
        )
        fallback: LLMClient | None = None
        if settings.llm_fallback_provider.strip():
            fallback = build_llm_client(
                settings.llm_fallback_provider.strip(),
                settings=settings,
                is_fallback=True,
                http_client=http_client,
            )
        return cls(primary=primary, fallback=fallback, settings=settings, db=db)

    async def aclose(self) -> None:
        await self.primary.aclose()
        if self.fallback is not None:
            await self.fallback.aclose()

    async def check_quota(
        self,
        *,
        is_open_position: bool = False,
        day_utc: str | None = None,
    ) -> dict[str, Any]:
        """Verify daily LLM call and USD spend caps via Database.

        Raises ``LLMQuotaExceededError`` if the caller's tier is exhausted.
        """
        max_calls = self.settings.max_llm_calls_per_day
        max_budget = self.settings.max_daily_llm_budget_usd
        spend_usd, calls_today = (0.0, 0)
        if self.db is not None:
            spend_usd, calls_today = await self.db.get_daily_llm_spend_and_calls(
                mode=None,
                day_utc=day_utc,
            )

        if is_open_position:
            allowed_calls = max_calls
            allowed_budget = max_budget
        else:
            usable_ratio = 1.0 - self.open_position_reserve_ratio
            allowed_calls = int(max_calls * usable_ratio) if max_calls >= 2 else max_calls
            allowed_budget = max_budget * usable_ratio

        if calls_today >= allowed_calls:
            tier = "daily_total" if is_open_position else "new_market_reserve_cap"
            raise LLMQuotaExceededError(
                f"LLM call limit reached ({calls_today}/{allowed_calls}, tier={tier})"
            )
        if max_budget > 0.0 and spend_usd >= allowed_budget:
            tier = "daily_total" if is_open_position else "new_market_reserve_cap"
            raise LLMQuotaExceededError(
                f"LLM daily budget limit reached (${spend_usd:.4f}/${allowed_budget:.4f}, tier={tier})"
            )

        return {
            "spend_usd": spend_usd,
            "calls_today": calls_today,
            "allowed_calls": allowed_calls,
            "allowed_budget": allowed_budget,
            "is_open_position": is_open_position,
        }

    async def forecast(
        self,
        market: MarketCandidate,
        research: ResearchBundle,
        *,
        is_open_position: bool = False,
        prior_shrinkage: float | None = None,
        orderbook: OrderBookSnapshot | None = None,
        existing_position: PositionRecord | dict[str, Any] | None = None,
    ) -> ForecastResult:
        """Check quota and forecast using primary provider with automatic fallback failover."""
        is_recheck = is_open_position or (existing_position is not None)
        await self.check_quota(is_open_position=is_recheck)

        shrinkage = (
            self.settings.llm_prior_shrinkage
            if prior_shrinkage is None
            else prior_shrinkage
        )

        primary_err: Exception | None = None
        try:
            result = await self.primary.forecast(
                market,
                research,
                prior_shrinkage=shrinkage,
                orderbook=orderbook,
                existing_position=existing_position,
            )
            result.used_fallback = False
            self._record_success(result)
            return result
        except (LLMError, httpx.HTTPError) as exc:
            primary_err = exc
            logger.warning(
                "Primary LLM (%s/%s) failed: %s",
                self.primary.provider_name,
                self.primary.model_name,
                type(exc).__name__,
            )

        if self.fallback is None:
            self._record_failure(type(primary_err).__name__)
            raise LLMError(f"Primary LLM failed with no fallback configured: {self.last_error}") from None

        try:
            result = await self.fallback.forecast(
                market,
                research,
                prior_shrinkage=shrinkage,
                orderbook=orderbook,
                existing_position=existing_position,
            )
            result.used_fallback = True
            self._record_success(result)
            return result
        except (LLMError, httpx.HTTPError) as fallback_exc:
            msg = f"Primary ({type(primary_err).__name__}) and fallback ({type(fallback_exc).__name__}) both failed"
            self._record_failure(msg)
            raise LLMError(msg) from None

    def _record_success(self, result: ForecastResult) -> None:
        self.last_call_at = datetime.now(UTC)
        self.last_call_ok = True
        self.last_error = None
        self.last_provider = result.provider_name
        self.last_model = result.model_name
        self.last_used_fallback = result.used_fallback
        self.last_latency_ms = result.latency_ms

    def _record_failure(self, error_msg: str) -> None:
        self.last_call_at = datetime.now(UTC)
        self.last_call_ok = False
        self.last_error = error_msg[:300]

    def telemetry_snapshot(self) -> dict[str, Any]:
        return {
            "primary_provider": self.primary.provider_name,
            "primary_model": self.primary.model_name,
            "fallback_provider": self.fallback.provider_name if self.fallback else None,
            "fallback_model": self.fallback.model_name if self.fallback else None,
            "last_call_at": self.last_call_at.isoformat() if self.last_call_at else None,
            "last_call_ok": self.last_call_ok,
            "last_error": self.last_error,
            "last_provider": self.last_provider,
            "last_model": self.last_model,
            "last_used_fallback": self.last_used_fallback,
            "last_latency_ms": self.last_latency_ms,
        }
