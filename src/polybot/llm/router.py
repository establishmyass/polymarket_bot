"""3-slot Primary/Fallback/Tertiary LLM router with atomic quota reservation and ensemble panel support."""

from __future__ import annotations

import asyncio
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
from polybot.llm.panel import EnsemblePanel
from polybot.models import (
    CompiledMarketRules,
    ForecastResult,
    LLMProviderKind,
    MarketCandidate,
    OrderBookSnapshot,
    PositionRecord,
    ResearchBundle,
)

logger = logging.getLogger(__name__)


def build_llm_client(
    provider_kind: LLMProviderKind | str,
    *,
    settings: Settings,
    is_fallback: bool = False,
    slot: str | None = None,
    http_client: httpx.AsyncClient | None = None,
) -> LLMClient:
    """Instantiate an LLMClient for the requested provider slot from Settings."""
    resolved_slot = slot or ("fallback" if is_fallback else "primary")
    config = settings.ai_provider(resolved_slot, str(provider_kind).strip().lower())
    if config.auth_mode == "oauth":
        from polybot.llm.cli_oauth_clients import CLI_CLIENTS

        return CLI_CLIENTS[config.provider](
            settings=settings,
            model=config.model,
            effort=config.effort,
        )

    kwargs: dict[str, Any] = {
        "api_key": config.api_key.get_secret_value(),
        "model": config.model,
        "timeout_seconds": settings.llm_timeout_seconds,
        "http_client": http_client,
    }
    if config.provider == LLMProviderKind.OPENAI_COMPAT:
        return OpenAICompatLLMClient(
            base_url=config.base_url,
            allow_local=config.allow_local,
            **kwargs,
        )
    if resolved_slot == "fallback" and settings.fallback is None and settings.llm_fallback_base_url:
        kwargs["base_url"] = settings.llm_fallback_base_url
    if resolved_slot == "tertiary" and settings.tertiary is None and settings.tertiary_llm_base_url:
        kwargs["base_url"] = settings.tertiary_llm_base_url
    if config.provider == LLMProviderKind.ANTHROPIC:
        return AnthropicLLMClient(**kwargs)
    return GeminiLLMClient(**kwargs)


class FallbackLLMRouter:
    """Routes forecast requests across up to 3 provider slots with atomic quota reservation.

    Supports both:
    - Failover routing (Primary -> Fallback -> Tertiary), and
    - Concurrent 3-Model Blind Superforecaster + Rule Lawyer + Disagreement Supervisor panel
      when ``settings.enable_ensemble_panel=True`` and ``>= 2`` slots are configured.

    Reserves ``open_position_reserve_ratio`` (default 20%) of daily LLM budget and call
    capacity exclusively for open-position re-evaluations so open risk is never stranded.
    """

    def __init__(
        self,
        *,
        primary: LLMClient,
        fallback: LLMClient | None = None,
        tertiary: LLMClient | None = None,
        settings: Settings | None = None,
        db: Database | None = None,
        open_position_reserve_ratio: float = 0.20,
    ) -> None:
        self.configured = True
        self.primary = primary
        self.fallback = fallback
        self.tertiary = tertiary
        self.settings = settings or Settings()
        self.db = db
        self.open_position_reserve_ratio = max(0.0, min(0.5, open_position_reserve_ratio))

        # Atomic in-flight reservation state preventing concurrent burst overruns
        self._quota_lock = asyncio.Lock()
        self._inflight_calls: int = 0
        self._inflight_cost_usd: float = 0.0

        # Telemetry for health.py (derived from real calls, never paid probes)
        self.last_call_at: datetime | None = None
        self.last_call_ok: bool | None = None
        self.last_error: str | None = None
        self.last_provider: str = primary.provider_name
        self.last_model: str = primary.model_name
        self.last_used_fallback: bool = False
        self.last_latency_ms: int = 0

    @property
    def active_clients(self) -> list[LLMClient]:
        clients: list[LLMClient] = [self.primary]
        if self.fallback is not None:
            clients.append(self.fallback)
        if self.tertiary is not None:
            clients.append(self.tertiary)
        return clients

    @classmethod
    def from_settings(
        cls,
        settings: Settings,
        *,
        db: Database | None = None,
        http_client: httpx.AsyncClient | None = None,
    ) -> FallbackLLMRouter:
        primary = build_llm_client(
            settings.ai_provider("primary").provider,
            settings=settings,
            slot="primary",
            http_client=http_client,
        )
        fallback: LLMClient | None = None
        if settings.ai_configured("fallback"):
            fallback = build_llm_client(
                settings.ai_provider("fallback").provider,
                settings=settings,
                slot="fallback",
                http_client=http_client,
            )
        tertiary: LLMClient | None = None
        if settings.ai_configured("tertiary"):
            tertiary = build_llm_client(
                settings.ai_provider("tertiary").provider,
                settings=settings,
                slot="tertiary",
                http_client=http_client,
            )
        router = cls(
            primary=primary,
            fallback=fallback,
            tertiary=tertiary,
            settings=settings,
            db=db,
        )
        router.configured = settings.ai_configured("primary")
        return router

    async def aclose(self) -> None:
        await self.primary.aclose()
        if self.fallback is not None:
            await self.fallback.aclose()
        if self.tertiary is not None:
            await self.tertiary.aclose()

    def _compute_tier_limits(self, *, is_open_position: bool) -> tuple[int, float]:
        max_calls = self.settings.max_llm_calls_per_day
        max_budget = self.settings.max_daily_llm_budget_usd
        if is_open_position:
            return max_calls, max_budget
        usable_ratio = 1.0 - self.open_position_reserve_ratio
        allowed_calls = int(max_calls * usable_ratio) if max_calls >= 2 else max_calls
        allowed_budget = max_budget * usable_ratio
        return allowed_calls, allowed_budget

    async def check_quota(
        self,
        *,
        is_open_position: bool = False,
        day_utc: str | None = None,
        requested_calls: int = 1,
        estimated_cost_usd: float = 0.0,
    ) -> dict[str, Any]:
        """Verify daily LLM call and USD spend caps including active in-flight reservations."""
        spend_usd, calls_today = (0.0, 0)
        if self.db is not None:
            spend_usd, calls_today = await self.db.get_daily_llm_spend_and_calls(
                mode=None,
                day_utc=day_utc,
            )

        effective_calls = calls_today + self._inflight_calls
        effective_spend = spend_usd + self._inflight_cost_usd
        allowed_calls, allowed_budget = self._compute_tier_limits(
            is_open_position=is_open_position
        )
        max_budget = self.settings.max_daily_llm_budget_usd

        if effective_calls + max(1, int(requested_calls)) > allowed_calls:
            tier = "daily_total" if is_open_position else "new_market_reserve_cap"
            raise LLMQuotaExceededError(
                f"LLM call limit reached ({effective_calls}/{allowed_calls}, tier={tier})"
            )
        if max_budget > 0.0 and (effective_spend + max(0.0, float(estimated_cost_usd))) >= allowed_budget:
            tier = "daily_total" if is_open_position else "new_market_reserve_cap"
            raise LLMQuotaExceededError(
                f"LLM daily budget limit reached (${effective_spend:.4f}/${allowed_budget:.4f}, tier={tier})"
            )

        return {
            "spend_usd": effective_spend,
            "calls_today": effective_calls,
            "allowed_calls": allowed_calls,
            "allowed_budget": allowed_budget,
            "is_open_position": is_open_position,
        }

    async def reserve_quota(
        self,
        calls: int = 1,
        estimated_cost_usd: float = 0.0,
        is_open_position: bool = False,
    ) -> dict[str, Any]:
        """Atomically verify and reserve daily LLM call/cost quota prior to issuing an API/CLI call."""
        async with self._quota_lock:
            status = await self.check_quota(
                is_open_position=is_open_position,
                requested_calls=calls,
                estimated_cost_usd=estimated_cost_usd,
            )
            self._inflight_calls += max(1, int(calls))
            self._inflight_cost_usd += max(0.0, float(estimated_cost_usd))
            return status

    async def release_quota(self, calls: int = 1, estimated_cost_usd: float = 0.0) -> None:
        """Release previously reserved in-flight quota once a call settles."""
        async with self._quota_lock:
            self._inflight_calls = max(0, self._inflight_calls - max(1, int(calls)))
            self._inflight_cost_usd = max(0.0, self._inflight_cost_usd - max(0.0, float(estimated_cost_usd)))

    async def forecast(
        self,
        market: MarketCandidate,
        research: ResearchBundle,
        *,
        is_open_position: bool = False,
        prior_shrinkage: float | None = None,
        orderbook: OrderBookSnapshot | None = None,
        existing_position: PositionRecord | dict[str, Any] | None = None,
        compiled_rules: CompiledMarketRules | None = None,
        now: datetime | None = None,
    ) -> ForecastResult:
        """Reserve quota and forecast using either the 3-model ensemble panel or failover routing."""
        if not self.configured:
            raise LLMError("Connect a primary AI provider first.")
        is_recheck = is_open_position or (existing_position is not None)

        # Route through 3-model blind ensemble panel when enabled and >= 2 providers exist
        if (
            self.settings.enable_ensemble_panel
            and len(self.active_clients) >= 2
            and existing_position is None
        ):
            panel_size = len(self.active_clients)
            panel = EnsemblePanel(
                self.active_clients,
                settings=self.settings,
                reserve_quota_fn=self.reserve_quota,
                release_quota_fn=self.release_quota,
            )
            # Acquire all blind votes together and hold them through an optional supervisor call.
            await self.reserve_quota(calls=panel_size, is_open_position=is_recheck)
            try:
                result = await panel.forecast(
                    market,
                    research,
                    orderbook=orderbook,
                    compiled_rules=compiled_rules,
                    is_open_position=is_recheck,
                    now=now,
                )
                self._record_success(result)
                return result
            except LLMQuotaExceededError:
                raise
            except LLMError as exc:
                self._record_failure(type(exc).__name__)
                raise
            finally:
                await self.release_quota(calls=panel_size)

        await self.reserve_quota(calls=1, estimated_cost_usd=0.0, is_open_position=is_recheck)
        shrinkage = (
            self.settings.llm_prior_shrinkage
            if prior_shrinkage is None
            else prior_shrinkage
        )

        errors: list[tuple[str, Exception]] = []
        try:
            for idx, client in enumerate(self.active_clients):
                try:
                    result = await client.forecast(
                        market,
                        research,
                        prior_shrinkage=shrinkage,
                        orderbook=orderbook,
                        existing_position=existing_position,
                    )
                    result.used_fallback = idx > 0
                    if compiled_rules is not None and not result.rules_hash:
                        result.rules_hash = compiled_rules.rules_hash
                    self._record_success(result)
                    return result
                except (LLMError, httpx.HTTPError) as exc:
                    errors.append((client.provider_name, exc))
                    logger.warning(
                        "LLM slot %d (%s/%s) failed: %s",
                        idx,
                        client.provider_name,
                        client.model_name,
                        type(exc).__name__,
                    )
        finally:
            await self.release_quota(calls=1, estimated_cost_usd=0.0)

        if len(errors) == 1:
            self._record_failure(type(errors[0][1]).__name__)
            raise LLMError(
                f"Primary LLM failed with no fallback configured: {self.last_error}"
            ) from None

        summary = ", ".join(f"{name}({type(exc).__name__})" for name, exc in errors)
        msg = f"All configured LLM slots failed: {summary}"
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
            "tertiary_provider": self.tertiary.provider_name if self.tertiary else None,
            "tertiary_model": self.tertiary.model_name if self.tertiary else None,
            "ensemble_enabled": self.settings.enable_ensemble_panel,
            "active_slot_count": len(self.active_clients),
            "last_call_at": self.last_call_at.isoformat() if self.last_call_at else None,
            "last_call_ok": self.last_call_ok,
            "last_error": self.last_error,
            "last_provider": self.last_provider,
            "last_model": self.last_model,
            "last_used_fallback": self.last_used_fallback,
            "last_latency_ms": self.last_latency_ms,
        }
