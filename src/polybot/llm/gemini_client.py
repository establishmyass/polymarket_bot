"""Google Gemini GenerateContent adapter using x-goog-api-key header and responseSchema."""

from __future__ import annotations

import time
from typing import Any

import httpx

from polybot.llm.base import (
    TRANSIENT_HTTP_STATUSES,
    LLMClient,
    LLMError,
    LLMParseError,
    LLMRequestRejectedError,
    LLMTransientError,
    estimate_llm_cost_usd,
    log_sanitized_http_error,
    run_with_retries,
)
from polybot.llm.parser import parse_forecast_payload
from polybot.llm.prompts import GEMINI_FORECAST_SCHEMA, build_forecast_messages
from polybot.models import (
    ForecastResult,
    MarketCandidate,
    OrderBookSnapshot,
    PositionRecord,
    ResearchBundle,
)


class GeminiLLMClient(LLMClient):
    """Async adapter for Gemini API passing API key strictly via ``x-goog-api-key`` header."""

    def __init__(
        self,
        *,
        api_key: str,
        model: str = "gemini-2.5-pro",
        base_url: str = "https://generativelanguage.googleapis.com",
        provider_name: str = "gemini",
        timeout_seconds: float = 45.0,
        max_retries: int = 3,
        retry_initial_seconds: float = 0.25,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        self._api_key = api_key.strip()
        self.model_name = model
        self.base_url = base_url.rstrip("/")
        self.provider_name = provider_name
        self.timeout_seconds = timeout_seconds
        self.max_retries = max_retries
        self.retry_initial_seconds = retry_initial_seconds
        self._owns_client = http_client is None
        self._client = http_client or httpx.AsyncClient(timeout=timeout_seconds)

    async def aclose(self) -> None:
        if self._owns_client:
            await self._client.aclose()

    def _endpoint(self) -> str:
        # Never append ?key=... to the URL; pass via x-goog-api-key header instead.
        model_path = (
            self.model_name if self.model_name.startswith("models/") else f"models/{self.model_name}"
        )
        return f"{self.base_url}/v1beta/{model_path}:generateContent"

    def _headers(self) -> dict[str, str]:
        return {
            "Content-Type": "application/json",
            "x-goog-api-key": self._api_key,
        }

    async def _post_payload(self, payload: dict[str, Any]) -> dict[str, Any]:
        url = self._endpoint()

        async def _attempt() -> dict[str, Any]:
            resp = await self._client.post(url, headers=self._headers(), json=payload)
            if resp.status_code in TRANSIENT_HTTP_STATUSES:
                log_sanitized_http_error(self.provider_name, url, resp.status_code)
                raise LLMTransientError(f"Gemini transient HTTP {resp.status_code}")
            if resp.status_code in (400, 422):
                log_sanitized_http_error(self.provider_name, url, resp.status_code)
                raise LLMRequestRejectedError(
                    f"Gemini rejected request ({resp.status_code})",
                    status_code=resp.status_code,
                )
            if resp.status_code >= 400:
                log_sanitized_http_error(self.provider_name, url, resp.status_code)
                raise LLMError(f"Gemini HTTP {resp.status_code}")
            try:
                data = resp.json()
            except ValueError as exc:
                raise LLMParseError("Invalid JSON envelope from Gemini") from exc
            if not isinstance(data, dict):
                raise LLMParseError("Expected JSON object envelope from Gemini")
            return data

        return await run_with_retries(
            _attempt,
            max_attempts=self.max_retries,
            retry_initial_seconds=self.retry_initial_seconds,
        )

    async def forecast(
        self,
        market: MarketCandidate,
        research: ResearchBundle,
        *,
        prior_shrinkage: float = 0.35,
        orderbook: OrderBookSnapshot | None = None,
        existing_position: PositionRecord | dict[str, Any] | None = None,
    ) -> ForecastResult:
        system_prompt, user_prompt = build_forecast_messages(
            market,
            research,
            orderbook=orderbook,
            existing_position=existing_position,
        )
        return await self.forecast_custom_messages(
            system_prompt,
            user_prompt,
            market=market,
            research=research,
            prior_shrinkage=prior_shrinkage,
        )

    async def forecast_custom_messages(
        self,
        system_prompt: str,
        user_prompt: str,
        *,
        market: MarketCandidate,
        research: ResearchBundle,
        prior_shrinkage: float = 0.35,
        schema: dict[str, Any] | None = None,
        blind_mode: bool = False,
    ) -> ForecastResult:
        schema_payload: dict[str, Any] = {
            "systemInstruction": {"parts": [{"text": system_prompt}]},
            "contents": [{"role": "user", "parts": [{"text": user_prompt}]}],
            "generationConfig": {
                "temperature": 0.1,
                "responseMimeType": "application/json",
                "responseSchema": GEMINI_FORECAST_SCHEMA,
            },
        }
        fallback_payload: dict[str, Any] = {
            "systemInstruction": {"parts": [{"text": system_prompt}]},
            "contents": [{"role": "user", "parts": [{"text": user_prompt}]}],
            "generationConfig": {
                "temperature": 0.1,
                "responseMimeType": "application/json",
            },
        }

        start = time.monotonic()
        try:
            data = await self._post_payload(schema_payload)
        except LLMRequestRejectedError:
            data = await self._post_payload(fallback_payload)
        latency_ms = int((time.monotonic() - start) * 1000)

        candidates = data.get("candidates")
        if not isinstance(candidates, list) or not candidates:
            raise LLMParseError("Gemini response missing candidates")
        content = candidates[0].get("content", {}) if isinstance(candidates[0], dict) else {}
        parts = content.get("parts") if isinstance(content, dict) else None
        if not isinstance(parts, list) or not parts:
            raise LLMParseError("Gemini response missing content parts")

        text = "\n".join(
            str(part.get("text", "")) for part in parts if isinstance(part, dict) and part.get("text")
        ).strip()
        if not text:
            raise LLMParseError("Gemini response contained empty text")

        usage = data.get("usageMetadata") if isinstance(data.get("usageMetadata"), dict) else {}
        prompt_tokens = int(usage.get("promptTokenCount", 0) or 0)
        completion_tokens = int(usage.get("candidatesTokenCount", 0) or 0)
        estimated_cost = estimate_llm_cost_usd(self.model_name, prompt_tokens, completion_tokens)

        return parse_forecast_payload(
            text,
            market_price_yes=0.5 if blind_mode else market.yes_price,
            valid_snippet_ids=[s.id for s in research.snippets],
            prior_shrinkage=0.0 if blind_mode else prior_shrinkage,
            provider_name=self.provider_name,
            model_name=self.model_name,
            prompt_tokens=prompt_tokens,
            completion_tokens=completion_tokens,
            estimated_cost_usd=estimated_cost,
            latency_ms=latency_ms,
            rules_hash=market.rules_hash,
        )
