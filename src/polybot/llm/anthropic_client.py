"""Anthropic Messages API adapter with forced tool_use structured output and text fallback."""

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
from polybot.llm.prompts import FORECAST_JSON_SCHEMA, build_forecast_messages
from polybot.models import (
    ForecastResult,
    MarketCandidate,
    OrderBookSnapshot,
    PositionRecord,
    ResearchBundle,
)

ANTHROPIC_VERSION = "2023-06-01"
TOOL_NAME = "submit_forecast"


class AnthropicLLMClient(LLMClient):
    """Async adapter for Anthropic's Messages API using forced tool_use JSON output."""

    def __init__(
        self,
        *,
        api_key: str,
        model: str = "claude-sonnet-4-5",
        base_url: str = "https://api.anthropic.com",
        provider_name: str = "anthropic",
        timeout_seconds: float = 45.0,
        max_tokens: int = 1200,
        max_retries: int = 3,
        retry_initial_seconds: float = 0.25,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        self._api_key = api_key.strip()
        self.model_name = model
        self.base_url = base_url.rstrip("/")
        self.provider_name = provider_name
        self.timeout_seconds = timeout_seconds
        self.max_tokens = max_tokens
        self.max_retries = max_retries
        self.retry_initial_seconds = retry_initial_seconds
        self._owns_client = http_client is None
        self._client = http_client or httpx.AsyncClient(timeout=timeout_seconds)

    async def aclose(self) -> None:
        if self._owns_client:
            await self._client.aclose()

    def _endpoint(self) -> str:
        if self.base_url.endswith("/v1/messages"):
            return self.base_url
        if self.base_url.endswith("/v1"):
            return f"{self.base_url}/messages"
        return f"{self.base_url}/v1/messages"

    def _headers(self) -> dict[str, str]:
        return {
            "Content-Type": "application/json",
            "x-api-key": self._api_key,
            "anthropic-version": ANTHROPIC_VERSION,
        }

    async def _post_payload(self, payload: dict[str, Any]) -> dict[str, Any]:
        url = self._endpoint()

        async def _attempt() -> dict[str, Any]:
            resp = await self._client.post(url, headers=self._headers(), json=payload)
            if resp.status_code in TRANSIENT_HTTP_STATUSES or resp.status_code == 529:
                log_sanitized_http_error(self.provider_name, url, resp.status_code)
                raise LLMTransientError(f"Anthropic transient HTTP {resp.status_code}")
            if resp.status_code in (400, 422):
                log_sanitized_http_error(self.provider_name, url, resp.status_code)
                raise LLMRequestRejectedError(
                    f"Anthropic rejected request ({resp.status_code})",
                    status_code=resp.status_code,
                )
            if resp.status_code >= 400:
                log_sanitized_http_error(self.provider_name, url, resp.status_code)
                raise LLMError(f"Anthropic HTTP {resp.status_code}")
            try:
                data = resp.json()
            except ValueError as exc:
                raise LLMParseError("Invalid JSON envelope from Anthropic") from exc
            if not isinstance(data, dict):
                raise LLMParseError("Expected JSON object envelope from Anthropic")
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
            schema=FORECAST_JSON_SCHEMA,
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
        active_schema = schema or FORECAST_JSON_SCHEMA
        tool_payload: dict[str, Any] = {
            "model": self.model_name,
            "max_tokens": self.max_tokens,
            "temperature": 0.1,
            "system": system_prompt,
            "messages": [{"role": "user", "content": user_prompt}],
            "tools": [
                {
                    "name": TOOL_NAME,
                    "description": "Submit the calibrated Polymarket probability forecast.",
                    "input_schema": active_schema,
                }
            ],
            "tool_choice": {"type": "tool", "name": TOOL_NAME},
        }
        plain_payload: dict[str, Any] = {
            "model": self.model_name,
            "max_tokens": self.max_tokens,
            "temperature": 0.1,
            "system": system_prompt,
            "messages": [{"role": "user", "content": user_prompt}],
        }

        start = time.monotonic()
        try:
            data = await self._post_payload(tool_payload)
        except LLMRequestRejectedError:
            data = await self._post_payload(plain_payload)
        latency_ms = int((time.monotonic() - start) * 1000)

        content_blocks = data.get("content")
        if not isinstance(content_blocks, list) or not content_blocks:
            raise LLMParseError("Anthropic response missing content blocks")

        extracted: dict[str, Any] | str | None = None
        text_parts: list[str] = []
        for block in content_blocks:
            if not isinstance(block, dict):
                continue
            if block.get("type") == "tool_use" and isinstance(block.get("input"), dict):
                extracted = block["input"]
                break
            if block.get("type") == "text" and isinstance(block.get("text"), str):
                text_parts.append(block["text"])

        if extracted is None:
            joined = "\n".join(text_parts).strip()
            if not joined:
                raise LLMParseError("Anthropic response had neither tool_use nor text content")
            extracted = joined

        usage = data.get("usage") if isinstance(data.get("usage"), dict) else {}
        prompt_tokens = int(usage.get("input_tokens", 0) or 0)
        completion_tokens = int(usage.get("output_tokens", 0) or 0)
        estimated_cost = estimate_llm_cost_usd(self.model_name, prompt_tokens, completion_tokens)

        return parse_forecast_payload(
            extracted,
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
