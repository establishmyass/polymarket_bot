"""OpenAI-compatible LLM adapter supporting OpenAI, OpenRouter, DeepSeek, Groq, vLLM, Ollama, llama.cpp."""

from __future__ import annotations

import time
from typing import Any

import httpx

from polybot.endpoints import EndpointTransport
from polybot.llm.base import (
    TRANSIENT_HTTP_STATUSES,
    LLMClient,
    LLMError,
    LLMParseError,
    LLMRequestRejectedError,
    LLMTransientError,
    estimate_llm_cost_usd,
    is_local_endpoint,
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


class OpenAICompatLLMClient(LLMClient):
    """Async adapter for OpenAI Chat Completions and compatible local/cloud servers."""

    def __init__(
        self,
        *,
        base_url: str = "https://api.openai.com/v1",
        api_key: str = "",
        model: str = "gpt-4o-mini",
        provider_name: str = "openai_compat",
        timeout_seconds: float = 45.0,
        allow_local: bool = False,
        max_retries: int = 3,
        retry_initial_seconds: float = 0.25,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self._api_key = api_key.strip()
        self.model_name = model
        self.provider_name = provider_name
        self.timeout_seconds = timeout_seconds
        self.max_retries = max_retries
        self.retry_initial_seconds = retry_initial_seconds
        self._owns_client = http_client is None
        self._client = http_client or httpx.AsyncClient(timeout=timeout_seconds, transport=EndpointTransport(allow_local=allow_local))
        self._is_local = is_local_endpoint(self.base_url)

    async def aclose(self) -> None:
        if self._owns_client:
            await self._client.aclose()

    def _endpoint(self) -> str:
        if self.base_url.endswith("/chat/completions"):
            return self.base_url
        return f"{self.base_url}/chat/completions"

    def _headers(self) -> dict[str, str]:
        headers = {"Content-Type": "application/json"}
        if self._api_key:
            headers["Authorization"] = f"Bearer {self._api_key}"
        return headers

    async def _post_payload(self, payload: dict[str, Any]) -> dict[str, Any]:
        url = self._endpoint()

        async def _attempt() -> dict[str, Any]:
            resp = await self._client.post(url, headers=self._headers(), json=payload, follow_redirects=False)
            if resp.status_code in TRANSIENT_HTTP_STATUSES:
                log_sanitized_http_error(self.provider_name, url, resp.status_code)
                raise LLMTransientError(f"Upstream transient HTTP {resp.status_code}")
            if resp.status_code in (400, 404, 422):
                log_sanitized_http_error(self.provider_name, url, resp.status_code)
                raise LLMRequestRejectedError(
                    f"Request rejected ({resp.status_code})",
                    status_code=resp.status_code,
                )
            if resp.status_code >= 400:
                log_sanitized_http_error(self.provider_name, url, resp.status_code)
                raise LLMError(f"OpenAI-compat HTTP {resp.status_code}")
            try:
                data = resp.json()
            except ValueError as exc:
                raise LLMParseError(f"Invalid JSON envelope from {self.provider_name}") from exc
            if not isinstance(data, dict):
                raise LLMParseError("Expected JSON object response envelope")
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
        base_payload: dict[str, Any] = {
            "model": self.model_name,
            "temperature": 0.1,
            "messages": [
                {"role": "system", "content": system_prompt},
                {"role": "user", "content": user_prompt},
            ],
        }

        modes: list[dict[str, Any] | None] = [
            {
                "type": "json_schema",
                "json_schema": {
                    "name": "polymarket_forecast",
                    "strict": True,
                    "schema": active_schema,
                },
            },
            {"type": "json_object"},
            None,
        ]

        start = time.monotonic()
        data: dict[str, Any] | None = None
        last_rejection: LLMRequestRejectedError | None = None
        for response_format in modes:
            payload = dict(base_payload)
            if response_format is not None:
                payload["response_format"] = response_format
            try:
                data = await self._post_payload(payload)
                break
            except LLMRequestRejectedError as exc:
                last_rejection = exc
                continue

        if data is None:
            raise last_rejection or LLMError("OpenAI-compat request failed across all format modes")

        latency_ms = int((time.monotonic() - start) * 1000)

        choices = data.get("choices")
        if not isinstance(choices, list) or not choices:
            raise LLMParseError("OpenAI-compat response missing choices")
        message = choices[0].get("message", {}) if isinstance(choices[0], dict) else {}
        content = message.get("content", "")
        if isinstance(content, list):
            content = "\n".join(
                str(part.get("text", "")) for part in content if isinstance(part, dict)
            )
        if not isinstance(content, str) or not content.strip():
            raise LLMParseError("OpenAI-compat response contained empty message content")

        usage = data.get("usage") if isinstance(data.get("usage"), dict) else {}
        prompt_tokens = int(usage.get("prompt_tokens", 0) or 0)
        completion_tokens = int(usage.get("completion_tokens", 0) or 0)
        estimated_cost = estimate_llm_cost_usd(
            self.model_name,
            prompt_tokens,
            completion_tokens,
            is_local=self._is_local,
        )

        return parse_forecast_payload(
            content,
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
