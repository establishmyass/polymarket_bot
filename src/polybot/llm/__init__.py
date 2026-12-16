"""Multi-provider calibrated LLM forecaster package."""

from polybot.llm.anthropic_client import AnthropicLLMClient
from polybot.llm.base import (
    LLMClient,
    LLMError,
    LLMParseError,
    LLMQuotaExceededError,
    LLMRequestRejectedError,
    LLMTransientError,
    apply_log_odds_shrinkage,
    clamp_confidence,
    clamp_probability,
    estimate_llm_cost_usd,
)
from polybot.llm.cli_oauth_clients import (
    AntigravityOAuthLLMClient,
    ClaudeOAuthLLMClient,
    CodexOAuthLLMClient,
)
from polybot.llm.gemini_client import GeminiLLMClient
from polybot.llm.openai_compat import OpenAICompatLLMClient
from polybot.llm.parser import parse_forecast_payload, strip_thinking_and_fences
from polybot.llm.prompts import (
    FORECAST_JSON_SCHEMA,
    GEMINI_FORECAST_SCHEMA,
    SYSTEM_PROMPT,
    build_forecast_messages,
)
from polybot.llm.router import FallbackLLMRouter, build_llm_client

__all__ = [
    "AnthropicLLMClient",
    "AntigravityOAuthLLMClient",
    "ClaudeOAuthLLMClient",
    "CodexOAuthLLMClient",
    "FORECAST_JSON_SCHEMA",
    "FallbackLLMRouter",
    "GEMINI_FORECAST_SCHEMA",
    "GeminiLLMClient",
    "LLMClient",
    "LLMError",
    "LLMParseError",
    "LLMQuotaExceededError",
    "LLMRequestRejectedError",
    "LLMTransientError",
    "OpenAICompatLLMClient",
    "SYSTEM_PROMPT",
    "apply_log_odds_shrinkage",
    "build_forecast_messages",
    "build_llm_client",
    "clamp_confidence",
    "clamp_probability",
    "estimate_llm_cost_usd",
    "parse_forecast_payload",
    "strip_thinking_and_fences",
]
