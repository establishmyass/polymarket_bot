"""Shared LLM client interfaces, calibration math, cost estimation, and retry helpers."""

from __future__ import annotations

import logging
import math
from abc import ABC, abstractmethod
from collections.abc import Awaitable, Callable
from typing import Any
from urllib.parse import urlsplit

import httpx
from tenacity import (
    AsyncRetrying,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential_jitter,
)

from polybot.config import sanitize_url
from polybot.endpoints import local_host
from polybot.models import (
    ForecastResult,
    MarketCandidate,
    OrderBookSnapshot,
    PositionRecord,
    ResearchBundle,
)

logger = logging.getLogger(__name__)

PROB_MIN = 0.001
PROB_MAX = 0.999

TRANSIENT_HTTP_STATUSES = frozenset({408, 429, 500, 502, 503, 504})

# Approximate USD per 1M tokens: (input_per_1m, output_per_1m)
_MODEL_PRICING_PER_1M: tuple[tuple[str, tuple[float, float]], ...] = (
    ("gpt-4o-mini", (0.15, 0.60)),
    ("gpt-4o", (2.50, 10.00)),
    ("gpt-4.1-mini", (0.40, 1.60)),
    ("gpt-4.1-nano", (0.10, 0.40)),
    ("gpt-4.1", (2.00, 8.00)),
    ("o4-mini", (1.10, 4.40)),
    ("o3-mini", (1.10, 4.40)),
    ("o3", (2.00, 8.00)),
    ("claude-3-5-haiku", (0.80, 4.00)),
    ("claude-haiku", (0.80, 4.00)),
    ("claude-sonnet", (3.00, 15.00)),
    ("claude-3-5-sonnet", (3.00, 15.00)),
    ("claude-3-7-sonnet", (3.00, 15.00)),
    ("claude-opus", (15.00, 75.00)),
    ("gemini-2.5-flash", (0.15, 0.60)),
    ("gemini-2.0-flash", (0.10, 0.40)),
    ("gemini-2.5-pro", (1.25, 10.00)),
    ("deepseek-reasoner", (0.55, 2.19)),
    ("deepseek-chat", (0.27, 1.10)),
    ("llama", (0.0, 0.0)),
    ("qwen", (0.0, 0.0)),
    ("mistral", (0.0, 0.0)),
    ("ollama", (0.0, 0.0)),
)


class LLMError(Exception):
    """Base error raised by LLM adapters and router."""


class LLMTransientError(LLMError):
    """Retryable transport or upstream rate-limit/5xx error."""


class LLMRequestRejectedError(LLMError):
    """Non-retryable 4xx schema or payload rejection from upstream API."""

    def __init__(self, message: str, *, status_code: int = 400) -> None:
        super().__init__(message)
        self.status_code = status_code


class LLMParseError(LLMError):
    """Raised when LLM output cannot be parsed into a valid ForecastResult."""


class LLMQuotaExceededError(LLMError):
    """Raised when daily LLM call or USD budget cap is exhausted."""


def clamp_probability(prob: float, *, low: float = PROB_MIN, high: float = PROB_MAX) -> float:
    """Clamp a probability safely away from 0 and 1."""
    if math.isnan(prob) or math.isinf(prob):
        return 0.5
    return max(low, min(high, float(prob)))


def validate_probability(value: Any) -> tuple[bool, float | None]:
    """Strictly validate a raw model probability in [0.0, 1.0] without silently clamping bad numbers."""
    if isinstance(value, bool) or value is None:
        return False, None
    try:
        num = float(value)
    except (TypeError, ValueError):
        return False, None
    if not math.isfinite(num) or num < 0.0 or num > 1.0:
        return False, None
    return True, clamp_probability(num)


def validate_confidence(value: Any) -> tuple[bool, float | None]:
    """Strictly validate a raw model confidence in [0.0, 1.0]."""
    if isinstance(value, bool) or value is None:
        return False, None
    try:
        num = float(value)
    except (TypeError, ValueError):
        return False, None
    if not math.isfinite(num) or num < 0.0 or num > 1.0:
        return False, None
    return True, num


def clamp_confidence(conf: float) -> float:
    """Clamp model confidence to [0.0, 1.0]."""
    if math.isnan(conf) or math.isinf(conf):
        return 0.0
    return max(0.0, min(1.0, float(conf)))


def logit(prob: float) -> float:
    """Compute numerically stable log-odds for a probability."""
    p = clamp_probability(prob)
    return math.log(p / (1.0 - p))


def sigmoid(x: float) -> float:
    """Compute numerically stable logistic sigmoid."""
    if x >= 0.0:
        z = math.exp(-min(x, 60.0))
        return 1.0 / (1.0 + z)
    z = math.exp(max(x, -60.0))
    return z / (1.0 + z)


def platt_extremize(prob: float, alpha: float = 1.25) -> float:
    """Apply Platt log-odds extremization: ``sigmoid(alpha * logit(p))``."""
    safe_alpha = max(0.1, float(alpha))
    return clamp_probability(sigmoid(safe_alpha * logit(prob)))


def effective_market_blend_weight(
    base_weight_ai: float,
    *,
    disagreement_std: float = 0.0,
    liquidity_usd: float = 25_000.0,
) -> float:
    """Scale AI blend weight down automatically with cross-model disagreement and market liquidity."""
    base = max(0.0, min(1.0, float(base_weight_ai)))
    dis_factor = 1.0 / (1.0 + 2.0 * max(0.0, float(disagreement_std)))
    liq = max(0.0, float(liquidity_usd))
    if liq <= 250_000.0:
        liq_factor = 1.0
    else:
        # Ultra-liquid markets anchor harder to market midpoint
        excess = math.log10(liq / 250_000.0)
        liq_factor = max(0.50, 1.0 / (1.0 + 0.35 * excess))
    return max(0.0, min(base, base * dis_factor * liq_factor))


def blend_with_market_prior(
    p_ai_ext: float,
    p_market_mid: float,
    *,
    weight_ai: float = 0.30,
    disagreement_std: float = 0.0,
    liquidity_usd: float = 25_000.0,
    dispute_hazard: float = 0.01,
) -> tuple[float, float]:
    """Blend extremized AI probability with live market midpoint in log-odds space and apply dispute shrink.

    ``logit(p_blend) = (1 - lambda_eff) * logit(p_mkt) + lambda_eff * logit(p_ext)``
    followed by linear dispute-hazard shrinkage toward 0.50.
    Returns ``(p_final, lambda_eff)``.
    """
    lam = effective_market_blend_weight(
        weight_ai,
        disagreement_std=disagreement_std,
        liquidity_usd=liquidity_usd,
    )
    logit_blend = (1.0 - lam) * logit(p_market_mid) + lam * logit(p_ai_ext)
    p_blend = clamp_probability(sigmoid(logit_blend))
    hazard = max(0.0, min(0.5, float(dispute_hazard)))
    p_final = clamp_probability(p_blend * (1.0 - hazard) + 0.50 * hazard)
    return p_final, lam


def apply_log_odds_shrinkage(
    raw_prob_yes: float,
    market_price_yes: float,
    shrinkage: float,
) -> float:
    """Shrink raw AI probability toward the market prior in log-odds space.

    ``logit(p_cal) = (1 - a) * logit(p_raw) + a * logit(p_mkt)``
    where ``a = clamp(shrinkage, 0.0, 1.0)``.
    """
    a = max(0.0, min(1.0, float(shrinkage)))
    p_raw = clamp_probability(raw_prob_yes)
    p_mkt = clamp_probability(market_price_yes)

    logit_raw = math.log(p_raw / (1.0 - p_raw))
    logit_mkt = math.log(p_mkt / (1.0 - p_mkt))
    logit_cal = (1.0 - a) * logit_raw + a * logit_mkt
    p_cal = 1.0 / (1.0 + math.exp(-logit_cal))
    return clamp_probability(p_cal)


def estimate_llm_cost_usd(
    model_name: str,
    prompt_tokens: int,
    completion_tokens: int,
    *,
    is_local: bool = False,
) -> float:
    """Estimate call cost in USD from token usage and model name."""
    if is_local or (prompt_tokens <= 0 and completion_tokens <= 0):
        return 0.0
    lower = model_name.strip().lower()
    in_rate, out_rate = (1.00, 3.00)  # conservative fallback for unknown cloud models
    for prefix, rates in _MODEL_PRICING_PER_1M:
        if prefix in lower:
            in_rate, out_rate = rates
            break
    cost = (max(0, prompt_tokens) * in_rate + max(0, completion_tokens) * out_rate) / 1_000_000.0
    return round(cost, 6)


def is_local_endpoint(base_url: str) -> bool:
    """Return True if ``base_url`` targets a local inference server (Ollama/vLLM/llama.cpp)."""
    return local_host(urlsplit(base_url).hostname or "")


async def run_with_retries[T](
    fn: Callable[[], Awaitable[T]],
    *,
    max_attempts: int = 3,
    retry_initial_seconds: float = 0.25,
    retry_max_seconds: float = 4.0,
) -> T:
    """Execute ``fn`` with tenacity jittered retries on transient LLM/network errors."""
    if max_attempts <= 1:
        return await fn()
    async for attempt in AsyncRetrying(
        stop=stop_after_attempt(max_attempts),
        wait=wait_exponential_jitter(
            multiplier=retry_initial_seconds,
            max=retry_max_seconds,
            jitter=retry_initial_seconds,
        ),
        retry=retry_if_exception_type(
            (LLMTransientError, httpx.TimeoutException, httpx.ConnectError, httpx.RemoteProtocolError)
        ),
        reraise=True,
    ):
        with attempt:
            return await fn()
    raise LLMTransientError("Retry loop terminated unexpectedly")


def log_sanitized_http_error(provider: str, url: str, status_code: int) -> None:
    # Providers may echo credentials, prompts or request headers in an error body.
    logger.warning("LLM provider=%s url=%s status=%d", provider, sanitize_url(url), status_code)


class LLMClient(ABC):
    """Abstract base interface for calibrated Polymarket LLM forecasters."""

    provider_name: str
    model_name: str

    @abstractmethod
    async def forecast(
        self,
        market: MarketCandidate,
        research: ResearchBundle,
        *,
        prior_shrinkage: float = 0.35,
        orderbook: OrderBookSnapshot | None = None,
        existing_position: PositionRecord | dict[str, Any] | None = None,
    ) -> ForecastResult:
        """Produce a calibrated ForecastResult for ``market`` given ``research``."""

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
        """Execute a custom role prompt (blind forecaster, rule lawyer, supervisor).

        Adapters override this to send exact system/user envelopes; custom mock LLMClient
        subclasses automatically fall back to ``self.forecast(...)``.
        """
        return await self.forecast(
            market,
            research,
            prior_shrinkage=prior_shrinkage,
        )

    async def aclose(self) -> None:
        """Close owned network resources if any."""
        return None
