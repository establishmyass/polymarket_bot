"""Resilient parser for structured and free-form LLM forecast responses."""

from __future__ import annotations

import json
import re
from collections.abc import Collection
from typing import Any

from polybot.llm.base import (
    LLMParseError,
    apply_log_odds_shrinkage,
    clamp_confidence,
    clamp_probability,
)
from polybot.models import ForecastResult, OutcomeSide, WhyBullet

_THINK_BLOCK_RE = re.compile(r"<think>.*?</think>", flags=re.IGNORECASE | re.DOTALL)
_UNCLOSED_THINK_RE = re.compile(r"^\s*<think>.*?(?=\{)", flags=re.IGNORECASE | re.DOTALL)
_CODE_FENCE_RE = re.compile(r"```(?:json|JSON)?\s*(.*?)```", flags=re.DOTALL)

_VALID_ACTIONS = frozenset({"BUY_YES", "BUY_NO", "HOLD", "EXIT", "SKIP"})


def strip_thinking_and_fences(raw_text: str) -> str:
    """Strip ``<think>...</think>`` reasoning blocks and markdown code fences."""
    if not raw_text:
        return ""
    cleaned = _THINK_BLOCK_RE.sub("", raw_text)
    cleaned = _UNCLOSED_THINK_RE.sub("", cleaned)
    fence_match = _CODE_FENCE_RE.search(cleaned)
    if fence_match:
        cleaned = fence_match.group(1)
    cleaned = cleaned.strip()

    # Extract balanced top-level JSON object if surrounding prose remains
    if not (cleaned.startswith("{") and cleaned.endswith("}")):
        extracted = _extract_first_json_object(cleaned)
        if extracted is not None:
            return extracted
    return cleaned


def _extract_first_json_object(text: str) -> str | None:
    start = text.find("{")
    if start == -1:
        return None
    depth = 0
    in_string = False
    escape = False
    for idx in range(start, len(text)):
        ch = text[idx]
        if in_string:
            if escape:
                escape = False
            elif ch == "\\":
                escape = True
            elif ch == '"':
                in_string = False
            continue
        if ch == '"':
            in_string = True
        elif ch == "{":
            depth += 1
        elif ch == "}":
            depth -= 1
            if depth == 0:
                return text[start : idx + 1]
    return None


def _coerce_float(value: Any, *, field_name: str) -> float:
    if isinstance(value, bool) or value is None:
        raise LLMParseError(f"Missing or invalid numeric field '{field_name}'")
    try:
        return float(value)
    except (TypeError, ValueError) as exc:
        raise LLMParseError(f"Non-numeric field '{field_name}': {value!r}") from exc


def _normalize_side(raw_side: Any, action: str) -> OutcomeSide | None:
    if isinstance(raw_side, str):
        upper = raw_side.strip().upper()
        if upper == "YES":
            return OutcomeSide.YES
        if upper == "NO":
            return OutcomeSide.NO
    if action == "BUY_YES":
        return OutcomeSide.YES
    if action == "BUY_NO":
        return OutcomeSide.NO
    return None


def _normalize_action(raw_action: Any) -> str:
    if isinstance(raw_action, str):
        upper = raw_action.strip().upper()
        if upper in _VALID_ACTIONS:
            return upper
    return "SKIP"


def _parse_why_bullets(raw_bullets: Any, valid_ids: set[int]) -> list[WhyBullet]:
    if not isinstance(raw_bullets, list):
        return []
    bullets: list[WhyBullet] = []
    for item in raw_bullets:
        if isinstance(item, str):
            text = item.strip()
            if text:
                bullets.append(WhyBullet(text=text, sources=[]))
            continue
        if not isinstance(item, dict):
            continue
        text = str(item.get("text", "")).strip()
        if not text:
            continue
        raw_sources = item.get("sources", [])
        filtered_sources: list[int] = []
        if isinstance(raw_sources, list):
            for src in raw_sources:
                if isinstance(src, bool):
                    continue
                try:
                    sid = int(src)
                except (TypeError, ValueError):
                    continue
                if sid in valid_ids and sid not in filtered_sources:
                    filtered_sources.append(sid)
        bullets.append(WhyBullet(text=text, sources=filtered_sources))
    return bullets


def _parse_str_list(raw_list: Any) -> list[str]:
    if not isinstance(raw_list, list):
        return []
    return [str(item).strip() for item in raw_list if str(item).strip()]


def parse_forecast_payload(
    raw_payload: str | dict[str, Any],
    *,
    market_price_yes: float,
    valid_snippet_ids: Collection[int],
    prior_shrinkage: float = 0.35,
    provider_name: str = "",
    model_name: str = "",
    prompt_tokens: int = 0,
    completion_tokens: int = 0,
    estimated_cost_usd: float = 0.0,
    latency_ms: int = 0,
    used_fallback: bool = False,
) -> ForecastResult:
    """Parse raw text or structured JSON dict into a validated, calibrated ``ForecastResult``."""
    if isinstance(raw_payload, dict):
        data = raw_payload
    elif isinstance(raw_payload, str):
        cleaned = strip_thinking_and_fences(raw_payload)
        if not cleaned:
            raise LLMParseError("Empty LLM response after stripping thinking/fences")
        try:
            parsed = json.loads(cleaned)
        except json.JSONDecodeError as exc:
            raise LLMParseError(f"Malformed JSON from LLM: {exc}") from exc
        if not isinstance(parsed, dict):
            raise LLMParseError("Expected top-level JSON object from LLM")
        data = parsed
    else:
        raise LLMParseError(f"Unsupported payload type: {type(raw_payload).__name__}")

    raw_prob_val = data.get("raw_probability_yes", data.get("probability_yes"))
    raw_prob = clamp_probability(_coerce_float(raw_prob_val, field_name="raw_probability_yes"))
    calibrated_prob = apply_log_odds_shrinkage(raw_prob, market_price_yes, prior_shrinkage)

    conf_val = data.get("confidence", 0.5)
    confidence = clamp_confidence(_coerce_float(conf_val, field_name="confidence"))

    action = _normalize_action(data.get("recommended_action", "SKIP"))
    side = _normalize_side(data.get("recommended_side"), action)

    valid_id_set = {int(i) for i in valid_snippet_ids if int(i) >= 1}
    why_bullets = _parse_why_bullets(data.get("why_bullets"), valid_id_set)
    key_risks = _parse_str_list(data.get("key_risks"))
    invalidation_triggers = _parse_str_list(data.get("invalidation_triggers"))

    return ForecastResult(
        raw_probability_yes=raw_prob,
        calibrated_probability_yes=calibrated_prob,
        confidence=confidence,
        recommended_side=side,
        recommended_action=action,
        why_bullets=why_bullets,
        key_risks=key_risks,
        invalidation_triggers=invalidation_triggers,
        provider_name=provider_name,
        model_name=model_name,
        prompt_tokens=max(0, int(prompt_tokens)),
        completion_tokens=max(0, int(completion_tokens)),
        estimated_cost_usd=max(0.0, float(estimated_cost_usd)),
        latency_ms=max(0, int(latency_ms)),
        used_fallback=used_fallback,
    )
