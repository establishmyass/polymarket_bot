"""Resilient parser for structured and free-form LLM forecast responses with strict numeric guards."""

from __future__ import annotations

import json
import re
from collections.abc import Collection
from typing import Any

from polybot.llm.base import (
    LLMParseError,
    apply_log_odds_shrinkage,
    clamp_probability,
    validate_confidence,
    validate_probability,
)
from polybot.models import ForecastResult, OutcomeSide, WhyBullet

_THINK_BLOCK_RE = re.compile(r"<think>.*?</think>", flags=re.IGNORECASE | re.DOTALL)
_UNCLOSED_THINK_RE = re.compile(r"^\s*<think>.*?(?=\{)", flags=re.IGNORECASE | re.DOTALL)
_CODE_FENCE_RE = re.compile(r"```(?:json|JSON)?\s*(.*?)```", flags=re.DOTALL)

_VALID_ACTIONS = frozenset({"BUY_YES", "BUY_NO", "HOLD", "EXIT", "SKIP"})
_ABSTAIN_ALIASES = frozenset({"SKIP", "ABSTAIN", "NO_BET", "PASS", "NONE"})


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


def _normalize_side(raw_side: Any, action: str) -> OutcomeSide | None:
    if action in ("SKIP", "HOLD", "EXIT"):
        return None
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


def _normalize_action(
    raw_action: Any,
    *,
    raw_prob: float,
    market_price_yes: float,
    action_provided: bool,
) -> tuple[str, str]:
    """Normalize model action and return ``(action, abstain_code)``."""
    if not action_provided or raw_action is None:
        if raw_prob > market_price_yes + 1e-6:
            return "BUY_YES", ""
        if raw_prob < market_price_yes - 1e-6:
            return "BUY_NO", ""
        return "SKIP", "model_skip"

    if isinstance(raw_action, str):
        upper = raw_action.strip().upper()
        if upper in _ABSTAIN_ALIASES:
            return "SKIP", "model_skip"
        if upper in _VALID_ACTIONS:
            return upper, ""
    return "SKIP", "invalid_action"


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
                if isinstance(src, bool) or not isinstance(src, (int, str)):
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


def collect_valid_cited_ids(forecast: ForecastResult) -> list[int]:
    """Return sorted unique cited snippet IDs present across why_bullets and role_votes."""
    ids: set[int] = set()
    for bullet in forecast.why_bullets:
        for sid in bullet.sources:
            if sid >= 1:
                ids.add(int(sid))
    for vote in forecast.role_votes:
        for sid in vote.cited_source_ids:
            if sid >= 1:
                ids.add(int(sid))
    return sorted(ids)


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
    rules_hash: str = "",
) -> ForecastResult:
    """Parse raw text or structured JSON dict into a validated, calibrated ``ForecastResult``.

    Out-of-range probabilities (e.g. ``61`` or ``1.25``) or ``NaN``/missing probabilities are
    NEVER silently clamped into actionable forecasts; they produce ``recommended_action='SKIP'``
    with ``abstain_code='invalid_probability'``.
    """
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

    safe_mkt = clamp_probability(market_price_yes)
    valid_id_set = {int(i) for i in valid_snippet_ids if int(i) >= 1}
    why_bullets = _parse_why_bullets(data.get("why_bullets"), valid_id_set)
    key_risks = _parse_str_list(data.get("key_risks"))
    invalidation_triggers = _parse_str_list(data.get("invalidation_triggers"))

    raw_prob_val = data.get("raw_probability_yes", data.get("probability_yes"))
    prob_ok, valid_prob = validate_probability(raw_prob_val)
    if not prob_ok or valid_prob is None:
        return ForecastResult(
            raw_probability_yes=safe_mkt,
            calibrated_probability_yes=safe_mkt,
            confidence=0.0,
            recommended_side=None,
            recommended_action="SKIP",
            abstain_code="invalid_probability",
            rules_hash=rules_hash,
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

    conf_val = data.get("confidence", 0.5)
    conf_ok, valid_conf = validate_confidence(conf_val)
    if not conf_ok or valid_conf is None:
        return ForecastResult(
            raw_probability_yes=valid_prob,
            calibrated_probability_yes=safe_mkt,
            confidence=0.0,
            recommended_side=None,
            recommended_action="SKIP",
            abstain_code="invalid_confidence",
            rules_hash=rules_hash,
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

    calibrated_prob = apply_log_odds_shrinkage(valid_prob, safe_mkt, prior_shrinkage)

    rule_veto = bool(data.get("rule_veto") is True)
    action_provided = "recommended_action" in data and data.get("recommended_action") is not None
    action, abstain_code = _normalize_action(
        data.get("recommended_action"),
        raw_prob=valid_prob,
        market_price_yes=safe_mkt,
        action_provided=action_provided,
    )
    explicit_abstain = str(data.get("abstain_code") or "").strip()
    if rule_veto:
        action = "SKIP"
        abstain_code = "rule_veto"
    elif explicit_abstain:
        abstain_code = explicit_abstain
        if action in ("BUY_YES", "BUY_NO"):
            action = "SKIP"

    side = _normalize_side(data.get("recommended_side"), action)

    return ForecastResult(
        raw_probability_yes=valid_prob,
        calibrated_probability_yes=calibrated_prob,
        confidence=valid_conf,
        recommended_side=side,
        recommended_action=action,
        abstain_code=abstain_code,
        rules_hash=rules_hash,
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
