"""3-Model Blind Superforecaster Panel, Rule Lawyer, Disagreement Supervisor & Market-Prior Blend."""

from __future__ import annotations

import asyncio
import logging
import math
import statistics
import time
from collections.abc import Awaitable, Callable, Sequence
from datetime import datetime
from typing import Any

from polybot.config import Settings
from polybot.llm.base import (
    LLMClient,
    LLMError,
    LLMQuotaExceededError,
    blend_with_market_prior,
    clamp_probability,
    logit,
    platt_extremize,
    sigmoid,
)
from polybot.llm.parser import collect_valid_cited_ids
from polybot.llm.prompts import (
    FORECAST_JSON_SCHEMA,
    RULE_LAWYER_JSON_SCHEMA,
    build_blind_forecaster_messages,
    build_rule_lawyer_messages,
    build_supervisor_messages,
)
from polybot.models import (
    CompiledMarketRules,
    EnsembleRoleVote,
    ForecastResult,
    MarketCandidate,
    OrderBookSnapshot,
    OutcomeSide,
    ResearchBundle,
    WhyBullet,
)

logger = logging.getLogger(__name__)

# Halawi outlier-trimmed log-odds aggregation bounds
_PANEL_PROB_MIN = 0.005
_PANEL_PROB_MAX = 0.995
SUPERVISOR_OVERRIDE_MIN_CONFIDENCE = 0.80
DEFAULT_DISAGREEMENT_TRIGGER_LOGIT = 0.35


def halawi_trimmed_log_odds_mean(probabilities: Sequence[float]) -> tuple[float, float]:
    """Compute Halawi's outlier-trimmed log-odds mean and cross-model log-odds std.

    Each probability is clipped to ``[0.005, 0.995]`` and transformed to log-odds.
    When ``n >= 3``, the single vote furthest from the median receives half weight (``0.5``)
    while all other votes receive weight ``1.0``.
    Returns ``(aggregated_prob, log_odds_std)``.
    """
    if not probabilities:
        return 0.5, 0.0

    logits = [
        logit(clamp_probability(float(p), low=_PANEL_PROB_MIN, high=_PANEL_PROB_MAX))
        for p in probabilities
    ]
    if len(logits) == 1:
        return clamp_probability(sigmoid(logits[0])), 0.0

    med = statistics.median(logits)
    weights = [1.0] * len(logits)
    if len(logits) >= 3:
        furthest_idx = max(range(len(logits)), key=lambda i: abs(logits[i] - med))
        weights[furthest_idx] = 0.5

    weighted_mean = sum(w * x for w, x in zip(weights, logits, strict=True)) / sum(weights)
    mean_unweighted = sum(logits) / len(logits)
    variance = sum((x - mean_unweighted) ** 2 for x in logits) / len(logits)
    std_logit = math.sqrt(max(0.0, variance))
    return clamp_probability(sigmoid(weighted_mean)), std_logit


def _merge_why_bullets(results: Sequence[ForecastResult]) -> list[WhyBullet]:
    seen: set[str] = set()
    merged: list[WhyBullet] = []
    for res in results:
        for bullet in res.why_bullets:
            key = bullet.text.strip().lower()
            if not key or key in seen:
                continue
            seen.add(key)
            merged.append(bullet)
    return merged[:12]


def _merge_str_lists(lists: Sequence[Sequence[str]], *, cap: int = 8) -> list[str]:
    seen: set[str] = set()
    out: list[str] = []
    for lst in lists:
        for item in lst:
            clean = item.strip()
            key = clean.lower()
            if not clean or key in seen:
                continue
            seen.add(key)
            out.append(clean)
            if len(out) >= cap:
                return out
    return out


class EnsemblePanel:
    """Multi-model blind superforecaster panel + Rule Lawyer + Disagreement Supervisor.

    Supports up to 3 configured provider slots (Primary, Fallback/Secondary, Tertiary):
    - Slot 0: Independent **Blind Forecaster** (price-blind outside view + pro/con evidence).
    - Slot 1: **Rule Lawyer / Skeptic** (audits literal rules, clarifications, timezone/disclosure lag,
      and can issue an explicit ``rule_veto``).
    - Slot 2 (when configured): Second independent **Blind Forecaster** (cross-family diversity)
      and **Disagreement Supervisor** (reconciles factual/rule discrepancies, overriding Halawi's
      trimmed log-odds mean ONLY on ``high`` cited confidence).
    """

    def __init__(
        self,
        clients: Sequence[LLMClient],
        *,
        settings: Settings,
        disagreement_trigger_logit: float = DEFAULT_DISAGREEMENT_TRIGGER_LOGIT,
        reserve_quota_fn: Callable[[int, float, bool], Awaitable[Any]] | None = None,
        release_quota_fn: Callable[[int, float], Awaitable[None]] | None = None,
    ) -> None:
        self.clients: list[LLMClient] = list(clients)
        self.settings = settings
        self.disagreement_trigger_logit = max(0.05, float(disagreement_trigger_logit))
        self._reserve_quota_fn = reserve_quota_fn
        self._release_quota_fn = release_quota_fn

    async def _run_role(
        self,
        client: LLMClient,
        role: str,
        system_prompt: str,
        user_prompt: str,
        *,
        market: MarketCandidate,
        research: ResearchBundle,
        schema: dict[str, Any],
        blind_mode: bool,
        is_open_position: bool,
    ) -> tuple[str, ForecastResult]:
        reserved = False
        if self._reserve_quota_fn is not None:
            await self._reserve_quota_fn(1, 0.0, is_open_position)
            reserved = True
        try:
            res = await client.forecast_custom_messages(
                system_prompt,
                user_prompt,
                market=market,
                research=research,
                prior_shrinkage=0.0 if blind_mode else self.settings.llm_prior_shrinkage,
                schema=schema,
                blind_mode=blind_mode,
            )
            return role, res
        finally:
            if reserved and self._release_quota_fn is not None:
                await self._release_quota_fn(1, 0.0)

    async def forecast(
        self,
        market: MarketCandidate,
        research: ResearchBundle,
        *,
        orderbook: OrderBookSnapshot | None = None,
        compiled_rules: CompiledMarketRules | None = None,
        is_open_position: bool = False,
        now: datetime | None = None,
    ) -> ForecastResult:
        """Run the blind superforecaster panel, rule audit, optional supervisor, and market blend."""
        if not self.clients:
            raise LLMError("EnsemblePanel requires at least one configured LLMClient.")

        start_ts = time.monotonic()
        p_mkt_mid = clamp_probability(
            orderbook.mid_price
            if (orderbook is not None and orderbook.mid_price is not None)
            else market.yes_price
        )
        rules_hash = (
            compiled_rules.rules_hash if compiled_rules is not None else (market.rules_hash or "")
        )
        dispute_hazard = (
            compiled_rules.dispute_hazard if compiled_rules is not None else market.dispute_hazard
        )

        blind_sys, blind_user = build_blind_forecaster_messages(
            market,
            research,
            compiled_rules=compiled_rules,
            now=now,
        )
        lawyer_sys, lawyer_user = build_rule_lawyer_messages(
            market,
            research,
            compiled_rules=compiled_rules,
            now=now,
        )

        # Build independent concurrent role tasks
        tasks: list[Awaitable[tuple[str, ForecastResult]]] = [
            self._run_role(
                self.clients[0],
                "blind_forecaster",
                blind_sys,
                blind_user,
                market=market,
                research=research,
                schema=FORECAST_JSON_SCHEMA,
                blind_mode=True,
                is_open_position=is_open_position,
            )
        ]

        if len(self.clients) >= 2:
            tasks.append(
                self._run_role(
                    self.clients[1],
                    "rule_lawyer",
                    lawyer_sys,
                    lawyer_user,
                    market=market,
                    research=research,
                    schema=RULE_LAWYER_JSON_SCHEMA,
                    blind_mode=True,
                    is_open_position=is_open_position,
                )
            )
        if len(self.clients) >= 3:
            tasks.append(
                self._run_role(
                    self.clients[2],
                    "blind_forecaster_2",
                    blind_sys,
                    blind_user,
                    market=market,
                    research=research,
                    schema=FORECAST_JSON_SCHEMA,
                    blind_mode=True,
                    is_open_position=is_open_position,
                )
            )

        raw_outcomes = await asyncio.gather(*tasks, return_exceptions=True)

        role_results: list[tuple[str, ForecastResult]] = []
        errors: list[BaseException] = []
        for outcome in raw_outcomes:
            if isinstance(outcome, LLMQuotaExceededError):
                raise outcome
            if isinstance(outcome, BaseException):
                errors.append(outcome)
                logger.warning("Ensemble role failed: %s", type(outcome).__name__)
                continue
            role_results.append(outcome)

        if not role_results:
            err_types = ", ".join(type(e).__name__ for e in errors)
            raise LLMError(f"All ensemble roles failed ({err_types})")

        role_votes: list[EnsembleRoleVote] = []
        valid_probs: list[float] = []
        valid_confidences: list[float] = []
        rule_vetoed = False
        first_abstain = ""

        for role, res in role_results:
            cited = collect_valid_cited_ids(res)
            is_veto = res.abstain_code == "rule_veto"
            if is_veto:
                rule_vetoed = True
            if res.abstain_code and not first_abstain:
                first_abstain = res.abstain_code

            vote = EnsembleRoleVote(
                role=role,
                provider=res.provider_name,
                model=res.model_name,
                p_raw=res.raw_probability_yes,
                confidence=res.confidence,
                recommended_action=res.recommended_action,
                cited_source_ids=cited,
                rule_veto=is_veto,
                latency_ms=res.latency_ms,
                estimated_cost_usd=res.estimated_cost_usd,
            )
            role_votes.append(vote)

            if res.abstain_code not in ("invalid_probability", "invalid_confidence"):
                valid_probs.append(res.raw_probability_yes)
                valid_confidences.append(res.confidence)

        # Compute Halawi outlier-trimmed log-odds aggregate and disagreement
        if valid_probs:
            p_ai, std_logit = halawi_trimmed_log_odds_mean(valid_probs)
        else:
            p_ai, std_logit = p_mkt_mid, 0.0

        disagreement_std_bounded = min(1.0, round(std_logit, 4))

        # Run Disagreement Supervisor when votes disagree materially (and not already rule-vetoed)
        supervisor_overrode = False
        all_results = [r for _, r in role_results]
        actions_set = {v.recommended_action for v in role_votes}
        need_supervisor = (
            not rule_vetoed
            and len(role_votes) >= 2
            and (
                std_logit >= self.disagreement_trigger_logit
                or ("SKIP" in actions_set and len(actions_set) > 1)
            )
        )
        if need_supervisor:
            supervisor_client = self.clients[2] if len(self.clients) >= 3 else self.clients[0]
            sup_sys, sup_user = build_supervisor_messages(
                market,
                research,
                role_votes,
                compiled_rules=compiled_rules,
                disagreement_std_logit=std_logit,
                now=now,
            )
            try:
                _, sup_res = await self._run_role(
                    supervisor_client,
                    "supervisor",
                    sup_sys,
                    sup_user,
                    market=market,
                    research=research,
                    schema=FORECAST_JSON_SCHEMA,
                    blind_mode=True,
                    is_open_position=is_open_position,
                )
                all_results.append(sup_res)
                sup_cited = collect_valid_cited_ids(sup_res)
                role_votes.append(
                    EnsembleRoleVote(
                        role="supervisor",
                        provider=sup_res.provider_name,
                        model=sup_res.model_name,
                        p_raw=sup_res.raw_probability_yes,
                        confidence=sup_res.confidence,
                        recommended_action=sup_res.recommended_action,
                        cited_source_ids=sup_cited,
                        rule_veto=sup_res.abstain_code == "rule_veto",
                        latency_ms=sup_res.latency_ms,
                        estimated_cost_usd=sup_res.estimated_cost_usd,
                    )
                )
                if sup_res.abstain_code == "rule_veto":
                    rule_vetoed = True
                elif (
                    sup_res.abstain_code == ""
                    and sup_res.recommended_action in ("BUY_YES", "BUY_NO")
                    and sup_res.confidence >= SUPERVISOR_OVERRIDE_MIN_CONFIDENCE
                    and len(sup_cited) > 0
                ):
                    # High cited confidence: supervisor overrides Halawi trimmed mean
                    p_ai = sup_res.raw_probability_yes
                    supervisor_overrode = True
            except LLMQuotaExceededError:
                logger.info("Skipping disagreement supervisor due to daily LLM quota cap")
            except LLMError as exc:
                logger.warning("Disagreement supervisor failed (%s); keeping trimmed mean", type(exc).__name__)

        # Platt extremization + Market-prior log-odds blend + dispute-hazard shrink
        p_extremized = platt_extremize(p_ai, self.settings.platt_extremize_alpha)
        p_blended, _lambda_eff = blend_with_market_prior(
            p_extremized,
            p_mkt_mid,
            weight_ai=self.settings.market_blend_weight_ai,
            disagreement_std=disagreement_std_bounded,
            liquidity_usd=market.liquidity_usd,
            dispute_hazard=dispute_hazard,
        )
        uncertainty_band = min(
            0.25,
            round(0.015 + 0.08 * disagreement_std_bounded + dispute_hazard, 4),
        )

        # Determine aggregate confidence & action
        if valid_confidences:
            agg_conf = sum(valid_confidences) / len(valid_confidences)
            # Penalize confidence on high unresolved disagreement
            if not supervisor_overrode and std_logit > 0.0:
                agg_conf = agg_conf / (1.0 + 0.35 * std_logit)
            agg_conf = round(max(0.0, min(1.0, agg_conf)), 4)
        else:
            agg_conf = 0.0

        abstain_code = ""
        if rule_vetoed:
            recommended_action = "SKIP"
            recommended_side = None
            abstain_code = "rule_veto"
        elif not valid_probs:
            recommended_action = "SKIP"
            recommended_side = None
            abstain_code = first_abstain or "invalid_probability"
        else:
            non_veto_actions = [
                v.recommended_action for v in role_votes if v.role != "supervisor"
            ]
            if all(a == "SKIP" for a in non_veto_actions) and not supervisor_overrode:
                recommended_action = "SKIP"
                recommended_side = None
                abstain_code = first_abstain or "model_skip"
            elif p_blended > p_mkt_mid + 1e-6:
                recommended_action = "BUY_YES"
                recommended_side = OutcomeSide.YES
            elif p_blended < p_mkt_mid - 1e-6:
                recommended_action = "BUY_NO"
                recommended_side = OutcomeSide.NO
            else:
                recommended_action = "SKIP"
                recommended_side = None
                abstain_code = "no_directional_edge"

        total_prompt_tokens = sum(r.prompt_tokens for r in all_results)
        total_completion_tokens = sum(r.completion_tokens for r in all_results)
        total_cost = round(sum(r.estimated_cost_usd for r in all_results), 6)
        total_latency_ms = int((time.monotonic() - start_ts) * 1000)

        primary_res = role_results[0][1]
        provider_label = "+".join(
            dict.fromkeys(v.provider for v in role_votes if v.provider)
        ) or primary_res.provider_name
        model_label = "+".join(
            dict.fromkeys(v.model for v in role_votes if v.model)
        ) or primary_res.model_name

        return ForecastResult(
            raw_probability_yes=p_ai,
            calibrated_probability_yes=p_blended,
            p_extremized=p_extremized,
            p_market_mid=p_mkt_mid,
            p_blended=p_blended,
            disagreement_std=disagreement_std_bounded,
            uncertainty_band=uncertainty_band,
            dispute_haircut=round(dispute_hazard, 4),
            abstain_code=abstain_code,
            rules_hash=rules_hash,
            role_votes=role_votes,
            confidence=agg_conf,
            recommended_side=recommended_side,
            recommended_action=recommended_action,
            why_bullets=_merge_why_bullets(all_results),
            key_risks=_merge_str_lists([r.key_risks for r in all_results]),
            invalidation_triggers=_merge_str_lists([r.invalidation_triggers for r in all_results]),
            provider_name=provider_label,
            model_name=model_label,
            prompt_tokens=total_prompt_tokens,
            completion_tokens=total_completion_tokens,
            estimated_cost_usd=total_cost,
            latency_ms=total_latency_ms,
            used_fallback=False,
        )
