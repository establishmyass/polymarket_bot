"""Market quality pre-filters, Tier-3 trap blockers, Tier-1 ranking/diversification, and pre-LLM gating."""

from __future__ import annotations

import math
import re
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from polybot.config import Settings
from polybot.models import MarketCandidate, OrderBookSnapshot

_SHORT_CRYPTO_RE = re.compile(
    r"\b(?:5[\s-]?m(?:in(?:ute)?)?|15[\s-]?m(?:in(?:ute)?)?|1[\s-]?h(?:our|r)?|"
    r"5m|15m|1h)\b.*\b(?:up\s+or\s+down|higher\s+or\s+lower|up/down)\b|"
    r"\b(?:btc|bitcoin|eth|ethereum|sol|solana|xrp)\b.*\b(?:5m|15m|1h|5[\s-]?min|15[\s-]?min|1[\s-]?hour)\b|"
    r"\b(?:up\s+or\s+down)\b.*\b(?:5[\s-]?min|15[\s-]?min|1[\s-]?hour|5m|15m|1h)\b",
    re.IGNORECASE,
)
_DISPUTED_UMA_STATES = frozenset({"challenged", "disputed", "arbitration"})
_DATA_ORACLES = frozenset({"data_oracle", "chainlink_twap"})


@dataclass(slots=True)
class FilterResult:
    """Outcome of candidate quality filtering with structured Decision Inspector checks."""

    passed: bool
    skip_code: str | None = None
    reason: str = ""
    checks: list[dict[str, Any]] = field(default_factory=list)


@dataclass(slots=True)
class TriggerGateResult:
    """Outcome of the pre-LLM trigger gate avoiding redundant AI calls."""

    should_call_llm: bool
    reason: str
    skip_code: str | None = None
    checks: list[dict[str, Any]] = field(default_factory=list)


def _parse_iso_dt(value: datetime | str | None) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, datetime):
        return value if value.tzinfo is not None else value.replace(tzinfo=UTC)
    try:
        dt = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        return dt if dt.tzinfo is not None else dt.replace(tzinfo=UTC)
    except ValueError:
        return None


def is_short_crypto_latency_market(market: MarketCandidate, *, now: datetime | None = None) -> bool:
    """Return True for Tier-3 5m/15m/1h ultra-short crypto Up/Down latency markets."""
    haystack = f"{market.question} {market.slug} {market.event_title}"
    if _SHORT_CRYPTO_RE.search(haystack):
        return True
    if market.oracle_kind == "chainlink_twap" and market.end_date is not None:
        ts_now = (now or datetime.now(UTC)).astimezone(UTC)
        end_dt = _parse_iso_dt(market.end_date)
        if end_dt is not None and (end_dt - ts_now).total_seconds() <= 7200:
            return True
    return False


def is_delayed_or_inplay_sports(market: MarketCandidate, *, now: datetime | None = None) -> bool:
    """Return True for Tier-3 delayed-match or already-started in-play sports markets."""
    if market.taker_delay_ms > 0:
        return True
    if market.game_start_at is not None:
        ts_now = (now or datetime.now(UTC)).astimezone(UTC)
        start_dt = _parse_iso_dt(market.game_start_at)
        if start_dt is not None and ts_now >= start_dt:
            return True
    return False


def is_high_prob_judgment_bond(market: MarketCandidate, *, threshold: float = 0.98) -> bool:
    """Return True for >0.98 judgment bonds (99:1 wipe-ratio trap on subjective/UMA markets)."""
    if market.oracle_kind in _DATA_ORACLES:
        return False
    return market.yes_price > threshold or market.no_price > threshold


def evaluate_market_filters(
    market: MarketCandidate,
    settings: Settings,
    *,
    is_blocked: bool = False,
    orderbook: OrderBookSnapshot | None = None,
    now: datetime | None = None,
    min_price: float = 0.02,
    max_price: float = 0.98,
) -> FilterResult:
    """Evaluate tradability, Tier-3 trap blockers, liquidity, spread, horizon, and blocklist rules."""
    ts_now = (now or datetime.now(UTC)).astimezone(UTC)
    checks: list[dict[str, Any]] = []
    first_failure: tuple[str, str] | None = None

    def _record(
        check_id: str,
        value: Any,
        limit: Any,
        ok: bool,
        skip_code: str,
        fail_msg: str,
    ) -> None:
        nonlocal first_failure
        checks.append({"id": check_id, "value": value, "limit": limit, "ok": ok})
        if not ok and first_failure is None:
            first_failure = (skip_code, fail_msg)

    _record("active", market.active, True, bool(market.active), "inactive", "Market is not active")
    _record(
        "not_closed",
        not market.closed,
        True,
        not market.closed,
        "closed",
        "Market is already closed",
    )
    _record(
        "accepting_orders",
        market.accepting_orders,
        True,
        bool(market.accepting_orders),
        "not_accepting_orders",
        "Market is not accepting orders",
    )
    is_placeholder = bool(market.is_augmented_placeholder or market.is_other_or_placeholder)
    _record(
        "not_placeholder",
        not is_placeholder,
        True,
        not is_placeholder,
        "augmented_placeholder",
        "Augmented NegRisk Other/placeholder outcome excluded",
    )

    uma_state_norm = (market.uma_state or "").strip().lower()
    uma_ok = uma_state_norm not in _DISPUTED_UMA_STATES
    _record(
        "uma_not_disputed",
        uma_state_norm or "clear",
        "not_disputed",
        uma_ok,
        "uma_disputed",
        f"Market oracle is in disputed state: {uma_state_norm}",
    )

    short_crypto = is_short_crypto_latency_market(market, now=ts_now)
    _record(
        "not_tier3_short_crypto",
        not short_crypto,
        True,
        not short_crypto,
        "tier3_short_crypto",
        "Ultra-short 5m/15m/1h crypto latency market blocked (Tier-3 trap)",
    )

    delayed_sports = is_delayed_or_inplay_sports(market, now=ts_now)
    _record(
        "not_tier3_delayed_sports",
        not delayed_sports,
        True,
        not delayed_sports,
        "tier3_delayed_sports",
        f"Delayed/in-play sports market blocked (taker_delay_ms={market.taker_delay_ms})",
    )

    judgment_bond = is_high_prob_judgment_bond(market, threshold=max_price)
    _record(
        "not_tier3_judgment_bond",
        not judgment_bond,
        True,
        not judgment_bond,
        "tier3_judgment_bond",
        "High-probability (>0.98) judgment bond blocked (wipe-ratio trap)",
    )

    _record(
        "not_blocked",
        not is_blocked,
        True,
        not is_blocked,
        "market_blocked",
        "Market is temporarily blocked from re-entry",
    )
    _record(
        "liquidity",
        round(market.liquidity_usd, 2),
        settings.min_market_liquidity_usd,
        market.liquidity_usd >= settings.min_market_liquidity_usd,
        "low_liquidity",
        f"Liquidity ${market.liquidity_usd:,.0f} below ${settings.min_market_liquidity_usd:,.0f}",
    )
    _record(
        "volume_24h",
        round(market.volume_24h_usd, 2),
        settings.min_market_volume_24h_usd,
        market.volume_24h_usd >= settings.min_market_volume_24h_usd,
        "low_volume",
        f"24h volume ${market.volume_24h_usd:,.0f} below ${settings.min_market_volume_24h_usd:,.0f}",
    )

    spread = orderbook.spread if (orderbook is not None and orderbook.spread is not None) else market.spread
    if spread is None and market.best_bid is not None and market.best_ask is not None:
        spread = max(0.0, market.best_ask - market.best_bid)
    spread_ok = spread is not None and spread <= settings.max_spread
    _record(
        "spread",
        round(spread, 4) if spread is not None else None,
        settings.max_spread,
        spread_ok,
        "wide_spread",
        f"Spread {spread} exceeds max {settings.max_spread}",
    )

    price_ok = min_price <= market.yes_price <= max_price
    _record(
        "price_bounds",
        round(market.yes_price, 4),
        [min_price, max_price],
        price_ok,
        "extreme_price",
        f"YES price {market.yes_price:.3f} outside tradable bounds [{min_price}, {max_price}]",
    )

    if market.end_date is not None:
        end_dt = _parse_iso_dt(market.end_date)
        hours_left = (end_dt - ts_now).total_seconds() / 3600.0 if end_dt else 0.0
        max_hours = settings.max_days_to_resolution * 24.0
        _record(
            "min_hours_to_resolution",
            round(hours_left, 2),
            settings.min_hours_to_resolution,
            hours_left >= settings.min_hours_to_resolution,
            "too_close_to_resolution",
            f"Only {hours_left:.1f}h to resolution (min {settings.min_hours_to_resolution}h)",
        )
        _record(
            "max_days_to_resolution",
            round(hours_left / 24.0, 2),
            settings.max_days_to_resolution,
            hours_left <= max_hours,
            "too_far_to_resolution",
            f"Resolution {hours_left / 24.0:.1f}d away (max {settings.max_days_to_resolution}d)",
        )

    if first_failure is not None:
        return FilterResult(
            passed=False,
            skip_code=first_failure[0],
            reason=first_failure[1],
            checks=checks,
        )
    return FilterResult(passed=True, skip_code=None, reason="passed", checks=checks)


def score_tier1_edge_potential(
    market: MarketCandidate,
    *,
    now: datetime | None = None,
) -> float:
    """Score a market by Tier-1 AI edge potential (low fees, mid-liquidity, 3-60d catalyst window)."""
    ts_now = (now or datetime.now(UTC)).astimezone(UTC)
    score = 0.0

    # 1. Fee tier preference: zero/1% fee categories vastly outperform 5% fee traps
    rate = market.fee_schedule.rate
    if rate <= 0.0:
        score += 4.0
    elif rate <= 0.01:
        score += 3.0
    elif rate <= 0.025:
        score += 0.5
    else:
        score -= 2.0

    # 2. Mid-liquidity sweet spot ($10k - $250k): calibration error ~3x higher than mega-liquid books
    liq = market.liquidity_usd
    if 10_000.0 <= liq <= 250_000.0:
        score += 3.5
    elif 5_000.0 <= liq < 10_000.0 or 250_000.0 < liq <= 1_000_000.0:
        score += 1.0
    else:
        score -= 0.5

    # 3. Catalyst horizon sweet spot: 3 - 60 days to resolution
    if market.end_date is not None:
        end_dt = _parse_iso_dt(market.end_date)
        if end_dt is not None:
            days = max(0.0, (end_dt - ts_now).total_seconds() / 86400.0)
            if 3.0 <= days <= 60.0:
                score += 3.0
            elif 1.0 <= days < 3.0 or 60.0 < days <= 90.0:
                score += 1.0
            else:
                score -= 1.0

    # 4. Mid-probability uncertainty region (0.15 - 0.85) has richer forecasting alpha
    if 0.15 <= market.yes_price <= 0.85:
        score += 1.0

    # 5. Tight spread & low dispute hazard
    if market.spread is not None and market.spread <= 0.03:
        score += 0.75
    if market.oracle_kind in ("data_oracle", "uma_objective"):
        score += 0.75
    score -= 12.0 * max(0.0, market.dispute_hazard)

    # 6. Mild log-volume tiebreaker
    score += 0.25 * math.log10(max(1.0, market.volume_24h_usd))
    return round(score, 6)


def _factor_bucket(market: MarketCandidate) -> str:
    rf = (market.risk_factor or "").strip().lower()
    if rf and rf != "uncategorized":
        return f"factor:{rf}"
    if market.event_id:
        return f"event:{market.event_id}"
    return f"market:{market.market_id}"


def rank_and_diversify_candidates(
    candidates: Sequence[tuple[MarketCandidate, list[dict[str, Any]]]],
    settings: Settings,
    *,
    max_per_factor: int = 2,
    max_per_event: int = 2,
    now: datetime | None = None,
) -> list[tuple[MarketCandidate, list[dict[str, Any]]]]:
    """Rank candidates by Tier-1 edge potential and diversify across ``risk_factor`` and ``event_id``.

    Prevents correlated families (e.g. 5 BTC barriers) from monopolizing an 8-slot scan.
    """
    limit = settings.max_markets_per_scan
    scored = sorted(
        candidates,
        key=lambda item: (
            score_tier1_edge_potential(item[0], now=now),
            item[0].volume_24h_usd,
            item[0].liquidity_usd,
        ),
        reverse=True,
    )

    selected: list[tuple[MarketCandidate, list[dict[str, Any]]]] = []
    selected_ids: set[str] = set()
    factor_counts: dict[str, int] = {}
    event_counts: dict[str, int] = {}

    # Pass 1: strictly diversify (max 1 per factor and 1 per event)
    for item in scored:
        if len(selected) >= limit:
            break
        m = item[0]
        f_key = _factor_bucket(m)
        e_key = m.event_id or m.market_id
        if factor_counts.get(f_key, 0) >= 1 or event_counts.get(e_key, 0) >= 1:
            continue
        selected.append(item)
        selected_ids.add(m.market_id)
        factor_counts[f_key] = factor_counts.get(f_key, 0) + 1
        event_counts[e_key] = event_counts.get(e_key, 0) + 1

    # Pass 2: allow up to max_per_factor / max_per_event to fill remaining scan slots
    for item in scored:
        if len(selected) >= limit:
            break
        m = item[0]
        if m.market_id in selected_ids:
            continue
        f_key = _factor_bucket(m)
        e_key = m.event_id or m.market_id
        if factor_counts.get(f_key, 0) >= max_per_factor:
            continue
        if event_counts.get(e_key, 0) >= max_per_event:
            continue
        selected.append(item)
        selected_ids.add(m.market_id)
        factor_counts[f_key] = factor_counts.get(f_key, 0) + 1
        event_counts[e_key] = event_counts.get(e_key, 0) + 1

    return selected


def evaluate_pre_llm_trigger_gate(
    market: MarketCandidate,
    news_hash: str,
    *,
    last_decision: dict[str, Any] | None,
    settings: Settings,
    orderbook: OrderBookSnapshot | None = None,
    has_open_position: bool = False,
    rules_hash: str = "",
    now: datetime | None = None,
    position_recheck_interval_seconds: int = 3600,
) -> TriggerGateResult:
    """Decide whether a market warrants a fresh LLM call.

    Triggers when any of:
    1. Never evaluated previously (``last_decision is None``)
    2. Settlement ``rules_hash`` changed since last decision
    3. ``|mid_now - last_price| >= settings.llm_price_move_trigger``
    4. ``news_hash != last_news_hash``
    5. Open position scheduled re-check interval has elapsed
    """
    ts_now = (now or datetime.now(UTC)).astimezone(UTC)
    mid_now = (
        orderbook.mid_price
        if (orderbook is not None and orderbook.mid_price is not None)
        else market.yes_price
    )

    if last_decision is None:
        return TriggerGateResult(
            should_call_llm=True,
            reason="first_evaluation",
            checks=[{"id": "trigger_gate", "value": "never_evaluated", "limit": "evaluate", "ok": True}],
        )

    effective_rules_hash = rules_hash or market.rules_hash or ""
    last_rules_hash = str(last_decision.get("rules_hash", "") or "")
    rules_changed = bool(
        effective_rules_hash and last_rules_hash and effective_rules_hash != last_rules_hash
    )

    last_price = float(last_decision.get("market_price_yes", mid_now))
    price_delta = abs(mid_now - last_price)
    price_moved = price_delta >= settings.llm_price_move_trigger

    last_news_hash = str(last_decision.get("news_hash", "") or "")
    news_changed = bool(news_hash != last_news_hash)

    last_created = _parse_iso_dt(last_decision.get("created_at"))
    elapsed_seconds = (
        max(0.0, (ts_now - last_created).total_seconds())
        if last_created is not None
        else float("inf")
    )
    recheck_due = bool(has_open_position and elapsed_seconds >= position_recheck_interval_seconds)

    checks = [
        {
            "id": "rules_hash_changed",
            "value": rules_changed,
            "limit": True,
            "ok": rules_changed,
        },
        {
            "id": "price_retrigger_delta",
            "value": round(price_delta, 4),
            "limit": settings.llm_price_move_trigger,
            "ok": price_moved,
        },
        {
            "id": "news_hash_changed",
            "value": news_changed,
            "limit": True,
            "ok": news_changed,
        },
        {
            "id": "open_position_recheck",
            "value": round(elapsed_seconds, 1),
            "limit": position_recheck_interval_seconds,
            "ok": recheck_due,
        },
    ]

    if rules_changed:
        return TriggerGateResult(should_call_llm=True, reason="rules_changed", checks=checks)
    if price_moved:
        return TriggerGateResult(should_call_llm=True, reason="price_moved", checks=checks)
    if news_changed:
        return TriggerGateResult(should_call_llm=True, reason="news_changed", checks=checks)
    if recheck_due:
        return TriggerGateResult(should_call_llm=True, reason="open_position_recheck", checks=checks)

    return TriggerGateResult(
        should_call_llm=False,
        reason="No material price move, rule edit, or news change since last evaluation",
        skip_code="no_material_change",
        checks=checks,
    )
