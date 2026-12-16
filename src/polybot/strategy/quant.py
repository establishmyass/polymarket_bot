"""Fee- and slippage-adjusted Fractional Kelly sizing, Platt/market blend, abstention guards, and traces."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

from polybot.config import Settings
from polybot.llm.base import (
    apply_log_odds_shrinkage,
    blend_with_market_prior,
    clamp_probability,
    platt_extremize,
)
from polybot.llm.parser import collect_valid_cited_ids
from polybot.models import (
    BookWalkQuote,
    FeeScheduleModel,
    ForecastResult,
    KellySizingResult,
    MarketCandidate,
    OrderBookLevel,
    OrderBookSnapshot,
    OutcomeSide,
)

MATERIAL_DEPARTURE_CITATION_THRESHOLD = 0.08
_NON_ENTRY_ACTIONS = frozenset({"SKIP", "HOLD", "EXIT", "ABSTAIN", "NO_BET"})


@dataclass(slots=True)
class DirectionalEvaluation:
    """Complete quant evaluation of an AI forecast including Decision Inspector trace."""

    sizing: KellySizingResult
    recommended_action: str
    skip_code: str | None
    order_price: float
    post_only: bool
    horizon_adjusted_edge: float
    hurdle_cost: float
    daily_loss_breached: bool = False
    p_extremized: float | None = None
    p_blended: float | None = None
    trace: dict[str, Any] = field(default_factory=dict)
    checks: list[dict[str, Any]] = field(default_factory=list)


def next_utc_midnight(now: datetime | None = None) -> datetime:
    """Return the next UTC midnight timestamp (used for daily-loss circuit breaker resume)."""
    ts = (now or datetime.now(UTC)).astimezone(UTC)
    return ts.replace(hour=0, minute=0, second=0, microsecond=0) + timedelta(days=1)


def is_daily_loss_breached(
    daily_pnl_usd: float,
    settings: Settings,
    *,
    bankroll_usd: float | None = None,
    max_daily_loss_pct: float | None = None,
) -> tuple[bool, float]:
    """Return ``(breached, effective_loss_limit_usd)`` for today's UTC flow-adjusted NAV PnL."""
    limit_usd = settings.daily_loss_limit(bankroll_usd or 0.0)
    if max_daily_loss_pct is not None and bankroll_usd is not None and bankroll_usd > 0:
        pct_limit = float(bankroll_usd) * float(max_daily_loss_pct)
        limit_usd = min(limit_usd, pct_limit)
    breached = daily_pnl_usd <= -abs(limit_usd)
    return breached, round(limit_usd, 4)


def compute_brier_scores(decisions: Sequence[dict[str, Any]]) -> dict[str, Any]:
    """Compute rolling Brier Score comparing blended/calibrated AI probabilities vs market priors."""
    ai_sq_errors: list[float] = []
    mkt_sq_errors: list[float] = []
    for row in decisions:
        resolved = row.get("resolved_yes")
        ai_prob = row.get("p_blended")
        if ai_prob is None:
            ai_prob = row.get("calibrated_ai_prob_yes")
        mkt_prob = row.get("market_price_yes")
        if resolved not in (0, 1) or ai_prob is None or mkt_prob is None:
            continue
        y = float(resolved)
        ai_sq_errors.append((float(ai_prob) - y) ** 2)
        mkt_sq_errors.append((float(mkt_prob) - y) ** 2)

    count = len(ai_sq_errors)
    if count == 0:
        return {
            "resolved_count": 0,
            "ai_brier": None,
            "market_brier": None,
            "brier_skill_score": None,
            "ai_beats_market": False,
        }

    ai_brier = sum(ai_sq_errors) / count
    mkt_brier = sum(mkt_sq_errors) / count
    skill = (1.0 - (ai_brier / mkt_brier)) if mkt_brier > 0 else 0.0
    return {
        "resolved_count": count,
        "ai_brier": round(ai_brier, 5),
        "market_brier": round(mkt_brier, 5),
        "brier_skill_score": round(skill, 4),
        "ai_beats_market": ai_brier < mkt_brier,
    }


def _synthesize_no_book(yes_book: OrderBookSnapshot, no_token_id: str) -> OrderBookSnapshot:
    """Derive a complementary NO book from a YES book when NO book wasn't fetched separately."""
    no_asks = [
        OrderBookLevel(price=round(max(0.001, min(0.999, 1.0 - lvl.price)), 4), size=lvl.size)
        for lvl in yes_book.bids
    ]
    no_bids = [
        OrderBookLevel(price=round(max(0.001, min(0.999, 1.0 - lvl.price)), 4), size=lvl.size)
        for lvl in yes_book.asks
    ]
    return OrderBookSnapshot(
        token_id=no_token_id,
        bids=no_bids,
        asks=no_asks,
        min_order_size=yes_book.min_order_size,
        tick_size=yes_book.tick_size,
        server_timestamp_ms=yes_book.server_timestamp_ms,
        received_monotonic_ms=yes_book.received_monotonic_ms,
    )


def _quote_side(
    *,
    side: OutcomeSide,
    ai_prob: float,
    book: OrderBookSnapshot,
    fee_schedule: FeeScheduleModel,
    probe_usd: float,
    prefer_maker: bool,
) -> dict[str, Any]:
    """Walk the L2 ask book for a side and compute VWAP, taker/maker fee, slippage, and edges."""
    is_maker_zero_fee = prefer_maker and fee_schedule.taker_only
    effective_fee_schedule = None if is_maker_zero_fee else fee_schedule

    if not book.asks or book.best_ask is None:
        return {
            "side": side,
            "ai_prob": ai_prob,
            "book": book,
            "quote": BookWalkQuote(feasible=False, reject_reason="empty_ask_book"),
            "best_ask": None,
            "best_bid": book.best_bid,
            "vwap_price": 0.0,
            "fee_per_share": 0.0,
            "slippage_per_share": 0.0,
            "raw_edge": -1.0,
            "net_edge": -1.0,
            "is_maker": is_maker_zero_fee,
        }

    best_ask = book.best_ask
    quote = book.walk_buy_notional(
        max(probe_usd, best_ask * max(book.min_order_size, 1.0)),
        effective_fee_schedule,
    )

    if quote.filled_shares > 0:
        vwap_price = quote.vwap_price
        fee_per_share = 0.0 if is_maker_zero_fee else (quote.fee_usd / quote.filled_shares)
        slippage_per_share = max(0.0, vwap_price - best_ask)
    else:
        vwap_price = best_ask
        fee_per_share = 0.0 if is_maker_zero_fee else fee_schedule.taker_fee_per_share(best_ask)
        slippage_per_share = 0.0

    raw_edge = ai_prob - best_ask
    net_edge = ai_prob - (vwap_price + fee_per_share)
    return {
        "side": side,
        "ai_prob": ai_prob,
        "book": book,
        "quote": quote,
        "best_ask": best_ask,
        "best_bid": book.best_bid,
        "vwap_price": vwap_price,
        "fee_per_share": fee_per_share,
        "slippage_per_share": slippage_per_share,
        "raw_edge": raw_edge,
        "net_edge": net_edge,
        "is_maker": is_maker_zero_fee,
    }


def _compute_maker_order_price(book: OrderBookSnapshot, fallback_price: float) -> float:
    """Select a resting post-only limit bid strictly below best_ask so it does not cross."""
    tick = Decimal(str(book.tick_size or 0.01))
    if book.best_ask is None:
        return round(fallback_price, 4)
    ask_dec = Decimal(str(book.best_ask))
    max_resting = ask_dec - tick
    if book.best_bid is not None:
        bid_dec = Decimal(str(book.best_bid))
        candidate = min(max_resting, bid_dec + tick)
        resting = max(bid_dec, candidate) if max_resting >= bid_dec else bid_dec
    else:
        resting = max_resting
    clamped = max(Decimal("0.01"), min(Decimal("0.99"), resting))
    return float(clamped)


def build_decision_trace(
    *,
    side: OutcomeSide,
    book: OrderBookSnapshot,
    raw_prob_side: float,
    calibrated_prob_side: float,
    confidence: float,
    fee_per_share: float,
    slippage_per_share: float,
    hurdle_cost: float,
    sizing: KellySizingResult,
    bankroll_usd: float,
    kelly_fraction: float,
    haircut_factor: float,
    checks: list[dict[str, Any]],
    forecast: ForecastResult,
    at_iso: str,
) -> dict[str, Any]:
    """Build the immutable ``trace_json`` payload specified in UI-SPEC.md lines 148-155."""
    return {
        "side": side.value,
        "book": {
            "bid": round(book.best_bid, 4) if book.best_bid is not None else None,
            "ask": round(book.best_ask, 4) if book.best_ask is not None else None,
            "at": at_iso,
        },
        "prob": {
            "raw": round(raw_prob_side, 4),
            "used": round(calibrated_prob_side, 4),
            "confidence": round(confidence, 4),
        },
        "costs": {
            "fee": round(fee_per_share, 5),
            "slippage": round(slippage_per_share, 5),
            "hurdle": round(hurdle_cost, 5),
        },
        "kelly": {
            "full": round(sizing.full_kelly_fraction, 5),
            "fraction": round(kelly_fraction, 4),
            "bankroll": round(bankroll_usd, 2),
            "uncapped": round(sizing.uncapped_stake_usd, 2),
            "haircut_factor": round(haircut_factor, 4),
            "stake": round(sizing.stake_usd, 2),
            "capped_by": sizing.capped_by,
        },
        "checks": checks,
        "model": {
            "provider": forecast.provider_name,
            "name": forecast.model_name,
            "ms": forecast.latency_ms,
            "tokens_in": forecast.prompt_tokens,
            "tokens_out": forecast.completion_tokens,
            "fallback": forecast.used_fallback,
        },
    }


def evaluate_directional_trade(
    market: MarketCandidate,
    forecast: ForecastResult,
    yes_book: OrderBookSnapshot,
    settings: Settings,
    *,
    no_book: OrderBookSnapshot | None = None,
    bankroll_usd: float = 1000.0,
    available_cash_usd: float | None = None,
    market_exposure_usd: float = 0.0,
    event_exposure_usd: float = 0.0,
    open_positions_in_event: int = 0,
    category_exposure_usd: float = 0.0,
    factor_exposure_usd: float = 0.0,
    total_exposure_usd: float = 0.0,
    daily_pnl_usd: float = 0.0,
    max_daily_loss_pct: float | None = None,
    canary_max_stake_usd: float | None = None,
    now: datetime | None = None,
    prior_checks: Sequence[dict[str, Any]] | None = None,
) -> DirectionalEvaluation:
    """Evaluate abstention/citation/plausibility guards, Platt/market blend, Kelly stake, and trace_json."""
    ts_now = (now or datetime.now(UTC)).astimezone(UTC)
    cash_usd = bankroll_usd if available_cash_usd is None else available_cash_usd
    checks: list[dict[str, Any]] = list(prior_checks or [])

    p_mkt_mid = clamp_probability(
        yes_book.mid_price
        if yes_book.mid_price is not None
        else market.yes_price
    )
    p_raw_yes = clamp_probability(forecast.raw_probability_yes)

    # Platt extremization + market-prior log-odds blend + dispute-hazard shrink toward 0.50
    if forecast.p_extremized is not None:
        p_ext_yes = clamp_probability(forecast.p_extremized)
    else:
        p_ext_yes = platt_extremize(p_raw_yes, settings.platt_extremize_alpha)

    if forecast.p_blended is not None:
        p_cal_yes = clamp_probability(forecast.p_blended)
    else:
        p_cal_yes, _ = blend_with_market_prior(
            p_ext_yes,
            p_mkt_mid,
            weight_ai=settings.market_blend_weight_ai,
            disagreement_std=forecast.disagreement_std or 0.0,
            liquidity_usd=market.liquidity_usd,
            dispute_hazard=market.dispute_hazard,
        )

    eff_no_book = no_book if no_book is not None else _synthesize_no_book(yes_book, market.no_token_id)
    probe_usd = min(settings.max_trade_usd, max(10.0, bankroll_usd * 0.02))

    yes_eval = _quote_side(
        side=OutcomeSide.YES,
        ai_prob=p_cal_yes,
        book=yes_book,
        fee_schedule=market.fee_schedule,
        probe_usd=probe_usd,
        prefer_maker=settings.prefer_maker_post_only,
    )
    no_eval = _quote_side(
        side=OutcomeSide.NO,
        ai_prob=1.0 - p_cal_yes,
        book=eff_no_book,
        fee_schedule=market.fee_schedule,
        probe_usd=probe_usd,
        prefer_maker=settings.prefer_maker_post_only,
    )

    chosen = yes_eval if yes_eval["net_edge"] >= no_eval["net_edge"] else no_eval
    side: OutcomeSide = chosen["side"]
    book: OrderBookSnapshot = chosen["book"]
    raw_prob_side = p_raw_yes if side == OutcomeSide.YES else (1.0 - p_raw_yes)
    cal_prob_side = float(chosen["ai_prob"])
    vwap_price = float(chosen["vwap_price"])
    fee_per_share = float(chosen["fee_per_share"])
    slippage_per_share = float(chosen["slippage_per_share"])
    raw_edge = float(chosen["raw_edge"])
    net_edge = float(chosen["net_edge"])
    is_maker = bool(chosen["is_maker"])

    # Capital-hurdle scaled by committed capital per share: annual_hurdle * (days / 365) * cost_per_share
    if market.end_date is not None:
        end_dt = market.end_date if market.end_date.tzinfo else market.end_date.replace(tzinfo=UTC)
        days_to_resolution = max(0.0, (end_dt.astimezone(UTC) - ts_now).total_seconds() / 86400.0)
    else:
        days_to_resolution = 30.0
    effective_cost_probe = max(0.0, vwap_price + fee_per_share)
    hurdle_cost = (
        settings.annual_capital_hurdle_rate
        * (days_to_resolution / 365.0)
        * (effective_cost_probe if effective_cost_probe > 0.0 else 0.5)
    )
    horizon_adjusted_edge = net_edge - hurdle_cost

    # P0 Abstention, citation, and plausibility checks
    model_action = (forecast.recommended_action or "SKIP").strip().upper()
    abstain_code = (forecast.abstain_code or "").strip()
    model_allows_entry = (not abstain_code) and (model_action not in _NON_ENTRY_ACTIONS)
    checks.append(
        {
            "id": "model_abstention_gate",
            "value": abstain_code or model_action,
            "limit": "BUY_YES|BUY_NO",
            "ok": model_allows_entry,
        }
    )

    cited_ids = collect_valid_cited_ids(forecast)
    material_departure = abs(p_raw_yes - p_mkt_mid) >= MATERIAL_DEPARTURE_CITATION_THRESHOLD
    citations_ok = (not material_departure) or (len(cited_ids) > 0)
    checks.append(
        {
            "id": "cited_evidence_departure",
            "value": {"departure": round(abs(p_raw_yes - p_mkt_mid), 4), "citations": len(cited_ids)},
            "limit": MATERIAL_DEPARTURE_CITATION_THRESHOLD,
            "ok": citations_ok,
        }
    )

    exec_ref_price = vwap_price if vwap_price > 0.0 else (p_mkt_mid if side == OutcomeSide.YES else 1.0 - p_mkt_mid)
    abs_edge_mag = abs(cal_prob_side - exec_ref_price)
    plausible_edge = abs_edge_mag <= settings.max_plausible_edge
    checks.append(
        {
            "id": "plausibility_guard",
            "value": round(abs_edge_mag, 4),
            "limit": settings.max_plausible_edge,
            "ok": plausible_edge,
        }
    )

    # Core risk and edge checks
    loss_breached, loss_limit = is_daily_loss_breached(
        daily_pnl_usd,
        settings,
        bankroll_usd=bankroll_usd,
        max_daily_loss_pct=max_daily_loss_pct,
    )
    checks.append(
        {
            "id": "daily_loss_limit",
            "value": round(daily_pnl_usd, 2),
            "limit": -round(loss_limit, 2),
            "ok": not loss_breached,
        }
    )
    checks.append(
        {
            "id": "confidence",
            "value": round(forecast.confidence, 4),
            "limit": settings.min_confidence,
            "ok": forecast.confidence >= settings.min_confidence,
        }
    )
    min_required_edge = max(settings.min_edge, float(forecast.uncertainty_band or 0.0))
    checks.append(
        {
            "id": "horizon_adjusted_edge",
            "value": round(horizon_adjusted_edge, 4),
            "limit": round(min_required_edge, 4),
            "ok": horizon_adjusted_edge >= min_required_edge,
        }
    )

    haircut_factor = 1.0 / (1.0 + 0.5 * max(0, open_positions_in_event))

    def _reject(skip_code: str, sizing_override: KellySizingResult | None = None) -> DirectionalEvaluation:
        sizing = sizing_override or KellySizingResult(
            side=side,
            entry_price=vwap_price,
            fee_per_share=fee_per_share,
            slippage_per_share=slippage_per_share,
            raw_edge=raw_edge,
            net_edge=net_edge,
            feasible=False,
            reject_reason=skip_code,
        )
        trace = build_decision_trace(
            side=side,
            book=book,
            raw_prob_side=raw_prob_side,
            calibrated_prob_side=cal_prob_side,
            confidence=forecast.confidence,
            fee_per_share=fee_per_share,
            slippage_per_share=slippage_per_share,
            hurdle_cost=hurdle_cost,
            sizing=sizing,
            bankroll_usd=bankroll_usd,
            kelly_fraction=settings.kelly_fraction,
            haircut_factor=haircut_factor,
            checks=checks,
            forecast=forecast,
            at_iso=ts_now.isoformat(),
        )
        return DirectionalEvaluation(
            sizing=sizing,
            recommended_action="SKIP",
            skip_code=skip_code,
            order_price=vwap_price,
            post_only=is_maker,
            horizon_adjusted_edge=horizon_adjusted_edge,
            hurdle_cost=hurdle_cost,
            daily_loss_breached=loss_breached,
            p_extremized=p_ext_yes,
            p_blended=p_cal_yes,
            trace=trace,
            checks=checks,
        )

    # Enforce P0 abstention, citation, and plausibility guards BEFORE any sizing
    if abstain_code:
        return _reject(abstain_code)
    if model_action in _NON_ENTRY_ACTIONS:
        return _reject(f"model_{model_action.lower()}")
    if not citations_ok:
        return _reject("uncited_material_departure")
    if loss_breached:
        return _reject("daily_loss_limit_reached")
    if chosen["best_ask"] is None:
        return _reject("empty_ask_book")
    if not plausible_edge:
        return _reject("implausible_edge")
    if forecast.confidence < settings.min_confidence:
        return _reject("low_confidence")
    if horizon_adjusted_edge < min_required_edge:
        return _reject("insufficient_edge")

    # Binary Fractional Kelly sizing with event correlation & disagreement haircut
    effective_cost = vwap_price + fee_per_share
    if effective_cost <= 0.0 or effective_cost >= 1.0:
        return _reject("invalid_effective_cost")

    # Scale Kelly down gently on cross-model disagreement (arXiv:2612.19068 correlated error guard)
    dis_penalty = 1.0 / (1.0 + max(0.0, float(forecast.disagreement_std or 0.0)))
    effective_kelly_frac = max(0.05, min(settings.kelly_fraction, settings.kelly_fraction * dis_penalty))
    full_kelly = max(0.0, (cal_prob_side - effective_cost) / (1.0 - effective_cost))
    scaled_kelly = effective_kelly_frac * full_kelly
    uncapped_stake = max(0.0, bankroll_usd * scaled_kelly)
    haircut_stake = uncapped_stake * haircut_factor

    # Apply hard risk caps in deterministic order
    cap_candidates: list[tuple[str, float]] = [
        ("MAX_TRADE_USD", settings.max_trade_usd),
        ("MAX_MARKET_EXPOSURE_USD", max(0.0, settings.max_market_exposure_usd - market_exposure_usd)),
        ("MAX_EVENT_EXPOSURE_USD", max(0.0, settings.max_event_exposure_usd - event_exposure_usd)),
        (
            "MAX_FACTOR_EXPOSURE_PCT",
            max(0.0, settings.max_factor_exposure_pct * bankroll_usd - factor_exposure_usd),
        ),
        (
            "MAX_TOTAL_EXPOSURE_PCT",
            max(0.0, settings.max_total_exposure_pct * bankroll_usd - total_exposure_usd),
        ),
        ("AVAILABLE_CASH", max(0.0, cash_usd)),
    ]
    if canary_max_stake_usd is not None:
        cap_candidates.insert(0, ("CANARY_ORDER_RISK_CAP", max(0.0, float(canary_max_stake_usd))))
    if settings.max_position_usd:
        cap_candidates.append(("MAX_POSITION_USD", settings.max_position_usd))
    if market.category.strip():
        cap_candidates.insert(
            3,
            (
                "MAX_CATEGORY_EXPOSURE_PCT",
                max(0.0, settings.max_category_exposure_pct * bankroll_usd - category_exposure_usd),
            ),
        )

    stake_usd = haircut_stake
    capped_by: str | None = None
    for cap_name, cap_value in cap_candidates:
        checks.append(
            {
                "id": cap_name.lower(),
                "value": round(haircut_stake, 2),
                "limit": round(cap_value, 2),
                "ok": cap_value > 0.0,
            }
        )
        if cap_value < stake_usd:
            stake_usd = cap_value
            capped_by = cap_name

    if stake_usd <= 0.0:
        sizing = KellySizingResult(
            side=side,
            entry_price=vwap_price,
            fee_per_share=fee_per_share,
            slippage_per_share=slippage_per_share,
            raw_edge=raw_edge,
            net_edge=net_edge,
            full_kelly_fraction=full_kelly,
            scaled_kelly_fraction=scaled_kelly,
            uncapped_stake_usd=uncapped_stake,
            stake_usd=0.0,
            shares=0.0,
            capped_by=capped_by,
            feasible=False,
            reject_reason=f"capped_to_zero:{capped_by}",
        )
        return _reject(f"exposure_cap_{capped_by.lower()}" if capped_by else "zero_stake", sizing)

    # Final L2 book walk at the capped stake_usd
    final_fee_schedule = None if is_maker else market.fee_schedule
    final_quote = book.walk_buy_notional(stake_usd, final_fee_schedule)
    if not final_quote.feasible:
        sizing = KellySizingResult(
            side=side,
            entry_price=final_quote.vwap_price or vwap_price,
            fee_per_share=fee_per_share,
            slippage_per_share=slippage_per_share,
            raw_edge=raw_edge,
            net_edge=net_edge,
            full_kelly_fraction=full_kelly,
            scaled_kelly_fraction=scaled_kelly,
            uncapped_stake_usd=uncapped_stake,
            stake_usd=round(stake_usd, 4),
            shares=final_quote.filled_shares,
            capped_by=capped_by,
            feasible=False,
            reject_reason=final_quote.reject_reason or "book_walk_failed",
        )
        return _reject(final_quote.reject_reason or "book_walk_failed", sizing)

    final_vwap = final_quote.vwap_price
    final_fee_per_share = 0.0 if is_maker else (final_quote.fee_usd / final_quote.filled_shares)
    final_slippage = max(0.0, final_vwap - (book.best_ask or final_vwap))
    final_effective_cost = final_vwap + final_fee_per_share
    final_hurdle = (
        settings.annual_capital_hurdle_rate
        * (days_to_resolution / 365.0)
        * final_effective_cost
    )
    final_net_edge = cal_prob_side - final_effective_cost
    final_horizon_edge = final_net_edge - final_hurdle

    # Final plausibility check against walked execution price
    if abs(cal_prob_side - final_vwap) > settings.max_plausible_edge:
        return _reject("implausible_edge")

    if final_horizon_edge < min_required_edge:
        sizing = KellySizingResult(
            side=side,
            entry_price=final_vwap,
            fee_per_share=final_fee_per_share,
            slippage_per_share=final_slippage,
            raw_edge=raw_edge,
            net_edge=final_net_edge,
            full_kelly_fraction=full_kelly,
            scaled_kelly_fraction=scaled_kelly,
            uncapped_stake_usd=uncapped_stake,
            stake_usd=0.0,
            shares=0.0,
            capped_by=capped_by,
            feasible=False,
            reject_reason="slippage_eroded_edge",
        )
        return _reject("slippage_eroded_edge", sizing)

    final_stake = round(final_quote.notional_usd + final_quote.fee_usd, 4)
    sizing = KellySizingResult(
        side=side,
        entry_price=final_vwap,
        fee_per_share=final_fee_per_share,
        slippage_per_share=final_slippage,
        raw_edge=raw_edge,
        net_edge=final_net_edge,
        full_kelly_fraction=full_kelly,
        scaled_kelly_fraction=scaled_kelly,
        uncapped_stake_usd=round(uncapped_stake, 4),
        stake_usd=final_stake,
        shares=round(final_quote.filled_shares, 6),
        capped_by=capped_by,
        feasible=True,
        reject_reason=None,
    )

    order_price = (
        _compute_maker_order_price(book, final_vwap)
        if is_maker
        else round(final_quote.worst_price, 4)
    )
    action = "BUY_YES" if side == OutcomeSide.YES else "BUY_NO"

    trace = build_decision_trace(
        side=side,
        book=book,
        raw_prob_side=raw_prob_side,
        calibrated_prob_side=cal_prob_side,
        confidence=forecast.confidence,
        fee_per_share=final_fee_per_share,
        slippage_per_share=final_slippage,
        hurdle_cost=final_hurdle,
        sizing=sizing,
        bankroll_usd=bankroll_usd,
        kelly_fraction=effective_kelly_frac,
        haircut_factor=haircut_factor,
        checks=checks,
        forecast=forecast,
        at_iso=ts_now.isoformat(),
    )

    return DirectionalEvaluation(
        sizing=sizing,
        recommended_action=action,
        skip_code=None,
        order_price=order_price,
        post_only=is_maker,
        horizon_adjusted_edge=final_horizon_edge,
        hurdle_cost=final_hurdle,
        daily_loss_breached=False,
        p_extremized=p_ext_yes,
        p_blended=p_cal_yes,
        trace=trace,
        checks=checks,
    )


def compute_fractional_kelly_stake(
    market: MarketCandidate,
    forecast: ForecastResult,
    yes_book: OrderBookSnapshot,
    settings: Settings,
    **kwargs: Any,
) -> KellySizingResult:
    """Convenience wrapper returning the ``KellySizingResult`` directly."""
    return evaluate_directional_trade(
        market,
        forecast,
        yes_book,
        settings,
        **kwargs,
    ).sizing


__all__ = [
    "DirectionalEvaluation",
    "MATERIAL_DEPARTURE_CITATION_THRESHOLD",
    "apply_log_odds_shrinkage",
    "build_decision_trace",
    "compute_brier_scores",
    "compute_fractional_kelly_stake",
    "evaluate_directional_trade",
    "is_daily_loss_breached",
    "next_utc_midnight",
]
