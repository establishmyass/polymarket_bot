"""Maker-first EV_make vs EV_take quoter, FIFO queue preservation, and jump/rule cancel reflexes."""

from __future__ import annotations

import time
from dataclasses import dataclass
from decimal import ROUND_FLOOR, Decimal
from typing import Any

from polybot.config import Settings
from polybot.models import MarketCandidate, OrderBookSnapshot, OrderRecord, OutcomeSide
from polybot.polymarket.resolution import PROVISIONAL


@dataclass(slots=True)
class QuotePlan:
    """Maker-vs-taker execution quote plan with queue-preservation & reward metadata."""

    mode: str  # "maker" | "taker" | "skip"
    side: OutcomeSide
    price: float
    shares: float
    post_only: bool
    ev_make: float
    ev_take: float
    markout_buffer: float
    reward_eligible: bool
    reason: str = ""


def quantize_bid_price(price: float, tick_size: float) -> float:
    """Floor ``price`` onto the exchange tick grid within [tick_size, 1 - tick_size]."""
    tick = Decimal(str(tick_size or 0.01))
    p = Decimal(str(price))
    floored = (p / tick).to_integral_value(rounding=ROUND_FLOOR) * tick
    clamped = max(tick, min(Decimal("1") - tick, floored))
    return float(clamped)


def select_resting_bid_price(
    book: OrderBookSnapshot,
    fair_prob: float,
    *,
    markout_buffer: float = 0.0,
) -> float | None:
    """Choose a strictly non-crossing ``post_only`` bid price inside/at best bid."""
    tick = Decimal(str(book.tick_size or 0.01))
    if book.best_ask is None:
        return None
    ask_dec = Decimal(str(book.best_ask))
    max_resting = ask_dec - tick
    if max_resting < tick:
        return None

    # Never bid above fair value minus toxicity buffer
    fair_cap = Decimal(str(max(0.0, fair_prob - markout_buffer)))
    fair_grid = (fair_cap / tick).to_integral_value(rounding=ROUND_FLOOR) * tick

    if book.best_bid is not None:
        bid_dec = Decimal(str(book.best_bid))
        # Improve by 1 tick when spread allows, otherwise join best bid
        target = min(max_resting, bid_dec + tick)
        resting = min(target, fair_grid)
        if resting < tick:
            return None
    else:
        resting = min(max_resting, fair_grid)
        if resting < tick:
            return None

    return float(max(tick, min(Decimal("0.99"), resting)))


def compute_maker_vs_taker_plan(
    market: MarketCandidate,
    book: OrderBookSnapshot,
    side: OutcomeSide,
    *,
    fair_prob: float,
    stake_usd: float,
    settings: Settings,
    markout_toxicity_bps: float = 0.0,
    hurdle_cost: float = 0.0,
    uncertainty_band: float = 0.0,
) -> QuotePlan:
    """Compare ``EV_make`` (post_only 0-fee + toxicity buffer + reward awareness) vs ``EV_take``.

    Defaults to ``post_only=True`` maker execution whenever ``prefer_maker_post_only`` is enabled
    and ``EV_make >= EV_take`` (or ``EV_take <= 0 < EV_make``). Never inflates trade risk above
    ``stake_usd`` / ``settings.max_trade_usd`` to chase liquidity rewards.
    """
    stake_usd = min(stake_usd, settings.max_trade_usd)
    if stake_usd <= 0.0 or not book.asks or book.best_ask is None:
        return QuotePlan(
            mode="skip",
            side=side,
            price=0.0,
            shares=0.0,
            post_only=settings.prefer_maker_post_only,
            ev_make=-1.0,
            ev_take=-1.0,
            markout_buffer=0.0,
            reward_eligible=False,
            reason="no_budget_or_empty_book",
        )

    # Markout toxicity buffer: baseline 0.5c adverse-selection cushion + empirical negative markout
    adverse_bps = max(0.0, -float(markout_toxicity_bps))
    markout_buffer = round(0.005 + (adverse_bps / 10_000.0), 5)

    # 1. Evaluate EV_make (post_only=True)
    maker_price = select_resting_bid_price(book, fair_prob, markout_buffer=markout_buffer)
    maker_fee = (
        0.0
        if market.fee_schedule.taker_only
        else market.fee_schedule.maker_fee_per_share(maker_price or book.best_ask)
    )
    if maker_price is not None and maker_price > 0.0:
        ev_make = fair_prob - maker_price - maker_fee - markout_buffer - hurdle_cost - uncertainty_band
        maker_shares = round(stake_usd / (maker_price + maker_fee), 6)
    else:
        ev_make = -1.0
        maker_shares = 0.0

    # Reward-floor awareness: ONLY raise to rewards_min_size if it fits strictly inside max_trade_usd
    reward_eligible = False
    if (
        maker_price is not None
        and market.rewards_daily_rate_usd > 0.0
        and market.rewards_min_size > 0.0
        and book.mid_price is not None
    ):
        spread_cents = abs(book.mid_price - maker_price) * 100.0
        within_spread = (
            market.rewards_max_spread_cents <= 0.0
            or spread_cents <= market.rewards_max_spread_cents
        )
        if within_spread:
            min_reward_cost = market.rewards_min_size * (maker_price + maker_fee)
            if maker_shares >= market.rewards_min_size:
                reward_eligible = True
            elif min_reward_cost <= min(stake_usd, settings.max_trade_usd):
                maker_shares = round(market.rewards_min_size, 6)
                reward_eligible = True

    # 2. Evaluate EV_take (walked ask VWAP + exact parabolic taker fee + hurdle + uncertainty)
    take_quote = book.walk_buy_notional(stake_usd, market.fee_schedule)
    if take_quote.feasible and take_quote.filled_shares > 0.0:
        take_fee_per_share = take_quote.fee_usd / take_quote.filled_shares
        ev_take = (
            fair_prob
            - (take_quote.vwap_price + take_fee_per_share)
            - hurdle_cost
            - uncertainty_band
        )
        take_price = round(take_quote.worst_price, 4)
        take_shares = round(take_quote.filled_shares, 6)
    else:
        ev_take = -1.0
        take_price = round(book.best_ask, 4)
        take_shares = 0.0

    min_size = max(market.min_order_size, book.min_order_size)
    maker_viable = maker_price is not None and maker_shares >= min_size and ev_make >= settings.min_edge
    taker_viable = take_quote.feasible and take_shares >= min_size and ev_take >= settings.min_edge

    if settings.prefer_maker_post_only:
        if maker_viable and (ev_make >= ev_take or not taker_viable):
            return QuotePlan(
                mode="maker",
                side=side,
                price=maker_price,  # type: ignore[arg-type]
                shares=maker_shares,
                post_only=True,
                ev_make=round(ev_make, 5),
                ev_take=round(ev_take, 5),
                markout_buffer=markout_buffer,
                reward_eligible=reward_eligible,
                reason="maker_preferred_higher_ev",
            )
        if taker_viable and ev_take > ev_make:
            return QuotePlan(
                mode="taker",
                side=side,
                price=take_price,
                shares=take_shares,
                post_only=False,
                ev_make=round(ev_make, 5),
                ev_take=round(ev_take, 5),
                markout_buffer=markout_buffer,
                reward_eligible=False,
                reason="taker_beats_maker_after_fees",
            )
    else:
        if taker_viable:
            return QuotePlan(
                mode="taker",
                side=side,
                price=take_price,
                shares=take_shares,
                post_only=False,
                ev_make=round(ev_make, 5),
                ev_take=round(ev_take, 5),
                markout_buffer=markout_buffer,
                reward_eligible=False,
                reason="taker_mode_configured",
            )
        if maker_viable:
            return QuotePlan(
                mode="maker",
                side=side,
                price=maker_price,  # type: ignore[arg-type]
                shares=maker_shares,
                post_only=True,
                ev_make=round(ev_make, 5),
                ev_take=round(ev_take, 5),
                markout_buffer=markout_buffer,
                reward_eligible=reward_eligible,
                reason="maker_fallback_positive_ev",
            )

    return QuotePlan(
        mode="skip",
        side=side,
        price=maker_price or take_price,
        shares=0.0,
        post_only=settings.prefer_maker_post_only,
        ev_make=round(ev_make, 5),
        ev_take=round(ev_take, 5),
        markout_buffer=markout_buffer,
        reward_eligible=False,
        reason="negative_ev_both_maker_and_taker",
    )


def should_replace_resting_quote(
    existing_order: OrderRecord | dict[str, Any],
    *,
    target_price: float,
    target_shares: float,
    tick_size: float = 0.01,
    reprice_ticks: int = 2,
    size_drift_ratio: float = 0.20,
) -> bool:
    """Preserve FIFO queue position by skipping cancel-replace on minor price/size drift.

    Returns ``False`` when ``|target_price - current_price| < reprice_ticks * tick_size``
    AND ``|target_shares - remaining_shares| / remaining_shares < size_drift_ratio``.
    """
    order = existing_order.model_dump() if isinstance(existing_order, OrderRecord) else dict(existing_order)
    cur_price = float(order.get("price", 0.0))
    req = float(order.get("requested_size", 0.0))
    filled = float(order.get("filled_size", 0.0))
    remaining = max(0.0, req - filled)

    tick = max(1e-6, float(tick_size or 0.01))
    price_drift = abs(float(target_price) - cur_price)
    min_price_delta = max(1, int(reprice_ticks)) * tick

    if remaining <= 0.0:
        return True
    size_drift = abs(float(target_shares) - remaining) / remaining
    return not (price_drift < (min_price_delta - 1e-9) and size_drift < (size_drift_ratio - 1e-9))


def check_quote_cancel_triggers(
    *,
    market: MarketCandidate | None,
    book: OrderBookSnapshot | None,
    reference_mid: float | None,
    settings: Settings,
    rules_changed: bool = False,
    now_monotonic_ms: int | None = None,
) -> tuple[bool, str]:
    """Evaluate immediate resting-order cancel reflexes (rules, dispute, stale book, midpoint jump)."""
    if rules_changed:
        return True, "rules_hash_changed"
    if market is not None:
        if market.clear_book_on_start:
            return True, "clear_book_on_start"
        uma = (market.uma_state or "").strip().lower()
        if uma in PROVISIONAL:
            return True, f"uma_disputed:{uma}"
        if not market.active or market.closed or not market.accepting_orders or market.resolution_status in PROVISIONAL | {"resolved", "settled"}:
            return True, "market_unavailable"

    if book is None:
        return True, "book_unavailable"

    if book.received_monotonic_ms is not None:
        ref_now = int(time.monotonic() * 1000) if now_monotonic_ms is None else now_monotonic_ms
        age_ms = ref_now - book.received_monotonic_ms
        if age_ms < 0 or age_ms > settings.max_book_age_ms:
            return True, f"stale_book:{age_ms}ms"

    if reference_mid is not None and book.mid_price is not None:
        jump = abs(book.mid_price - reference_mid)
        if jump >= settings.quote_jump_cancel_cents - 1e-9:
            return True, f"midpoint_jump:{jump:.4f}"

    return False, ""
