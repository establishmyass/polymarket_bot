"""Single-condition complementary YES+NO binary arbitrage scanner with L2 depth walking."""

from __future__ import annotations

import time
from decimal import Decimal

from polybot.config import Settings
from polybot.models import ArbOpportunity, MarketCandidate, OrderBookSnapshot
from polybot.polymarket.book import decimal, fee_usd, quantize_shares


def _max_affordable_shares(
    yes_book: OrderBookSnapshot,
    no_book: OrderBookSnapshot,
    max_notional_usd: float,
) -> float:
    yes_depth = sum(lvl.size_dec for lvl in yes_book.asks)
    no_depth = sum(lvl.size_dec for lvl in no_book.asks)
    shared_depth = min(yes_depth, no_depth)
    if shared_depth <= Decimal("0") or yes_book.best_ask is None or no_book.best_ask is None:
        return 0.0
    combined_best = Decimal(str(yes_book.best_ask)) + Decimal(str(no_book.best_ask))
    if combined_best <= Decimal("0"):
        return 0.0
    budget_shares = Decimal(str(max_notional_usd)) / combined_best
    return float(min(shared_depth, budget_shares))


def quote_binary_arbitrage(
    market: MarketCandidate,
    yes_book: OrderBookSnapshot,
    no_book: OrderBookSnapshot,
    settings: Settings,
    *,
    target_shares: float | None = None,
    max_notional_usd: float | None = None,
    gas_reserve_usd: float = 0.02,
    now_monotonic_ms: int | None = None,
) -> ArbOpportunity:
    """Evaluate single-condition complementary YES + NO arbitrage across both L2 books.

    Strictly excludes NegRisk augmented "Other" placeholders, enforces fresh book age and
    pair skew limits, walks both books in ``Decimal`` for equal shares, and requires:
    ``$1.00 * shares > cost_yes + fee_yes + cost_no + fee_no + gas_reserve + min_edge * shares``.
    """

    def _reject(reason: str) -> ArbOpportunity:
        return ArbOpportunity(
            market_id=market.market_id,
            condition_id=market.condition_id,
            settlement_route=market.settlement_route,
            gas_reserve_usd=gas_reserve_usd,
            feasible=False,
            reject_reason=reason,
        )

    if gas_reserve_usd < 0:
        return _reject("negative_gas_reserve")
    if market.is_augmented_placeholder:
        return _reject("augmented_placeholder")

    if not market.active or market.closed or not market.accepting_orders:
        return _reject("market_not_tradable")

    if (
        not market.condition_id
        or not market.yes_token_id
        or not market.no_token_id
        or market.yes_token_id == market.no_token_id
        or yes_book.token_id != market.yes_token_id
        or no_book.token_id != market.no_token_id
    ):
        return _reject("mismatched_condition_or_tokens")

    # Freshness and cross-leg skew checks
    if yes_book.received_monotonic_ms is not None and no_book.received_monotonic_ms is not None:
        skew_ms = abs(yes_book.received_monotonic_ms - no_book.received_monotonic_ms)
        if skew_ms > settings.max_pair_skew_ms:
            return _reject("pair_skew_exceeded")

        ref_now_ms = (
            now_monotonic_ms
            if now_monotonic_ms is not None
            else int(time.monotonic() * 1000)
        )
        yes_age = ref_now_ms - yes_book.received_monotonic_ms
        no_age = ref_now_ms - no_book.received_monotonic_ms
        if not (0 <= yes_age <= settings.max_book_age_ms and 0 <= no_age <= settings.max_book_age_ms):
            return _reject("stale_orderbook")

    if not yes_book.asks or not no_book.asks:
        return _reject("empty_ask_book")

    budget = max_notional_usd if max_notional_usd is not None else settings.max_trade_usd
    shares = (
        float(target_shares)
        if target_shares is not None
        else _max_affordable_shares(yes_book, no_book, budget)
    )
    min_required = max(market.min_order_size, yes_book.min_order_size, no_book.min_order_size)
    if target_shares is None and shares >= min_required:
        # The two FOK caps plus fees must fit a single reservation, even on deeper levels.
        per_pair = Decimal(0)
        for book in (yes_book, no_book):
            cap = decimal(book.walk_buy_vwap(shares, market.fee_schedule).worst_price)
            per_pair += cap + fee_usd(1, min(cap, Decimal("0.5")), market.fee_schedule)
        if per_pair <= 0:
            return _reject("invalid_price")
        shares = min(decimal(shares), (decimal(budget) - decimal(gas_reserve_usd)) / per_pair)
    try:
        shares = float(quantize_shares(shares, min_required))
    except ValueError:
        return _reject("below_min_order_size")

    yes_quote = yes_book.walk_buy_vwap(shares, market.fee_schedule)
    if not yes_quote.feasible:
        return ArbOpportunity(
            market_id=market.market_id,
            condition_id=market.condition_id,
            settlement_route=market.settlement_route,
            target_shares=shares,
            yes_quote=yes_quote,
            gas_reserve_usd=gas_reserve_usd,
            feasible=False,
            reject_reason=f"yes_leg:{yes_quote.reject_reason}",
        )

    no_quote = no_book.walk_buy_vwap(shares, market.fee_schedule)
    if not no_quote.feasible:
        return ArbOpportunity(
            market_id=market.market_id,
            condition_id=market.condition_id,
            settlement_route=market.settlement_route,
            target_shares=shares,
            yes_quote=yes_quote,
            no_quote=no_quote,
            gas_reserve_usd=gas_reserve_usd,
            feasible=False,
            reject_reason=f"no_leg:{no_quote.reject_reason}",
        )

    shares_dec = Decimal(str(shares))
    expected_payout = Decimal("1.00") * shares_dec
    combined_cost = Decimal(str(yes_quote.notional_usd)) + Decimal(str(no_quote.notional_usd))
    total_fee = Decimal(str(yes_quote.fee_usd)) + Decimal(str(no_quote.fee_usd))
    gas_dec = Decimal(str(gas_reserve_usd))
    net_profit = expected_payout - (combined_cost + total_fee + gas_dec)
    net_edge_per_share = net_profit / shares_dec
    min_edge_dec = Decimal(str(settings.min_net_arb_edge_per_share))

    feasible = net_profit > Decimal("0") and net_edge_per_share >= min_edge_dec
    if combined_cost + total_fee + gas_dec > decimal(budget):
        return _reject("pair_exceeds_budget")
    reject_reason = None if feasible else "insufficient_net_arb_edge"

    return ArbOpportunity(
        market_id=market.market_id,
        condition_id=market.condition_id,
        settlement_route=market.settlement_route,
        target_shares=round(shares, 6),
        yes_quote=yes_quote,
        no_quote=no_quote,
        combined_cost_usd=float(combined_cost),
        total_fee_usd=float(total_fee),
        gas_reserve_usd=float(gas_dec),
        expected_payout_usd=float(expected_payout),
        net_profit_usd=float(net_profit),
        net_edge_per_share=float(net_edge_per_share),
        feasible=feasible,
        reject_reason=reject_reason,
    )
