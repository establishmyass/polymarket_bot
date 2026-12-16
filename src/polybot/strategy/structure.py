"""Rule-verified Endgame Data-Oracle Bonds, Barrier/Implication, and Non-Augmented NegRisk Scanners."""

from __future__ import annotations

import re
from collections import defaultdict
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from decimal import Decimal

from polybot.config import Settings
from polybot.models import (
    CompiledMarketRules,
    MarketCandidate,
    OrderBookSnapshot,
    OutcomeSide,
    StructuralSignal,
)
from polybot.research.rules import compile_market_rules

_DATA_ORACLE_KINDS = frozenset({"data_oracle", "chainlink_twap"})
_DISPUTED_OR_PROPOSED_UMA = frozenset({"proposed", "challenged", "disputed", "arbitration"})

_DIP_BARRIER_RE = re.compile(
    r"\b(?:dip|drop|fall|touch\s+below|below|under|<=?)\s*(?:to\s*)?\$?([0-9][0-9,]*(?:\.[0-9]+)?)\s*([kmb])?\b",
    re.IGNORECASE,
)
_REACH_BARRIER_RE = re.compile(
    r"\b(?:reach|hit|exceed|above|over|>=?)\s*(?:to\s*)?\$?([0-9][0-9,]*(?:\.[0-9]+)?)\s*([kmb])?\b",
    re.IGNORECASE,
)


def _parse_strike(num_str: str, suffix: str | None) -> float | None:
    try:
        val = float(num_str.replace(",", ""))
    except ValueError:
        return None
    mult = {"k": 1_000.0, "m": 1_000_000.0, "b": 1_000_000_000.0}.get((suffix or "").lower(), 1.0)
    return val * mult


def parse_barrier_spec(market: MarketCandidate) -> tuple[str, float, str] | None:
    """Deterministically parse ``(direction, strike, deadline_key)`` from a barrier market.

    Returns ``None`` unless both strike/direction and explicit deadline are unambiguous.
    """
    text = market.question or ""
    dip_m = _DIP_BARRIER_RE.search(text)
    reach_m = _REACH_BARRIER_RE.search(text)

    # Ambiguous if both dip and reach appear in the same question
    if dip_m and reach_m:
        return None
    if dip_m:
        strike = _parse_strike(dip_m.group(1), dip_m.group(2))
        direction = "dip"
    elif reach_m:
        strike = _parse_strike(reach_m.group(1), reach_m.group(2))
        direction = "reach"
    else:
        return None

    if strike is None or strike <= 0.0:
        return None

    if market.end_date is None:
        return None
    end_dt = (
        market.end_date.astimezone(UTC)
        if market.end_date.tzinfo is not None
        else market.end_date.replace(tzinfo=UTC)
    )
    deadline_key = end_dt.strftime("%Y-%m-%dT%H")
    return direction, strike, deadline_key


def _normalize_source_key(source: str | None) -> str:
    return " ".join((source or "").strip().lower().split())


def _compiled_for(
    market: MarketCandidate,
    compiled_rules_by_id: Mapping[str, CompiledMarketRules] | None,
) -> CompiledMarketRules:
    if compiled_rules_by_id is not None and market.market_id in compiled_rules_by_id:
        return compiled_rules_by_id[market.market_id]
    return compile_market_rules(market)


def scan_endgame_data_bonds(
    markets: Sequence[MarketCandidate],
    books: Mapping[str, OrderBookSnapshot],
    settings: Settings,
    *,
    compiled_rules_by_id: Mapping[str, CompiledMarketRules] | None = None,
    min_price: float = 0.93,
    max_hours_to_resolution: float = 72.0,
    now: datetime | None = None,
) -> list[StructuralSignal]:
    """Identify capped ``post_only`` resting bids on objective data-oracle endgame markets.

    Strictly excludes ``uma_judgment`` / ``uma_objective`` subjective contracts, disputed states,
    unverified rules, and prices above ``settings.endgame_bond_max_price`` (<= 0.98).
    """
    if not settings.enable_endgame_data_bonds:
        return []

    ts_now = (now or datetime.now(UTC)).astimezone(UTC)
    max_bond_price = min(0.98, float(settings.endgame_bond_max_price))
    signals: list[StructuralSignal] = []

    for market in markets:
        if not market.active or market.closed or not market.accepting_orders:
            continue
        if market.is_augmented_placeholder or market.is_other_or_placeholder:
            continue
        if (market.uma_state or "").strip().lower() in _DISPUTED_OR_PROPOSED_UMA:
            continue

        compiled = _compiled_for(market, compiled_rules_by_id)
        if not compiled.is_tradable_rule:
            continue
        if compiled.oracle_kind not in _DATA_ORACLE_KINDS:
            continue

        if market.end_date is not None:
            end_dt = (
                market.end_date.astimezone(UTC)
                if market.end_date.tzinfo is not None
                else market.end_date.replace(tzinfo=UTC)
            )
            hours_left = (end_dt - ts_now).total_seconds() / 3600.0
            if hours_left < 0.0 or hours_left > max_hours_to_resolution:
                continue

        # Check YES or NO side inside [min_price, max_bond_price]
        side_candidates: list[tuple[OutcomeSide, str, float]] = [
            (OutcomeSide.YES, market.yes_token_id, market.yes_price),
            (OutcomeSide.NO, market.no_token_id, market.no_price),
        ]
        for outcome, token_id, ref_price in side_candidates:
            book = books.get(token_id)
            if book is None or book.best_ask is None:
                continue
            mid = book.mid_price if book.mid_price is not None else ref_price
            if not (min_price <= mid <= max_bond_price):
                continue

            tick = Decimal(str(book.tick_size or 0.01))
            ask_dec = Decimal(str(book.best_ask))
            bid_dec = Decimal(str(book.best_bid)) if book.best_bid is not None else (ask_dec - tick)
            # Post-only bid strictly below ask and capped at max_bond_price
            post_bid = min(ask_dec - tick, Decimal(str(max_bond_price)), max(bid_dec, Decimal(str(min_price))))
            if post_bid < Decimal(str(min_price)) or post_bid >= Decimal("1.00"):
                continue

            bid_price = float(post_bid)
            cap_usd = min(settings.max_trade_usd, 25.0)
            shares = round(cap_usd / bid_price, 6)
            min_size = max(market.min_order_size, book.min_order_size)
            if shares < min_size:
                continue

            all_in_cost = round(shares * bid_price, 4)
            min_payout = round(shares * 1.0, 4)
            # Discount expected edge by objective dispute hazard
            expected_net = round(min_payout * (1.0 - compiled.dispute_hazard) - all_in_cost, 4)
            if expected_net <= 0.0:
                continue

            signals.append(
                StructuralSignal(
                    kind="endgame_data_bond",
                    market_ids=[market.market_id],
                    legs=[
                        {
                            "market_id": market.market_id,
                            "token_id": token_id,
                            "outcome": outcome.value,
                            "side": "BUY",
                            "price": bid_price,
                            "shares": shares,
                            "post_only": True,
                        }
                    ],
                    min_terminal_payout_usd=min_payout,
                    all_in_cost_usd=all_in_cost,
                    net_edge_usd=expected_net,
                    rules_verified=True,
                    notes=[
                        f"oracle={compiled.oracle_kind}",
                        f"rules_hash={compiled.rules_hash[:12]}",
                        f"dispute_hazard={compiled.dispute_hazard}",
                    ],
                )
            )
    return signals


def scan_barrier_implications(
    markets: Sequence[MarketCandidate],
    books: Mapping[str, OrderBookSnapshot],
    settings: Settings,
    *,
    compiled_rules_by_id: Mapping[str, CompiledMarketRules] | None = None,
) -> list[StructuralSignal]:
    """Detect deterministic barrier-implication violations on identical factor, source, and window.

    If event A implies event B (``P(A) <= P(B)``), buying ``NO_A + YES_B`` guarantees a terminal
    payout of at least ``$1.00`` per share in every possible state:
    - ``(A=0, B=0)`` -> ``NO_A`` pays ``$1.00``
    - ``(A=0, B=1)`` -> ``NO_A + YES_B`` pays ``$2.00``
    - ``(A=1, B=1)`` -> ``YES_B`` pays ``$1.00``
    - ``(A=1, B=0)`` -> impossible under identical verified resolution rules.
    """
    grouped: dict[tuple[str, str, str, str], list[tuple[float, MarketCandidate, CompiledMarketRules]]] = defaultdict(list)

    for market in markets:
        if not market.active or market.closed or not market.accepting_orders:
            continue
        if market.is_augmented_placeholder or market.is_other_or_placeholder:
            continue
        if (market.uma_state or "").strip().lower() in _DISPUTED_OR_PROPOSED_UMA:
            continue
        factor = (market.risk_factor or "").strip().lower()
        if not factor or factor == "uncategorized":
            continue

        compiled = _compiled_for(market, compiled_rules_by_id)
        if not compiled.is_tradable_rule:
            continue
        source_key = _normalize_source_key(compiled.primary_source or market.resolution_source)
        if not source_key:
            continue

        parsed = parse_barrier_spec(market)
        if parsed is None:
            continue
        direction, strike, deadline_key = parsed
        grouped[(factor, source_key, direction, deadline_key)].append((strike, market, compiled))

    signals: list[StructuralSignal] = []
    min_edge_per_share = max(0.005, settings.min_net_arb_edge_per_share)

    for (factor, source_key, direction, deadline_key), entries in grouped.items():
        if len(entries) < 2:
            continue
        # Sort so that entries[i] implies entries[j] for i < j:
        # - For "dip" (<= K): lower strike K1 < K2 => dipping to <= K1 implies dipping to <= K2
        # - For "reach" (>= K): higher strike K1 > K2 => reaching >= K1 implies reaching >= K2
        ordered = sorted(entries, key=lambda x: x[0], reverse=(direction == "reach"))

        for i in range(len(ordered)):
            strike_a, mkt_a, rules_a = ordered[i]
            book_no_a = books.get(mkt_a.no_token_id)
            if book_no_a is None or book_no_a.best_ask is None:
                continue
            for j in range(i + 1, len(ordered)):
                strike_b, mkt_b, rules_b = ordered[j]
                if strike_a == strike_b or mkt_a.market_id == mkt_b.market_id:
                    continue
                book_yes_b = books.get(mkt_b.yes_token_id)
                if book_yes_b is None or book_yes_b.best_ask is None:
                    continue

                # Evaluate maker-first resting legs (0 taker fee) and taker ask crossing
                min_shares = max(
                    mkt_a.min_order_size,
                    mkt_b.min_order_size,
                    book_no_a.min_order_size,
                    book_yes_b.min_order_size,
                    5.0,
                )
                ask_no_a = book_no_a.best_ask
                ask_yes_b = book_yes_b.best_ask
                fee_no_a = mkt_a.fee_schedule.taker_fee_per_share(ask_no_a)
                fee_yes_b = mkt_b.fee_schedule.taker_fee_per_share(ask_yes_b)
                taker_unit_cost = ask_no_a + fee_no_a + ask_yes_b + fee_yes_b

                post_only = False
                unit_cost = taker_unit_cost
                leg_a_price = ask_no_a
                leg_b_price = ask_yes_b

                if taker_unit_cost >= (1.0 - min_edge_per_share) and settings.prefer_maker_post_only:
                    # Check passive maker resting bids inside best ask
                    tick_a = book_no_a.tick_size or 0.01
                    tick_b = book_yes_b.tick_size or 0.01
                    bid_no_a = book_no_a.best_bid if book_no_a.best_bid is not None else max(tick_a, ask_no_a - tick_a)
                    bid_yes_b = book_yes_b.best_bid if book_yes_b.best_bid is not None else max(tick_b, ask_yes_b - tick_b)
                    maker_a = min(ask_no_a - tick_a, bid_no_a + tick_a)
                    maker_b = min(ask_yes_b - tick_b, bid_yes_b + tick_b)
                    maker_unit_cost = maker_a + maker_b
                    if maker_a > 0 and maker_b > 0 and maker_unit_cost < (1.0 - min_edge_per_share):
                        post_only = True
                        unit_cost = maker_unit_cost
                        leg_a_price = round(maker_a, 4)
                        leg_b_price = round(maker_b, 4)

                edge_per_share = 1.0 - unit_cost
                if edge_per_share < min_edge_per_share:
                    continue

                budget = settings.max_trade_usd
                shares = round(min(budget / unit_cost, 100.0), 4)
                if shares < min_shares:
                    continue

                all_in_cost = round(shares * unit_cost, 4)
                min_payout = round(shares * 1.0, 4)
                net_edge = round(min_payout - all_in_cost, 4)

                signals.append(
                    StructuralSignal(
                        kind="barrier_implication",
                        market_ids=[mkt_a.market_id, mkt_b.market_id],
                        legs=[
                            {
                                "market_id": mkt_a.market_id,
                                "token_id": mkt_a.no_token_id,
                                "outcome": OutcomeSide.NO.value,
                                "side": "BUY",
                                "price": round(leg_a_price, 4),
                                "shares": shares,
                                "post_only": post_only,
                            },
                            {
                                "market_id": mkt_b.market_id,
                                "token_id": mkt_b.yes_token_id,
                                "outcome": OutcomeSide.YES.value,
                                "side": "BUY",
                                "price": round(leg_b_price, 4),
                                "shares": shares,
                                "post_only": post_only,
                            },
                        ],
                        min_terminal_payout_usd=min_payout,
                        all_in_cost_usd=all_in_cost,
                        net_edge_usd=net_edge,
                        rules_verified=True,
                        notes=[
                            f"factor={factor}",
                            f"source={source_key}",
                            f"direction={direction}",
                            f"implication:{strike_a:g}->{strike_b:g}@{deadline_key}",
                            f"rules={rules_a.rules_hash[:8]},{rules_b.rules_hash[:8]}",
                        ],
                    )
                )
    return signals


def scan_negrisk_baskets(
    markets: Sequence[MarketCandidate],
    books: Mapping[str, OrderBookSnapshot],
    settings: Settings,
    *,
    compiled_rules_by_id: Mapping[str, CompiledMarketRules] | None = None,
) -> list[StructuralSignal]:
    """Detect complete non-augmented NegRisk basket dislocations (YES sum < 1 or NO sum < N - 1).

    Strictly skips augmented NegRisk events (``neg_risk_augmented=True``) and placeholder/Other slots.
    """
    by_group: dict[str, list[MarketCandidate]] = defaultdict(list)
    for market in markets:
        if not market.neg_risk:
            continue
        group_key = market.neg_risk_market_id or market.event_id
        if not group_key:
            continue
        by_group[group_key].append(market)

    signals: list[StructuralSignal] = []
    min_edge_per_share = max(0.005, settings.min_net_arb_edge_per_share)

    for group_key, siblings in by_group.items():
        if len(siblings) < 2:
            continue
        # Reject entire basket if augmented, placeholder, closed, disputed, or rules unverified
        if any(
            m.neg_risk_augmented
            or m.is_augmented_placeholder
            or m.is_other_or_placeholder
            or not m.active
            or m.closed
            or not m.accepting_orders
            or (m.uma_state or "").strip().lower() in _DISPUTED_OR_PROPOSED_UMA
            for m in siblings
        ):
            continue

        compiled_list = [_compiled_for(m, compiled_rules_by_id) for m in siblings]
        if not all(c.is_tradable_rule for c in compiled_list):
            continue

        # 1. Check complete YES basket (payout = $1.00)
        yes_legs: list[dict[str, object]] = []
        yes_unit_cost = 0.0
        yes_ok = True
        min_shares = 5.0
        for m in siblings:
            b = books.get(m.yes_token_id)
            if b is None or b.best_ask is None:
                yes_ok = False
                break
            fee = m.fee_schedule.taker_fee_per_share(b.best_ask)
            yes_unit_cost += b.best_ask + fee
            min_shares = max(min_shares, m.min_order_size, b.min_order_size)
            yes_legs.append(
                {
                    "market_id": m.market_id,
                    "token_id": m.yes_token_id,
                    "outcome": OutcomeSide.YES.value,
                    "side": "BUY",
                    "price": round(b.best_ask, 4),
                    "post_only": False,
                }
            )

        if yes_ok and yes_unit_cost < (1.0 - min_edge_per_share):
            shares = round(min(settings.max_trade_usd / yes_unit_cost, 100.0), 4)
            if shares >= min_shares:
                for leg in yes_legs:
                    leg["shares"] = shares
                all_in = round(shares * yes_unit_cost, 4)
                payout = round(shares * 1.0, 4)
                signals.append(
                    StructuralSignal(
                        kind="negrisk_sum",
                        market_ids=[m.market_id for m in siblings],
                        legs=yes_legs,
                        min_terminal_payout_usd=payout,
                        all_in_cost_usd=all_in,
                        net_edge_usd=round(payout - all_in, 4),
                        rules_verified=True,
                        notes=[f"group={group_key}", f"basket=YES({len(siblings)})"],
                    )
                )

        # 2. Check complete NO basket (exactly N-1 NO tokens pay $1.00 each -> payout = N - 1)
        no_legs: list[dict[str, object]] = []
        no_unit_cost = 0.0
        no_ok = True
        no_min_shares = 5.0
        for m in siblings:
            b = books.get(m.no_token_id)
            if b is None or b.best_ask is None:
                no_ok = False
                break
            fee = m.fee_schedule.taker_fee_per_share(b.best_ask)
            no_unit_cost += b.best_ask + fee
            no_min_shares = max(no_min_shares, m.min_order_size, b.min_order_size)
            no_legs.append(
                {
                    "market_id": m.market_id,
                    "token_id": m.no_token_id,
                    "outcome": OutcomeSide.NO.value,
                    "side": "BUY",
                    "price": round(b.best_ask, 4),
                    "post_only": False,
                }
            )

        no_payout_unit = float(len(siblings) - 1)
        if no_ok and no_unit_cost < (no_payout_unit - min_edge_per_share):
            shares = round(min(settings.max_trade_usd / no_unit_cost, 100.0), 4)
            if shares >= no_min_shares:
                for leg in no_legs:
                    leg["shares"] = shares
                all_in = round(shares * no_unit_cost, 4)
                payout = round(shares * no_payout_unit, 4)
                signals.append(
                    StructuralSignal(
                        kind="negrisk_sum",
                        market_ids=[m.market_id for m in siblings],
                        legs=no_legs,
                        min_terminal_payout_usd=payout,
                        all_in_cost_usd=all_in,
                        net_edge_usd=round(payout - all_in, 4),
                        rules_verified=True,
                        notes=[f"group={group_key}", f"basket=NO({len(siblings)})"],
                    )
                )

    return signals


def scan_structural_opportunities(
    markets: Sequence[MarketCandidate],
    books: Mapping[str, OrderBookSnapshot],
    settings: Settings,
    *,
    compiled_rules_by_id: Mapping[str, CompiledMarketRules] | None = None,
    now: datetime | None = None,
) -> list[StructuralSignal]:
    """Run all enabled rule-verified structural & endgame scanners."""
    signals: list[StructuralSignal] = []
    if settings.enable_endgame_data_bonds:
        signals.extend(
            scan_endgame_data_bonds(
                markets,
                books,
                settings,
                compiled_rules_by_id=compiled_rules_by_id,
                now=now,
            )
        )
    if settings.enable_structural_scanner:
        signals.extend(
            scan_barrier_implications(
                markets,
                books,
                settings,
                compiled_rules_by_id=compiled_rules_by_id,
            )
        )
        signals.extend(
            scan_negrisk_baskets(
                markets,
                books,
                settings,
                compiled_rules_by_id=compiled_rules_by_id,
            )
        )
    signals.sort(key=lambda s: s.net_edge_usd, reverse=True)
    return signals
