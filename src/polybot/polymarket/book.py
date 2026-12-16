"""Normalize SDK snapshots once. All executable limits round towards less risk."""

import re
from datetime import datetime
from decimal import ROUND_CEILING, ROUND_FLOOR, Decimal, InvalidOperation
from time import monotonic_ns, time_ns

from polymarket import OrderBook
from polymarket.streams import MarketBookPayload

from polybot.models import (
    ArbOpportunity,
    FeeScheduleModel,
    MarketCandidate,
    OrderBookSnapshot,
    OrderSide,
)

type Number = Decimal | int | float | str

TICKS = frozenset(map(Decimal, ("0.1", "0.01", "0.005", "0.0025", "0.001", "0.0001")))


def decimal(value: Number) -> Decimal:
    try:
        result = Decimal(str(value))
    except InvalidOperation:
        raise ValueError("Expected a finite amount") from None
    if not result.is_finite():
        raise ValueError("Expected a finite amount")
    return result


def condition_key(condition_id: str) -> str:
    """Normalize a structural bytes31 ID to its zero-padded wire representation."""
    if not re.fullmatch(r"0x[0-9a-fA-F]{62}(?:[0-9a-fA-F]{2})?", condition_id):
        raise ValueError("invalid_condition_id")
    return condition_id.lower().ljust(66, "0")


def monotonic_ms() -> int:
    return monotonic_ns() // 1_000_000


def timestamp_ms(timestamp: datetime | None) -> int | None:
    return int(timestamp.timestamp() * 1000) if timestamp is not None else None


class MarketBook(OrderBookSnapshot):
    condition_id: str = ""
    neg_risk: bool | None = None


def normalize_book(raw: OrderBook | MarketBookPayload) -> MarketBook:
    """The SDK puts both best levels last. Never expose those lists to execution."""
    book = MarketBook.from_levels(
        raw.asset_id,
        raw.bids,
        raw.asks,
        min_order_size=raw.min_order_size,
        tick_size=raw.tick_size,
        server_timestamp_ms=timestamp_ms(raw.timestamp),
        received_monotonic_ms=monotonic_ms(),
    )
    book.condition_id = raw.condition_id
    book.neg_risk = raw.neg_risk
    validate_book(book)
    return book


def is_fresh(book: OrderBookSnapshot, max_age_ms: int) -> bool:
    received = book.received_monotonic_ms
    server = book.server_timestamp_ms
    return (
        received is not None
        and 0 <= monotonic_ms() - received <= max_age_ms
        and (server is None or abs(time_ns() // 1_000_000 - server) <= max_age_ms)
    )


def validate_book(book: OrderBookSnapshot, market: MarketCandidate | None = None) -> None:
    tick = decimal(book.tick_size)
    if not book.token_id or tick not in TICKS or decimal(book.min_order_size) <= 0:
        raise ValueError("invalid_book_metadata")
    if book.spread is not None and book.spread < 0:
        raise ValueError("crossed_book")
    for level in (*book.asks, *book.bids):
        if not 0 < level.price_dec < 1 or level.price_dec % tick or not level.size_dec.is_finite():
            raise ValueError("invalid_book_level")
    if market is not None and (
        book.token_id not in (market.yes_token_id, market.no_token_id)
        or book.tick_size != market.tick_size
        or book.min_order_size != market.min_order_size
        or isinstance(book, MarketBook)
        and (
            condition_key(book.condition_id) != condition_key(market.condition_id)
            or book.neg_risk != market.neg_risk
        )
    ):
        raise ValueError("book_market_mismatch")


def quantize_price(price: Number, tick_size: Number, side: OrderSide | str) -> Decimal:
    tick = decimal(tick_size)
    if tick not in TICKS:
        raise ValueError("unsupported_tick_size")
    rounding = ROUND_FLOOR if OrderSide(side) == OrderSide.BUY else ROUND_CEILING
    result = (decimal(price) / tick).to_integral_value(rounding=rounding) * tick
    if not tick <= result <= 1 - tick:
        raise ValueError("invalid_price_limit")
    return result


def quantize_shares(shares: Number, min_order_size: Number) -> Decimal:
    qty = decimal(shares).quantize(Decimal("0.01"), rounding=ROUND_FLOOR)
    if qty <= 0 or qty < decimal(min_order_size):
        raise ValueError("below_min_order_size")
    return qty


def fee_usd(
    shares: Number, price: Number, fees: FeeScheduleModel, *, post_only: bool = False
) -> Decimal:
    if post_only and fees.taker_only:
        return Decimal(0)
    return fees.total_taker_fee_decimal(decimal(shares), decimal(price))


def quote_complementary_pair(
    yes_book: OrderBookSnapshot,
    no_book: OrderBookSnapshot,
    target_shares: Number,
    yes_fees: FeeScheduleModel,
    no_fees: FeeScheduleModel,
    max_book_age_ms: int,
    max_pair_skew_ms: int,
    gas_reserve_usd: Number,
    *,
    min_net_edge_per_share: Number = "0.01",
    market: MarketCandidate | None = None,
) -> ArbOpportunity:
    """Price both legs at equal rounded size. Execution also requires a bound market."""
    result = ArbOpportunity(
        market_id=market.market_id if market else "",
        condition_id=market.condition_id if market else "",
    )
    if market:
        result.settlement_route = market.settlement_route
    try:
        gas, margin = decimal(gas_reserve_usd), decimal(min_net_edge_per_share)
        if any(
            not isinstance(f, FeeScheduleModel) or not decimal(f.rate).is_finite()
            for f in (yes_fees, no_fees)
        ):
            raise ValueError("unverified_fee_schedule")
        if gas < 0 or margin < 0:
            raise ValueError("negative_reserve")
        if (
            yes_book.token_id == no_book.token_id
            or market
            and (
                market.is_augmented_placeholder
                or market.is_other_or_placeholder
                or yes_book.token_id != market.yes_token_id
                or no_book.token_id != market.no_token_id
            )
        ):
            raise ValueError("not_complementary")
        if (
            isinstance(yes_book, MarketBook)
            and isinstance(no_book, MarketBook)
            and (
                condition_key(yes_book.condition_id) != condition_key(no_book.condition_id)
                or yes_book.neg_risk != no_book.neg_risk
            )
        ):
            raise ValueError("mixed_conditions")
        for book in (yes_book, no_book):
            validate_book(book, market)
            if not is_fresh(book, max_book_age_ms):
                raise ValueError("stale_book")
        for a, b in (
            (yes_book.received_monotonic_ms, no_book.received_monotonic_ms),
            (yes_book.server_timestamp_ms, no_book.server_timestamp_ms),
        ):
            if a is not None and b is not None and abs(a - b) > max_pair_skew_ms:
                raise ValueError("book_skew")
        qty = quantize_shares(target_shares, max(yes_book.min_order_size, no_book.min_order_size))
    except ValueError as exc:
        result.reject_reason = str(exc)
        return result
    result.target_shares = float(qty)
    result.yes_quote = yes = yes_book.walk_buy_vwap(qty, yes_fees)
    result.no_quote = no = no_book.walk_buy_vwap(qty, no_fees)
    if not yes.feasible or not no.feasible:
        result.reject_reason = yes.reject_reason or no.reject_reason
        return result
    cost = decimal(yes.notional_usd) + decimal(no.notional_usd)
    fees = decimal(yes.fee_usd) + decimal(no.fee_usd)
    pnl = qty - cost - fees - gas
    result.combined_cost_usd = float(cost)
    result.total_fee_usd = float(fees)
    result.expected_payout_usd = float(qty)
    result.gas_reserve_usd = float(gas)
    result.net_profit_usd = float(pnl)
    result.net_edge_per_share = float(pnl / qty)
    result.feasible = pnl > qty * margin
    if not result.feasible:
        result.reject_reason = "insufficient_net_edge"
    return result
