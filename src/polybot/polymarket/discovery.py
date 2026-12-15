"""Gamma binary market mapping and validation for the three Polygon ledgers."""

import re

from polymarket import AsyncPublicClient, Market
from polymarket._internal.protocol import is_v2_position_id

from polybot.models import (
    FeeScheduleModel,
    MarketCandidate,
    OutcomeSide,
    SettlementRoute,
    utc_now,
)
from polybot.polymarket.book import TICKS, decimal

_PLACEHOLDER = re.compile(
    r"\b(?:other(?:s)?|placeholder|unnamed|tbd|(?:candidate|team|player|option)\s+[a-z0-9])\b",
    re.IGNORECASE,
)


def settlement_route(version: str, neg_risk: bool) -> SettlementRoute:
    if type(neg_risk) is not bool:
        raise ValueError("missing_neg_risk")
    if version == "v2":
        return SettlementRoute.V2_EXCHANGE_V3
    if version == "v1":
        return SettlementRoute.V1_NEGRISK if neg_risk else SettlementRoute.V1_STANDARD
    raise ValueError("unsupported_market_version")


def asset_id(market: MarketCandidate, outcome: OutcomeSide | str) -> str:
    return market.yes_token_id if OutcomeSide(outcome) == OutcomeSide.YES else market.no_token_id


def validate_identity(market: MarketCandidate) -> None:
    if market.settlement_route != settlement_route(market.protocol_version, market.neg_risk):
        raise ValueError("settlement_route_mismatch")
    ids = market.yes_token_id, market.no_token_id
    if (
        not market.market_id
        or ids[0] == ids[1]
        or any(
            not re.fullmatch(r"[1-9][0-9]{0,77}", token) or int(token) >= 2**256 for token in ids
        )
    ):
        raise ValueError("invalid_outcome_ids")
    condition = market.condition_id.lower()
    if market.protocol_version == "v2":
        if not re.fullmatch(r"0x[0-9a-f]{62}(?:00)?", condition):
            raise ValueError("invalid_v2_condition")
        # Only BinaryModule and NegRiskModule support these two complementary outcomes.
        base = int(condition[:64] + "00", 16)
        if (
            ids != (market.yes_position_id, market.no_position_id)
            or base >> 248 != (2 if market.neg_risk else 1)
            or not is_v2_position_id(ids[0])
            or (int(ids[0]), int(ids[1])) != (base, base + 1)
        ):
            raise ValueError("position_id_mismatch")
    elif (
        not re.fullmatch(r"0x[0-9a-f]{64}", condition)
        or not int(condition, 16)
        or any(is_v2_position_id(token) for token in ids)
    ):
        raise ValueError("invalid_ctf_condition_or_token")


def validate_tradable(market: MarketCandidate) -> None:
    validate_identity(market)
    if (
        market.is_augmented_placeholder
        or not market.active
        or market.closed
        or not market.accepting_orders
        or market.resolution_status in ("resolved", "settled", "disputed", "proposed")
        or market.end_date
        and (not market.end_date.tzinfo or market.end_date <= utc_now())
    ):
        raise ValueError("market_unavailable")
    if market.fees_enabled != (decimal(market.fee_schedule.rate) > 0):
        raise ValueError("unverified_fee_schedule")


def map_market(m: Market, *, augmented: bool = False) -> MarketCandidate:
    """The SDK's yes/no fields follow Gamma array order, even when labels are reversed."""
    state, metrics, prices, trading = m.state, m.metrics, m.prices, m.trading
    route = settlement_route(m.version, state.neg_risk)
    if not m.condition_id or not m.question or m.instrument is not None:
        raise ValueError("unsupported_instrument")
    outcomes = (m.outcomes.yes, m.outcomes.no)
    labels = {o.label.casefold(): o for o in outcomes}
    if labels.keys() != {"yes", "no"}:
        raise ValueError("non_binary_market")
    yes, no = labels["yes"], labels["no"]
    v2 = m.version == "v2"
    if v2:
        position_ids = m.__dict__.get("position_ids")
        if position_ids and tuple(o.position_id for o in outcomes) != tuple(position_ids):
            raise ValueError("position_id_mismatch")
    if trading.minimum_tick_size not in TICKS or (trading.minimum_order_size or 0) <= 0:
        raise ValueError("invalid_order_constraints")
    schedule = trading.fee_schedule
    if trading.fees_enabled is None or trading.fees_enabled != bool(schedule and schedule.rate > 0):
        raise ValueError("unverified_fee_schedule")
    fees = (
        FeeScheduleModel.model_validate(schedule, from_attributes=True)
        if schedule
        else FeeScheduleModel()
    )
    event = m.events[0] if m.events else None
    placeholder = bool(
        state.neg_risk
        and (
            augmented
            or _PLACEHOLDER.search(m.group_item_title or "")
            or _PLACEHOLDER.search(m.question)
        )
    )
    resolution = m.resolution
    status = resolution.resolution_status if v2 else resolution.uma_resolution_status
    market = MarketCandidate(
        market_id=m.id,
        condition_id=m.condition_id,
        question=m.question,
        slug=m.slug or "",
        event_id=event.id if event else "",
        event_title=(event.title or "") if event else "",
        category=m.category or "",
        protocol_version=m.version,
        settlement_route=route,
        neg_risk=state.neg_risk,
        is_augmented_placeholder=placeholder,
        # The foundation's token_id is the effective CLOB asset on either protocol.
        yes_token_id=yes.position_id if v2 else yes.token_id,
        no_token_id=no.position_id if v2 else no.token_id,
        yes_position_id=yes.position_id if v2 else None,
        no_position_id=no.position_id if v2 else None,
        yes_price=yes.price,
        no_price=no.price,
        best_bid=prices.best_bid,
        best_ask=prices.best_ask,
        spread=prices.spread,
        liquidity_usd=metrics.liquidity_num
        if metrics.liquidity_num is not None
        else metrics.liquidity or 0,
        volume_24h_usd=metrics.volume_24hr or 0,
        min_order_size=trading.minimum_order_size,
        tick_size=trading.minimum_tick_size,
        fees_enabled=trading.fees_enabled,
        fee_schedule=fees,
        active=state.active is True and not state.archived,
        closed=state.closed is not False,
        accepting_orders=state.accepting_orders is True
        and state.enable_order_book is not False
        and not placeholder,
        end_date=state.end_date,
        resolution_status=status,
        resolution_source=resolution.source,
    )
    validate_identity(market)
    return market


async def candidate(
    client: AsyncPublicClient, raw: Market, events: dict[str, bool]
) -> MarketCandidate:
    """Gamma's nested MarketEvent reference omits the augmented flag."""
    augmented = False
    if raw.state.neg_risk and raw.events:
        event_id = raw.events[0].id
        if event_id not in events:
            event = await client.get_event(id=event_id)
            events[event_id] = bool(event.trading.neg_risk_augmented)
        augmented = events[event_id]
    return map_market(raw, augmented=augmented)


async def discover_markets(client: AsyncPublicClient, limit: int) -> list[MarketCandidate]:
    if limit <= 0:
        return []
    markets = []
    events = {}
    pages = client.list_markets(
        closed=False, order="volume24hr", ascending=False, page_size=min(100, limit)
    )
    async for page in pages:
        for raw in page.items:
            try:
                market = await candidate(client, raw, events)
                validate_tradable(market)
            except ValueError:
                continue
            markets.append(market)
            if len(markets) >= limit:
                return markets
    return markets
