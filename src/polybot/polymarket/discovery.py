"""Gamma binary market mapping and validation for the three Polygon ledgers."""

import asyncio
import hashlib
import json
import re
from collections import defaultdict
from collections.abc import Sequence
from itertools import batched

from polymarket import AsyncPublicClient, Market, RequestRejectedError
from polymarket._internal.protocol import is_v2_position_id
from polymarket.models.gamma.clarification import MarketClarification

from polybot.models import (
    FeeScheduleModel,
    MarketCandidate,
    OutcomeSide,
    SettlementRoute,
    utc_now,
)
from polybot.polymarket.book import TICKS, condition_key, decimal
from polybot.polymarket.resolution import PROVISIONAL
from polybot.polymarket.rewards import daily_rate, refresh_rewards

_PLACEHOLDER = re.compile(
    r"\b(?:others?|placeholder|unnamed|tbd|(?:person|candidate|team|player|option|outcome|party|country|company)\s+#?(?:[a-z]|\d+))\b",
    re.IGNORECASE,
)

_FACTORS = (
    ("crypto", "btc", r"bitcoin|btc"),
    ("crypto", "eth", r"ethereum|ether|eth"),
    ("crypto", "sol", r"solana|sol"),
    ("economics", "fed_rates", r"fomc|fed|federal reserve|interest rates?"),
    ("economics", "cpi_inflation", r"cpi|inflation|consumer price index|pce"),
    ("economics", "macro_econ", r"macro|economics|gdp|unemployment|payrolls?|recession|economy"),
    (
        "geopolitics",
        "geopolitics",
        r"geopolitics|ceasefire|invasion|war|ukraine|russia|iran|israel|gaza|nato",
    ),
    (
        "politics",
        "us_politics",
        r"politics|elect(?:ion|oral)s?|trump|congress|senate|republicans?|democrats?|president",
    ),
    ("sports", "sports", r"sports?|football|soccer|nba|nfl|mlb|nhl|tennis|ufc|world cup|vs"),
    ("technology", "tech_ai", r"tech(?:nology)?|ai|openai|gpt|anthropic|google|nvidia|gpu|h100"),
    ("culture", "culture", r"culture|movies?|music|grammy|oscar|box office|entertainment"),
)


def _taxonomy(m: Market) -> tuple[str, str]:
    category = (m.category or "").strip()
    text = (
        " ".join(
            filter(
                None,
                (
                    m.question,
                    *(event.title for event in m.events),
                    m.slug,
                    category,
                    *(tag.label or tag.slug for tag in m.tags),
                    m.trading.fee_type,
                ),
            )
        )
        .lower()
        .replace("_", " ")
    )
    if re.search(r"\b(?:temperature|weather|rain(?:fall)?|snow(?:fall)?|hurricane)\b", text):
        match = re.search(
            r"\b(?:in|at) ([a-z.' -]+?)(?= (?:be|on|by|reach|exceed|hit|for|during|this|before|above|below|between)\b|[?,])",
            text,
        )
        city = re.sub(r"[^a-z]+", "_", match[1]).strip("_") if match else ""
        return category or "weather", f"weather_{city}" if city else "weather"
    for name, factor, pattern in _FACTORS:
        if re.search(rf"\b(?:{pattern})\b", text):
            return category or name, factor
    if m.sports.game_id or m.sports.sports_market_type:
        return category or "sports", "sports"
    return category or "general", "general"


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
        or market.is_other_or_placeholder
        or not market.active
        or market.closed
        or not market.accepting_orders
        or market.resolution_status in ("resolved", "settled", "disputed", "proposed", "challenged")
        or market.uma_state in PROVISIONAL
        or market.end_date
        and (not market.end_date.tzinfo or market.end_date <= utc_now())
    ):
        raise ValueError("market_unavailable")
    rate = decimal(market.fee_schedule.rate)
    if (
        rate < 0
        or (not market.fees_enabled and rate)
        or (market.fees_enabled and "rate" not in market.fee_schedule.model_fields_set)
    ):
        raise ValueError("unverified_fee_schedule")


def map_market(
    m: Market,
    *,
    augmented: bool = False,
    neg_risk_market_id: str = "",
    clarifications: Sequence[MarketClarification] = (),
    clob: dict | None = None,
) -> MarketCandidate:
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
    if (
        trading.fees_enabled is None
        or trading.fees_enabled
        and schedule is None
        or not trading.fees_enabled
        and schedule
        and decimal(schedule.rate) != 0
    ):
        raise ValueError("unverified_fee_schedule")
    fees = (
        FeeScheduleModel.model_validate(schedule, from_attributes=True)
        if schedule
        else FeeScheduleModel()
    )
    event = m.events[0] if m.events else None
    clob = clob or {}
    if clob.get("c") and condition_key(clob["c"]) != condition_key(m.condition_id):
        raise ValueError("wrong_clob_condition")
    if "t" in clob:
        expected = {o.position_id if v2 else o.token_id for o in outcomes}
        tokens = clob["t"]
        if (
            not isinstance(tokens, list)
            or len(tokens) != 2
            or {t.get("t") for t in tokens if isinstance(t, dict)} != expected
        ):
            raise ValueError("wrong_clob_assets")
    if clob.get("nr", state.neg_risk) is not state.neg_risk:
        raise ValueError("wrong_clob_ledger")
    if "fd" in clob:
        fd = clob["fd"]
        if not (fd is None and not trading.fees_enabled) and (
            not isinstance(fd, dict)
            or decimal(fd.get("r")) != decimal(fees.rate)
            or decimal(fd.get("e")) != fees.exponent
            or fd.get("to") is not fees.taker_only
        ):
            raise ValueError("conflicting_fee_schedule")
    for key in ("cbos", "itode"):
        if key in clob and type(clob[key]) is not bool:
            raise ValueError("invalid_clob_flag")
    title = (m.group_item_title or "").strip()
    placeholder = bool(
        state.neg_risk
        and (
            _PLACEHOLDER.search(title or m.question)
            or augmented
            and (
                re.fullmatch("[A-Za-z]", title)
                or not title
                and re.match(r"Will [A-Za-z] (?:win|be)\b", m.question, re.I)
            )
        )
    )
    resolution = m.resolution
    status = resolution.resolution_status if v2 else resolution.uma_resolution_status
    notes = sorted(
        (note for note in clarifications if note.state in (None, "success")),
        key=lambda note: note.id,
    )
    clear_book = clob.get("cbos", False) or any(note.clear_book for note in notes)
    rules = [
        m.question,
        title,
        m.description or "",
        resolution.source or "",
        state.end_date,
        clear_book,
        [(note.id, note.content, note.clear_book) for note in notes],
    ]
    category, factor = _taxonomy(m)
    delay = trading.taker_delay_ms
    if delay is None:
        seconds = trading.__dict__.get("seconds_delay")
        delay = (seconds if seconds is not None else decimal(clob.get("sd", 0))) * 1000
    market = MarketCandidate(
        market_id=m.id,
        condition_id=m.condition_id,
        question=m.question,
        slug=m.slug or "",
        event_id=event.id if event else "",
        event_title=(event.title or "") if event else "",
        category=category,
        risk_factor=factor,
        description=m.description or "",
        clarifications_text="\n".join(note.content for note in notes if note.content),
        rules_hash=hashlib.sha256(json.dumps(rules, default=str).encode()).hexdigest(),
        clear_book_on_start=clear_book,
        taker_delay_ms=delay,
        itode_enabled=clob.get("itode", False),
        game_start_at=m.sports.game_start_time or clob.get("gst") or None,
        neg_risk_market_id=neg_risk_market_id,
        onchain_event_id=resolution.onchain_event_id or "",
        neg_risk_augmented=augmented,
        is_other_or_placeholder=placeholder,
        rewards_min_size=m.rewards.rewards_min_size or 0,
        rewards_max_spread_cents=m.rewards.rewards_max_spread or 0,
        rewards_daily_rate_usd=daily_rate(m.rewards.clob_rewards, m.condition_id),
        uma_state=resolution.uma_resolution_status or "",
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
        min_order_size=clob.get("mos", trading.minimum_order_size),
        tick_size=clob.get("mts", trading.minimum_tick_size),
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
    if decimal(market.tick_size) not in TICKS or decimal(market.min_order_size) <= 0:
        raise ValueError("invalid_clob_constraints")
    return market


async def market_clarifications(
    client: AsyncPublicClient, market_ids: Sequence[str]
) -> dict[str, list[MarketClarification]]:
    notes = defaultdict(list)
    if hasattr(client, "list_market_clarifications"):
        for ids in batched(dict.fromkeys(market_ids), 20):
            async for page in client.list_market_clarifications(market_ids=ids):
                if page.limit_reached:
                    raise RuntimeError("Incomplete clarification history")
                for item in page.items:
                    if item.market_id in ids:
                        notes[item.market_id].append(item)
    return notes


async def candidate(
    client: AsyncPublicClient,
    raw: Market,
    events: dict,
    *,
    clarifications: Sequence[MarketClarification] | None = None,
) -> MarketCandidate:
    """Gamma's nested event omits the augmented flag and legacy group ID."""
    group = None
    siblings = set()
    if raw.state.neg_risk and raw.events:
        event_id = raw.events[0].id
        if event_id not in events:
            events[event_id] = asyncio.create_task(client.get_event(id=event_id))
        event = await events[event_id]
        if getattr(event, "id", event_id) != event_id:
            raise ValueError("wrong_event")
        group = event.trading
        siblings = {m.id for m in getattr(event, "markets", ())}
    if clarifications is None:
        clarifications = (await market_clarifications(client, [raw.id]))[raw.id]
    # SDK 0.24 drops cbos and itode. Use the same public transport as order metadata.
    clob = None
    if hasattr(client, "_ctx") and raw.condition_id and raw.state.closed is False:
        key = condition_key(raw.condition_id)
        clob = await client._ctx.clob.get_json(f"/clob-markets/{key}")
        if not isinstance(clob, dict):
            raise ValueError("invalid_clob_metadata")
    market = map_market(
        raw,
        augmented=bool(group and group.neg_risk_augmented),
        neg_risk_market_id=getattr(group, "neg_risk_market_id", None) or "",
        clarifications=clarifications,
        clob=clob,
    )
    if market.market_id in siblings:
        market.neg_risk_outcome_count = len(siblings)
    return market


async def discover_markets(client: AsyncPublicClient, limit: int) -> list[MarketCandidate]:
    if limit <= 0:
        return []
    markets = []
    events = {}
    pages = client.list_markets(
        closed=False,
        version=("v1", "v2"),
        order="volume24hr",
        ascending=False,
        include_tag=True,
        page_size=min(100, limit),
    )
    async for page in pages:
        notes = await market_clarifications(client, [raw.id for raw in page.items])
        for batch in batched(page.items, min(8, limit)):
            rows = await asyncio.gather(
                *(candidate(client, raw, events, clarifications=notes[raw.id]) for raw in batch),
                return_exceptions=True,
            )
            for market in rows:
                if isinstance(market, ValueError) or (
                    isinstance(market, RequestRejectedError) and market.status == 404
                ):
                    continue
                if isinstance(market, BaseException):
                    raise market
                try:
                    validate_tradable(market)
                except ValueError:
                    continue
                markets.append(market)
                if len(markets) >= limit:
                    break
            if len(markets) >= limit:
                break
        if len(markets) >= limit:
            break
    if hasattr(client, "list_market_rewards"):
        await refresh_rewards(client, markets)
    return markets
