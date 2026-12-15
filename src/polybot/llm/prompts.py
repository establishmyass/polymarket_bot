"""Bayesian market-prior-anchored superforecaster prompts and structured schemas."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from polybot.models import MarketCandidate, OrderBookSnapshot, PositionRecord, ResearchBundle

SYSTEM_PROMPT = """You are a calibrated Bayesian superforecaster evaluating binary prediction markets on Polymarket.

Forecasting discipline:
1. Anchor on the current market price as an informative prior incorporating public consensus.
2. Perform explicit base-rate and reference-class analysis before updating away from the market prior.
3. Deviate significantly from the market price ONLY when concrete, recent, verifiable evidence in the provided research snippets or structural market rules justifies it.
4. Account for resolution criteria, exact wording, deadline/horizon, and non-linear trading fees.
5. Every reasoning bullet in `why_bullets` MUST cite one or more valid integer snippet IDs from the numbered research list (e.g. [1], [2]). If no research snippets support a bullet (or no snippets are provided), set `sources` to []. Never fabricate snippet IDs.
6. Provide concise `key_risks` and concrete `invalidation_triggers` that would falsify your thesis.
7. Output ONLY valid JSON matching the required schema. Do not wrap in prose."""


FORECAST_JSON_SCHEMA: dict[str, Any] = {
    "type": "object",
    "additionalProperties": False,
    "required": [
        "raw_probability_yes",
        "confidence",
        "recommended_side",
        "recommended_action",
        "why_bullets",
        "key_risks",
        "invalidation_triggers",
    ],
    "properties": {
        "raw_probability_yes": {
            "type": "number",
            "minimum": 0.001,
            "maximum": 0.999,
            "description": "Calibrated probability (0.001 to 0.999) that the market resolves YES.",
        },
        "confidence": {
            "type": "number",
            "minimum": 0.0,
            "maximum": 1.0,
            "description": "Epistemic confidence (0.0 to 1.0) in the estimate based on evidence quality.",
        },
        "recommended_side": {
            "type": ["string", "null"],
            "enum": ["YES", "NO", None],
            "description": "Preferred outcome side if edge exists, else null.",
        },
        "recommended_action": {
            "type": "string",
            "enum": ["BUY_YES", "BUY_NO", "HOLD", "EXIT", "SKIP"],
            "description": "Recommended trading action.",
        },
        "why_bullets": {
            "type": "array",
            "items": {
                "type": "object",
                "additionalProperties": False,
                "required": ["text", "sources"],
                "properties": {
                    "text": {"type": "string"},
                    "sources": {
                        "type": "array",
                        "items": {"type": "integer"},
                    },
                },
            },
            "description": "Concise reasoning bullets citing numbered research snippet IDs.",
        },
        "key_risks": {
            "type": "array",
            "items": {"type": "string"},
            "description": "Primary risks or uncertainties that could prove the forecast wrong.",
        },
        "invalidation_triggers": {
            "type": "array",
            "items": {"type": "string"},
            "description": "Specific observable events or news that would invalidate this thesis.",
        },
    },
}


GEMINI_FORECAST_SCHEMA: dict[str, Any] = {
    "type": "OBJECT",
    "required": [
        "raw_probability_yes",
        "confidence",
        "recommended_action",
        "why_bullets",
        "key_risks",
        "invalidation_triggers",
    ],
    "properties": {
        "raw_probability_yes": {"type": "NUMBER"},
        "confidence": {"type": "NUMBER"},
        "recommended_side": {
            "type": "STRING",
            "enum": ["YES", "NO", "NONE"],
            "nullable": True,
        },
        "recommended_action": {
            "type": "STRING",
            "enum": ["BUY_YES", "BUY_NO", "HOLD", "EXIT", "SKIP"],
        },
        "why_bullets": {
            "type": "ARRAY",
            "items": {
                "type": "OBJECT",
                "required": ["text", "sources"],
                "properties": {
                    "text": {"type": "STRING"},
                    "sources": {
                        "type": "ARRAY",
                        "items": {"type": "INTEGER"},
                    },
                },
            },
        },
        "key_risks": {
            "type": "ARRAY",
            "items": {"type": "STRING"},
        },
        "invalidation_triggers": {
            "type": "ARRAY",
            "items": {"type": "STRING"},
        },
    },
}


def _fmt_price(val: float | None) -> str:
    if val is None:
        return "N/A"
    return f"{val:.4f} ({val * 100:.1f}c)"


def build_forecast_messages(
    market: MarketCandidate,
    research: ResearchBundle,
    *,
    orderbook: OrderBookSnapshot | None = None,
    existing_position: PositionRecord | dict[str, Any] | None = None,
    now: datetime | None = None,
) -> tuple[str, str]:
    """Build ``(system_prompt, user_prompt)`` for Bayesian market forecasting."""
    ts_now = now or datetime.now(UTC)

    yes_bid = orderbook.best_bid if orderbook and orderbook.best_bid is not None else market.best_bid
    yes_ask = orderbook.best_ask if orderbook and orderbook.best_ask is not None else market.best_ask
    spread = orderbook.spread if orderbook and orderbook.spread is not None else market.spread

    no_bid = round(1.0 - yes_ask, 4) if yes_ask is not None else None
    no_ask = round(1.0 - yes_bid, 4) if yes_bid is not None else None

    if market.end_date is not None:
        end_dt = market.end_date
        if end_dt.tzinfo is None:
            end_dt = end_dt.replace(tzinfo=UTC)
        delta_hours = max(0.0, (end_dt - ts_now).total_seconds() / 3600.0)
        horizon_str = f"{delta_hours / 24.0:.2f} days ({delta_hours:.1f} hours, ends {end_dt.astimezone(UTC).isoformat()})"
    else:
        horizon_str = "Unknown end date"

    fee = market.fee_schedule
    fee_at_mid = fee.taker_fee_per_share(market.yes_price)
    fee_str = (
        f"rate={fee.rate}, exponent={fee.exponent}, taker_only={fee.taker_only}, "
        f"est_taker_fee_at_mid={fee_at_mid:.4f}/share"
        if fee.rate > 0
        else "0% fee (fee-free market)"
    )

    lines: list[str] = [
        f"Current UTC time: {ts_now.astimezone(UTC).isoformat()}",
        "",
        "=== MARKET SNAPSHOT ===",
        f"Question: {market.question}",
        f"Event: {market.event_title or 'N/A'} | Category: {market.category or 'N/A'}",
        f"Market Prior (YES): {_fmt_price(market.yes_price)} | Implied NO: {_fmt_price(market.no_price)}",
        f"YES Orderbook: best_bid={_fmt_price(yes_bid)} | best_ask={_fmt_price(yes_ask)} | spread={_fmt_price(spread)}",
        f"Implied NO Book: best_bid={_fmt_price(no_bid)} | best_ask={_fmt_price(no_ask)}",
        f"Liquidity: ${market.liquidity_usd:,.2f} | 24h Volume: ${market.volume_24h_usd:,.2f}",
        f"Time to Resolution: {horizon_str}",
        f"Fee Schedule: {fee_str}",
        f"Resolution Source / Rules: {market.resolution_source or 'Standard Polymarket resolution rules'}",
    ]

    if existing_position is not None:
        pos_data = (
            existing_position.model_dump()
            if isinstance(existing_position, PositionRecord)
            else dict(existing_position)
        )
        lines.extend(
            [
                "",
                "=== EXISTING OPEN POSITION (RE-EVALUATION) ===",
                f"Side Held: {pos_data.get('outcome')} | Shares: {pos_data.get('shares')} | "
                f"Avg Entry: {pos_data.get('avg_entry_price')} | Current Bid: {pos_data.get('current_bid')}",
                "If the original thesis is invalidated by new evidence, set recommended_action='EXIT'.",
            ]
        )

    lines.extend(["", "=== NUMBERED RESEARCH SNIPPETS ==="])
    if research.snippets:
        for snippet in research.snippets:
            pub = f", {snippet.published_at}" if snippet.published_at else ""
            summary = snippet.summary.strip()
            summary_part = f" — {summary[:350]}" if summary else ""
            lines.append(f"[{snippet.id}] {snippet.title} ({snippet.source}{pub}){summary_part}")
    else:
        lines.append("(No external news snippets found. Anchor strongly to the market prior and set sources=[].)")

    lines.extend(
        [
            "",
            "Return ONLY a JSON object with keys: raw_probability_yes, confidence, recommended_side, "
            "recommended_action, why_bullets ([{text, sources}]), key_risks, invalidation_triggers.",
        ]
    )
    return SYSTEM_PROMPT, "\n".join(lines)
