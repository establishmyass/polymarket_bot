"""Market quality pre-filters and pre-LLM material-change trigger gating."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from polybot.config import Settings
from polybot.models import MarketCandidate, OrderBookSnapshot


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
    """Evaluate tradability, liquidity, spread, horizon, and blocklist rules on ``market``.

    Returns every individual check so ``scan_runs`` and ``ai_decisions.trace_json`` capture
    the exact values and limits evaluated at decision time.
    """
    ts_now = now or datetime.now(UTC)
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
    _record(
        "not_placeholder",
        not market.is_augmented_placeholder,
        True,
        not market.is_augmented_placeholder,
        "augmented_placeholder",
        "Augmented NegRisk placeholder outcome excluded",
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


def evaluate_pre_llm_trigger_gate(
    market: MarketCandidate,
    news_hash: str,
    *,
    last_decision: dict[str, Any] | None,
    settings: Settings,
    orderbook: OrderBookSnapshot | None = None,
    has_open_position: bool = False,
    now: datetime | None = None,
    position_recheck_interval_seconds: int = 3600,
) -> TriggerGateResult:
    """Decide whether a market warrants a fresh LLM call.

    Triggers when any of:
    1. Never evaluated previously (``last_decision is None``)
    2. ``|mid_now - last_price| >= settings.llm_price_move_trigger``
    3. ``news_hash != last_news_hash``
    4. Open position scheduled re-check interval has elapsed
    """
    ts_now = now or datetime.now(UTC)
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

    if price_moved:
        return TriggerGateResult(should_call_llm=True, reason="price_moved", checks=checks)
    if news_changed:
        return TriggerGateResult(should_call_llm=True, reason="news_changed", checks=checks)
    if recheck_due:
        return TriggerGateResult(should_call_llm=True, reason="open_position_recheck", checks=checks)

    return TriggerGateResult(
        should_call_llm=False,
        reason="No material price move or news change since last evaluation",
        skip_code="no_material_change",
        checks=checks,
    )
