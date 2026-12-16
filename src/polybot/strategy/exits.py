"""Bid-marked position exit evaluation, matched-pair preservation, and stale order cleanup."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Any

from polybot.config import Settings
from polybot.models import (
    BasePolyModel,
    FeeScheduleModel,
    ForecastResult,
    OrderBookSnapshot,
    OrderRecord,
    OutcomeSide,
    PositionRecord,
    StrategyKind,
)


class ExitSignal(BasePolyModel):
    """Result of evaluating an open position for automatic exit on the bid side."""

    position_id: str
    should_exit: bool = False
    trigger: str = "none"
    reason: str = ""
    exit_price: float = 0.0
    estimated_fee_usd: float = 0.0
    estimated_proceeds_usd: float = 0.0
    estimated_pnl_usd: float = 0.0
    skip_reason: str | None = None


def _parse_dt(val: datetime | str | None) -> datetime | None:
    if val is None:
        return None
    if isinstance(val, datetime):
        return val if val.tzinfo is not None else val.replace(tzinfo=UTC)
    try:
        dt = datetime.fromisoformat(str(val).replace("Z", "+00:00"))
        return dt if dt.tzinfo is not None else dt.replace(tzinfo=UTC)
    except ValueError:
        return None


def evaluate_position_exit(
    position: PositionRecord | dict[str, Any],
    orderbook: OrderBookSnapshot,
    fee_schedule: FeeScheduleModel,
    settings: Settings,
    *,
    latest_forecast: ForecastResult | None = None,
    has_matched_pair: bool = False,
    exit_edge_buffer: float = 0.01,
) -> ExitSignal:
    """Evaluate exit triggers for an open position strictly against the **bid** book (never mid).

    Preserves matched ``YES + NO`` arbitrage pairs so single-leg exits never break a hedge.
    """
    pos = position.model_dump() if isinstance(position, PositionRecord) else dict(position)
    pos_id = str(pos["id"])
    shares = float(pos.get("shares", 0.0))
    avg_entry = float(pos.get("avg_entry_price", 0.0))
    cost_basis = float(pos.get("cost_basis_usd", shares * avg_entry))
    outcome_str = str(
        pos["outcome"].value if hasattr(pos["outcome"], "value") else pos["outcome"]
    ).upper()
    strategy_str = str(
        pos.get("strategy").value
        if hasattr(pos.get("strategy"), "value")
        else pos.get("strategy", "ai")
    ).lower()
    pair_id = pos.get("pair_id")

    # Matched YES + NO arb pairs must be merged or held to resolution, never split by single-leg exit.
    if has_matched_pair or (pair_id and strategy_str == StrategyKind.ARB.value):
        return ExitSignal(
            position_id=pos_id,
            should_exit=False,
            trigger="none",
            reason="Matched YES+NO arbitrage pair preserved for merge/redemption",
            exit_price=orderbook.best_bid or float(pos.get("current_bid", 0.0)),
            skip_reason="matched_arb_pair_preserved",
        )

    if shares <= 0.0:
        return ExitSignal(
            position_id=pos_id,
            should_exit=False,
            skip_reason="zero_shares",
        )

    if not orderbook.bids or orderbook.best_bid is None:
        return ExitSignal(
            position_id=pos_id,
            should_exit=False,
            skip_reason="empty_bid_book",
        )

    sell_quote = orderbook.walk_sell_vwap(shares, fee_schedule)
    if sell_quote.filled_shares > 0.0:
        vwap_bid = sell_quote.vwap_price
        sell_fee_per_share = sell_quote.fee_usd / sell_quote.filled_shares
        fee_usd = sell_quote.fee_usd
        proceeds_usd = max(0.0, sell_quote.notional_usd - fee_usd)
    else:
        vwap_bid = orderbook.best_bid
        sell_fee_per_share = fee_schedule.taker_fee_per_share(vwap_bid)
        fee_usd = sell_fee_per_share * shares
        proceeds_usd = max(0.0, vwap_bid * shares - fee_usd)

    net_bid = vwap_bid - sell_fee_per_share
    est_pnl = proceeds_usd - cost_basis

    def _trigger(trigger_name: str, reason: str) -> ExitSignal:
        return ExitSignal(
            position_id=pos_id,
            should_exit=True,
            trigger=trigger_name,
            reason=reason,
            exit_price=round(vwap_bid, 4),
            estimated_fee_usd=round(fee_usd, 4),
            estimated_proceeds_usd=round(proceeds_usd, 4),
            estimated_pnl_usd=round(est_pnl, 4),
        )

    # 1. Thesis invalidation from fresh AI re-evaluation (EXIT or blended prob dropped below net bid - buffer)
    if latest_forecast is not None:
        base_prob_yes = (
            latest_forecast.p_blended
            if latest_forecast.p_blended is not None
            else latest_forecast.calibrated_probability_yes
        )
        latest_side_prob = (
            base_prob_yes
            if outcome_str == OutcomeSide.YES.value
            else (1.0 - base_prob_yes)
        )
        if latest_forecast.recommended_action.upper() == "EXIT":
            return _trigger(
                "thesis_invalidation",
                "AI re-evaluation invalidated thesis (recommended_action=EXIT)",
            )
        if latest_side_prob < (net_bid - max(0.05, exit_edge_buffer * 5.0)):
            return _trigger(
                "thesis_invalidation",
                f"Blended AI prob {latest_side_prob:.4f} fell well below net bid {net_bid:.4f}",
            )

    # 2. Take-profit (using net bid after sell fee)
    explicit_tp = pos.get("take_profit_price")
    tp_price = (
        float(explicit_tp)
        if explicit_tp is not None
        else min(0.99, avg_entry * (1.0 + settings.take_profit_pct))
    )
    if net_bid >= tp_price and tp_price > 0.0:
        return _trigger(
            "take_profit",
            f"Net bid {net_bid:.4f} reached take-profit target {tp_price:.4f}",
        )

    # 3. Edge-convergence exit: vwap_bid - sell_fee >= latest_blended_prob - exit_edge_buffer
    if latest_forecast is not None:
        base_prob_yes = (
            latest_forecast.p_blended
            if latest_forecast.p_blended is not None
            else latest_forecast.calibrated_probability_yes
        )
        latest_cal_prob = (
            base_prob_yes
            if outcome_str == OutcomeSide.YES.value
            else (1.0 - base_prob_yes)
        )
        if net_bid >= (latest_cal_prob - exit_edge_buffer):
            return _trigger(
                "edge_convergence",
                f"Net bid {net_bid:.4f} converged to AI estimate {latest_cal_prob:.4f}",
            )

    # 4. Stop-loss (strictly evaluated on bid VWAP, never mid-price)
    explicit_sl = pos.get("stop_loss_price")
    sl_price = (
        float(explicit_sl)
        if explicit_sl is not None
        else max(0.01, avg_entry * (1.0 - settings.stop_loss_pct))
    )
    if vwap_bid <= sl_price and sl_price > 0.0:
        return _trigger(
            "stop_loss",
            f"Bid VWAP {vwap_bid:.4f} breached stop-loss {sl_price:.4f}",
        )

    return ExitSignal(
        position_id=pos_id,
        should_exit=False,
        trigger="none",
        reason="Hold position",
        exit_price=round(vwap_bid, 4),
        estimated_fee_usd=round(fee_usd, 4),
        estimated_proceeds_usd=round(proceeds_usd, 4),
        estimated_pnl_usd=round(est_pnl, 4),
    )


def find_stale_resting_orders(
    orders: Sequence[OrderRecord | dict[str, Any]],
    settings: Settings,
    *,
    now: datetime | None = None,
    stale_order_ttl_seconds: int | None = None,
) -> list[dict[str, Any]]:
    """Return resting unfilled ``post_only`` limit orders that exceeded their TTL or expiry."""
    ts_now = now or datetime.now(UTC)
    ttl_seconds = (
        stale_order_ttl_seconds
        if stale_order_ttl_seconds is not None
        else settings.resting_order_ttl_seconds
    )

    stale: list[dict[str, Any]] = []
    for raw in orders:
        order = raw.model_dump() if isinstance(raw, OrderRecord) else dict(raw)
        status = str(order.get("status", "")).lower()
        if status not in ("open", "pending", "resting", "partial", "partially_filled"):
            continue
        post_only = bool(order.get("post_only"))
        filled = float(order.get("filled_size", 0.0))
        requested = float(order.get("requested_size", 0.0))
        if not post_only or (requested > 0 and filled >= requested):
            continue

        expires_at = _parse_dt(order.get("expires_at"))
        created_at = _parse_dt(order.get("created_at"))

        is_expired = expires_at is not None and ts_now >= expires_at
        is_aged_out = (
            created_at is not None
            and (ts_now - created_at).total_seconds() >= ttl_seconds
        )
        if is_expired or is_aged_out:
            stale.append(order)
    return stale
