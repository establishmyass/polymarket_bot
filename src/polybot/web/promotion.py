"""The shadow evidence that gates a $100 real-money canary.

This is the fallback for the dashboard and CLI when the engine has no evaluator of its own.
Decisions on one event move together, so each resolved event counts once (a cluster). The
model must beat the market price's Brier score on those clusters with 95% confidence, and
shadow trading must have made money after fees without toxic fills.
"""

from __future__ import annotations

import json
import math
from datetime import datetime
from statistics import fmean, stdev

from polybot.config import Settings
from polybot.db import Database
from polybot.models import PromotionGateReport, utc_now

Z_95 = 1.645  # one-sided: the upper bound of model minus market Brier must be below zero
TOXIC_MARKOUT_BPS = -25.0  # average adverse 60 s move that means our fills are being picked off


async def evaluate_gate(db: Database, settings: Settings, *, now: datetime | None = None) -> PromotionGateReport:
    rows = await db.conn.execute_fetchall(
        """SELECT COALESCE(NULLIF(event_id, ''), NULLIF(condition_id, ''), market_id) AS cluster,
                  COALESCE(p_blended, calibrated_ai_prob_yes) AS p, market_price_yes AS m,
                  resolved_yes AS y, substr(created_at, 1, 10) AS day
           FROM ai_decisions WHERE mode = 'shadow'"""
    )
    forecasts = [r for r in rows if r["p"] is not None]
    clusters: dict[str, list[tuple[float, float]]] = {}
    for r in forecasts:
        if r["y"] is not None:
            clusters.setdefault(r["cluster"], []).append(((r["p"] - r["y"]) ** 2, (r["m"] - r["y"]) ** 2))
    model = [fmean(a for a, _ in pairs) for pairs in clusters.values()]
    market = [fmean(b for _, b in pairs) for pairs in clusters.values()]
    deltas = [a - b for a, b in zip(model, market, strict=True)]
    n = len(deltas)
    delta = fmean(deltas) if n else None
    upper = delta + Z_95 * stdev(deltas) / math.sqrt(n) if n > 1 else None
    model_brier = fmean(model) if n else None
    market_brier = fmean(market) if n else None

    account = await db.get_account("shadow")
    held, markout, cycles = (await db.conn.execute_fetchall(
        """SELECT (SELECT COALESCE(SUM(shares * current_bid), 0) FROM positions
                   WHERE mode = 'shadow' AND status = 'open'),
                  (SELECT AVG(k.markout_60s_bps) FROM order_markouts k JOIN orders o ON o.id = k.order_id
                   WHERE o.mode = 'shadow' AND k.markout_60s_bps IS NOT NULL),
                  (SELECT COUNT(*) FROM scan_runs
                   WHERE mode = 'shadow' AND finished_at IS NOT NULL AND error IS NULL)"""
    ))[0]
    pnl = account["cash_usd"] + held - account["initial_balance_usd"] - account["net_flows_usd"]

    days = len({r["day"] for r in rows})
    need_days, need_clusters = settings.promotion_min_shadow_days, settings.promotion_min_resolved_clusters
    blocking = []
    if days < need_days:
        blocking.append(f"Shadow has run on {days} of {need_days} days.")
    if n < need_clusters:
        blocking.append(f"{n} of {need_clusters} resolved event clusters.")
    if upper is None or upper >= 0:
        blocking.append("The model has not beaten the market price with 95% confidence (ΔBS upper bound is not below 0).")
    if pnl <= 0:
        blocking.append("Shadow trading has not made money after fees.")
    if markout is not None and markout < TOXIC_MARKOUT_BPS:
        blocking.append(f"Fills are adversely selected: the 60 s markout averages {markout:.0f} bps.")
    return PromotionGateReport(
        evaluated_at=now or utc_now(), cohort_days=days, resolved_clusters=n, simulated_cycles=cycles,
        labeled_ratio=sum(r["y"] is not None for r in forecasts) / len(forecasts) if forecasts else 0,
        model_brier=model_brier, market_brier=market_brier, paired_brier_delta=delta,
        paired_brier_upper_95=upper,
        brier_skill_score=1 - model_brier / market_brier if market_brier else None,
        shadow_net_pnl_usd=round(pnl, 6), avg_markout_60s_bps=markout,
        eligible_for_canary=not blocking, blocking_reasons=blocking,
    )


async def record_run(db: Database, mode: str, report: PromotionGateReport) -> None:
    """Audit trail: what the gate said each time someone tried to arm real money."""
    metrics = report.model_dump(mode="json", exclude={"evaluated_at", "eligible_for_canary", "blocking_reasons"})
    async with db.write_tx() as conn:
        await conn.execute(
            """INSERT INTO promotion_gate_runs
               (mode, evaluated_at, eligible_for_canary, metrics_json, blocking_reasons_json)
               VALUES (?, ?, ?, ?, ?)""",
            (mode, report.evaluated_at.isoformat(), int(report.eligible_for_canary), json.dumps(metrics),
             json.dumps(report.blocking_reasons)),
        )
