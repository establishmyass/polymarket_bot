"""Deterministic Shadow / Historical Replay Engine producing PromotionGateReport metrics."""

from __future__ import annotations

import json
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from typing import Any

from polybot.db import Database
from polybot.models import PromotionGateReport, TradingMode
from polybot.replay.metrics import (
    DEFAULT_BOOTSTRAP_SAMPLES,
    DEFAULT_BOOTSTRAP_SEED,
    compute_paired_brier_metrics,
)


def _compute_cost_adjusted_pnl(
    decisions: Sequence[Mapping[str, Any]],
    positions: Sequence[Mapping[str, Any]] | None,
) -> tuple[float, int]:
    """Compute deterministic cost-adjusted Shadow/Replay net PnL and simulated cycle count.

    When position ledger rows exist, sums realized + marked unrealized PnL minus LLM inference
    costs. Otherwise, deterministically replays every resolved traded decision (``BUY_YES`` /
    ``BUY_NO`` with ``kelly_stake_usd > 0``) subtracting recorded fees/slippage and inference cost.
    """
    llm_cost_usd = sum(float(d.get("estimated_cost_usd") or 0.0) for d in decisions)

    if positions is not None:
        realized = sum(float(p.get("realized_pnl_usd") or 0.0) for p in positions)
        unrealized = sum(
            float(p.get("shares") or 0.0) * float(p.get("current_bid") or 0.0)
            - float(p.get("cost_basis_usd") or 0.0)
            for p in positions
            if str(p.get("status", "")).lower() == "open"
        )
        closed_cycles = sum(
            1 for p in positions if str(p.get("status", "")).lower() != "open"
        )
        return round(realized + unrealized - llm_cost_usd, 4), closed_cycles

    # Pure decision-level replay (handles both binary 0/1 and 0.50 fractional splits)
    pnl = 0.0
    cycles = 0
    for row in decisions:
        action = str(row.get("recommended_action") or "SKIP").upper()
        stake = float(row.get("kelly_stake_usd") or 0.0)
        if action not in ("BUY_YES", "BUY_NO") or stake <= 0.0:
            continue
        payout_yes = row.get("payout_ratio")
        if payout_yes is None:
            resolved = row.get("resolved_yes")
            if resolved in (0, 1):
                payout_yes = float(resolved)
        if payout_yes is None:
            continue

        mkt_yes = float(row.get("market_price_yes") or 0.5)
        trace = row.get("trace")
        if trace is None and row.get("trace_json"):
            try:
                trace = json.loads(str(row["trace_json"]))
            except ValueError:
                trace = {}
        costs = trace.get("costs", {}) if isinstance(trace, dict) else {}
        fee_per_share = float(costs.get("fee") or 0.0)
        slip_per_share = float(costs.get("slippage") or 0.0)

        entry_base = mkt_yes if action == "BUY_YES" else (1.0 - mkt_yes)
        unit_cost = min(0.995, max(0.005, entry_base + fee_per_share + slip_per_share))
        shares = stake / unit_cost
        side_payout = float(payout_yes) if action == "BUY_YES" else (1.0 - float(payout_yes))
        pnl += shares * side_payout - stake
        cycles += 1

    return round(pnl - llm_cost_usd, 4), cycles


class ReplayEngine:
    """Deterministic Shadow/Historical replay evaluator for calibration & promotion gating."""

    def __init__(
        self,
        *,
        bootstrap_samples: int = DEFAULT_BOOTSTRAP_SAMPLES,
        seed: int = DEFAULT_BOOTSTRAP_SEED,
    ) -> None:
        self.bootstrap_samples = bootstrap_samples
        self.seed = seed

    def evaluate_records(
        self,
        decisions: Sequence[Mapping[str, Any]],
        *,
        positions: Sequence[Mapping[str, Any]] | None = None,
        markouts: Sequence[Mapping[str, Any]] = (),
        now: datetime | None = None,
    ) -> tuple[PromotionGateReport, dict[str, Any]]:
        """Evaluate raw decision, position, and markout records deterministically."""
        ts_now = (now or datetime.now(UTC)).astimezone(UTC)
        metrics = compute_paired_brier_metrics(
            decisions,
            markouts=markouts,
            bootstrap_samples=self.bootstrap_samples,
            seed=self.seed,
        )
        net_pnl, simulated_cycles = _compute_cost_adjusted_pnl(decisions, positions)

        report = PromotionGateReport(
            evaluated_at=ts_now,
            cohort_days=int(metrics["cohort_days"]),
            resolved_clusters=int(metrics["resolved_clusters"]),
            simulated_cycles=simulated_cycles,
            labeled_ratio=float(metrics["labeled_ratio"]),
            model_brier=metrics["model_brier"],
            market_brier=metrics["market_brier"],
            paired_brier_delta=metrics["paired_brier_delta"],
            paired_brier_upper_95=metrics["paired_brier_upper_95"],
            brier_skill_score=metrics["brier_skill_score"],
            shadow_net_pnl_usd=net_pnl,
            avg_markout_60s_bps=metrics["avg_markout_60s_bps"],
            eligible_for_canary=False,
            blocking_reasons=[],
        )
        details = {
            **metrics,
            "simulated_cycles": simulated_cycles,
            "shadow_net_pnl_usd": net_pnl,
        }
        return report, details

    async def evaluate_database(
        self,
        db: Database,
        *,
        mode: TradingMode | str = TradingMode.SHADOW,
        now: datetime | None = None,
    ) -> tuple[PromotionGateReport, dict[str, Any]]:
        """Load persisted shadow/paper decisions, positions, and markouts from SQLite and evaluate."""
        mode_val = mode.value if hasattr(mode, "value") else str(mode)
        async with db.conn.execute(
            "SELECT * FROM ai_decisions WHERE mode = ? ORDER BY id ASC",
            (mode_val,),
        ) as cur:
            decisions = [dict(r) for r in await cur.fetchall()]

        positions = await db.list_positions(mode_val)

        async with db.conn.execute(
            """
            SELECT m.* FROM order_markouts m
            INNER JOIN orders o ON o.id = m.order_id
            WHERE o.mode = ?
            ORDER BY m.recorded_at ASC
            """,
            (mode_val,),
        ) as cur:
            markouts = [dict(r) for r in await cur.fetchall()]

        report, details = self.evaluate_records(
            decisions,
            positions=positions,
            markouts=markouts,
            now=now,
        )
        if not positions:
            # A recommendation that never filled contributes inference cost, never a payout.
            account = await db.get_account(mode_val)
            llm_cost_usd = sum(float(d.get("estimated_cost_usd") or 0.0) for d in decisions)
            acct_pnl = (
                float(account["cash_usd"])
                - float(account["initial_balance_usd"])
                - float(account.get("net_flows_usd") or 0.0)
                - llm_cost_usd
            )
            report.shadow_net_pnl_usd = round(acct_pnl, 4)
            details["shadow_net_pnl_usd"] = report.shadow_net_pnl_usd
            async with db.conn.execute(
                "SELECT COUNT(*) FROM scan_runs WHERE mode = ? AND finished_at IS NOT NULL AND error IS NULL",
                (mode_val,),
            ) as cur:
                row = await cur.fetchone()
                if row and int(row[0] or 0) > 0:
                    report.simulated_cycles = int(row[0])
                    details["simulated_cycles"] = report.simulated_cycles
        return report, details
