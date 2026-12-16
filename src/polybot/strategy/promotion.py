"""Unified Shadow -> $100 Live Canary Promotion Gate and risk-increase authorization."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any

from polybot.config import Settings
from polybot.db import Database
from polybot.models import (
    AccountReadiness,
    ConnectionMode,
    EngineStateName,
    PromotionGateReport,
    TradingMode,
    WalletType,
)
from polybot.polymarket.account import (
    API_OPEN,
    checked_address,
    classify_geoblock,
    validate_session_grant,
)
from polybot.replay.engine import ReplayEngine
from polybot.strategy.quant import is_daily_loss_breached


def _check_account_readiness(
    readiness: AccountReadiness | None,
    settings: Settings,
    *,
    now: datetime,
) -> list[str]:
    """Validate AccountReadiness for live/canary risk-taking."""
    if readiness is None:
        return ["account_readiness_unverified"]

    reasons: list[str] = []
    if readiness.connection_mode != settings.connection_mode:
        reasons.append("account_mode_mismatch")
    holder = settings.holder_address or settings.polymarket_funder_address
    if holder and readiness.holder_address.lower() != holder.lower():
        reasons.append("account_holder_mismatch")
    if readiness.connection_mode == ConnectionMode.OBSERVE:
        reasons.append("observe_only")
    if not readiness.can_buy:
        reasons.append("account_cannot_buy")
    if not readiness.can_sell:
        reasons.append("account_cannot_sell")
    if readiness.closed_only_account:
        reasons.append("account_closed_only")
    geo = readiness.geoblock_mode
    if geo in API_OPEN:
        geo = classify_geoblock({"country": readiness.country_code, "region": readiness.region_code, "blocked": False})
    if geo not in API_OPEN:
        reasons.append(f"geoblock_not_permitted:{geo.value}")

    if readiness.connection_mode == ConnectionMode.SESSION_KEY or readiness.session_grant is not None:
        grant = readiness.session_grant
        if grant is None:
            reasons.append("missing_session_grant")
        else:
            if not grant.registry_active:
                reasons.append("session_grant_inactive")
            if tuple(s.upper() for s in grant.scopes) != ("CLOB",):
                reasons.append("session_grant_missing_clob_scope")
            if not grant.valid_until or not grant.valid_until.tzinfo or grant.valid_until <= now:
                reasons.append("session_grant_expired")
            if (
                readiness.wallet_type != WalletType.DEPOSIT_WALLET
                or readiness.can_withdraw or readiness.can_merge or readiness.can_redeem
            ):
                reasons.append("session_capability_mismatch")
            try:
                validate_session_grant(
                    grant, holder=checked_address(readiness.holder_address),
                    signer=checked_address(readiness.signer_address),
                    owner=checked_address(settings.owner_address or grant.owner_address), now=now,
                )
            except (PermissionError, ValueError):
                reasons.append("session_grant_unverified")

    for r in readiness.blocking_reasons:
        if r and r not in reasons:
            reasons.append(r)
    return reasons


async def _check_canary_track_record(db: Database) -> tuple[bool, list[str], dict[str, Any]]:
    """Verify completed positive live Canary cycles before unlocking full Live mode."""
    closed_canary = [
        p for p in await db.list_positions(TradingMode.CANARY)
        if p["status"] in {"closed", "redeemed", "merged"}
    ]
    completed_cycles = len(closed_canary)
    net_realized = round(sum(float(p.get("realized_pnl_usd") or 0.0) for p in closed_canary), 4)
    reasons: list[str] = []
    if completed_cycles < 1:
        reasons.append("canary_cycles_incomplete")
    elif net_realized <= 0.0:
        reasons.append("canary_net_pnl_non_positive")
    return (
        len(reasons) == 0,
        reasons,
        {"canary_completed_cycles": completed_cycles, "canary_realized_pnl_usd": net_realized},
    )


async def persist_promotion_gate_run(
    db: Database,
    mode: TradingMode | str,
    report: PromotionGateReport,
) -> int:
    """Persist a promotion gate evaluation into ``promotion_gate_runs``."""
    mode_val = mode.value if hasattr(mode, "value") else str(mode)
    metrics_payload = report.model_dump(mode="json", exclude={"blocking_reasons"})
    async with db.write_tx() as conn:
        cur = await conn.execute(
            """
            INSERT INTO promotion_gate_runs (
                mode, evaluated_at, eligible_for_canary, metrics_json, blocking_reasons_json
            ) VALUES (?, ?, ?, ?, ?)
            """,
            (
                mode_val,
                report.evaluated_at.astimezone(UTC).isoformat(),
                1 if report.eligible_for_canary else 0,
                json.dumps(metrics_payload, sort_keys=True, separators=(",", ":")),
                json.dumps(list(report.blocking_reasons), separators=(",", ":")),
            ),
        )
        return int(cur.lastrowid or 0)


async def evaluate_promotion_gate(
    db: Database,
    settings: Settings,
    *,
    target_mode: TradingMode | str = TradingMode.CANARY,
    account_readiness: AccountReadiness | None = None,
    source_mode: TradingMode | str = TradingMode.SHADOW,
    require_account_readiness: bool = True,
    persist: bool = True,
    now: datetime | None = None,
) -> PromotionGateReport:
    """Evaluate the unified Shadow -> $100 Canary (and Canary -> Live) promotion gate.

    - ``paper`` and ``shadow`` are always safe simulation modes.
    - ``canary`` / ``live`` require green ``AccountReadiness`` (unless ``require_account_readiness=False``
      for offline statistical replay) and (when ``settings.enforce_shadow_promotion_gate=True``)
      statistically beating market price (``paired_brier_upper_95 < 0``), minimum resolved
      clusters & shadow days, and positive cost-adjusted Shadow net PnL.
    - ``live`` beyond ``canary`` additionally requires completed positive live Canary cycles.
    """
    ts_now = (now or datetime.now(UTC)).astimezone(UTC)
    target = TradingMode(target_mode)
    replay = ReplayEngine()
    report, _details = await replay.evaluate_database(db, mode=source_mode, now=ts_now)

    if not target.uses_real_funds:
        report.eligible_for_canary = True
        report.blocking_reasons = []
        if persist:
            await persist_promotion_gate_run(db, target, report)
        return report

    blocking: list[str] = []

    # (a) Green AccountReadiness required for real-funds modes
    if require_account_readiness:
        blocking.extend(_check_account_readiness(account_readiness, settings, now=ts_now))
        if TradingMode(source_mode) != TradingMode.SHADOW:
            blocking.append("shadow_evidence_required")

    # (b) Statistical Shadow -> Canary promotion gate
    if settings.enforce_shadow_promotion_gate:
        if report.resolved_clusters < settings.promotion_min_resolved_clusters:
            blocking.append(
                f"insufficient_resolved_clusters:{report.resolved_clusters}<{settings.promotion_min_resolved_clusters}"
            )
        if report.cohort_days < settings.promotion_min_shadow_days:
            blocking.append(
                f"insufficient_shadow_days:{report.cohort_days}<{settings.promotion_min_shadow_days}"
            )
        if report.paired_brier_upper_95 is None or report.paired_brier_upper_95 >= 0.0:
            blocking.append(
                f"paired_brier_not_significant:{report.paired_brier_upper_95}"
            )
        if report.shadow_net_pnl_usd <= 0.0:
            blocking.append(
                f"shadow_net_pnl_non_positive:{report.shadow_net_pnl_usd}"
            )
        if report.avg_markout_60s_bps is not None and report.avg_markout_60s_bps < -25:
            blocking.append(f"adverse_60s_markout:{report.avg_markout_60s_bps}")

        # (c) Full Live beyond Canary requires completed positive live Canary cycles
        if target == TradingMode.LIVE:
            canary_ok, canary_reasons, _ = await _check_canary_track_record(db)
            if not canary_ok:
                blocking.extend(canary_reasons)

    report.blocking_reasons = blocking
    report.eligible_for_canary = len(blocking) == 0

    if persist:
        await persist_promotion_gate_run(db, target, report)

    return report


async def may_increase_risk(
    db: Database,
    settings: Settings,
    *,
    mode: TradingMode | str | None = None,
    account_readiness: AccountReadiness | None = None,
    source_mode: TradingMode | str = TradingMode.SHADOW,
    persist_gate: bool = False,
    check_engine_state: bool = True,
    now: datetime | None = None,
) -> tuple[bool, list[str], PromotionGateReport]:
    """Single unified risk-increase authorization predicate enforced across boot, mode switch,
    resume, and order submission.

    Returns ``(allowed, blocking_reasons, gate_report)``.
    """
    ts_now = (now or datetime.now(UTC)).astimezone(UTC)
    target = TradingMode(mode if mode is not None else settings.trading_mode)

    reasons: list[str] = []

    if check_engine_state:
        eng_state = await db.get_engine_state()
        if eng_state.get("state") != EngineStateName.RUNNING.value:
            reasons.append(f"engine_{eng_state.get('state', 'stopped')}")

    # UTC flow-adjusted daily NAV loss & peak drawdown check
    nav_metrics = await db.get_daily_nav_risk_metrics(target, now=ts_now)
    current_nav = float(nav_metrics.get("current_nav_usd") or 0.0)
    daily_pnl = float(nav_metrics.get("daily_pnl_usd") or 0.0)
    peak_dd = float(nav_metrics.get("peak_drawdown_usd") or 0.0)

    breached, loss_limit = is_daily_loss_breached(
        daily_pnl,
        settings,
        bankroll_usd=current_nav,
    )
    if target == TradingMode.CANARY:
        loss_limit = min(loss_limit, settings.canary_daily_loss_limit_usd)
        breached = breached or daily_pnl <= -loss_limit
    if breached:
        reasons.append(f"daily_loss_limit_reached:{daily_pnl:.2f}<=-{loss_limit:.2f}")

    if target == TradingMode.CANARY:
        if current_nav > settings.canary_max_bankroll_usd:
            reasons.append(
                f"canary_bankroll_exceeded:{current_nav:.2f}>{settings.canary_max_bankroll_usd:.2f}"
            )
        if peak_dd >= settings.canary_max_drawdown_usd:
            reasons.append(
                f"canary_drawdown_breached:{peak_dd:.2f}>={settings.canary_max_drawdown_usd:.2f}"
            )

    gate_report = await evaluate_promotion_gate(
        db,
        settings,
        target_mode=target,
        account_readiness=account_readiness,
        source_mode=source_mode,
        persist=False,
        now=ts_now,
    )

    if target.uses_real_funds and not gate_report.eligible_for_canary:
        for reason in gate_report.blocking_reasons:
            if reason not in reasons:
                reasons.append(reason)

    if target.uses_real_funds and reasons:
        gate_report.eligible_for_canary = False
        gate_report.blocking_reasons = list(reasons)
    if persist_gate:
        await persist_promotion_gate_run(db, target, gate_report)
    return len(reasons) == 0, reasons, gate_report
