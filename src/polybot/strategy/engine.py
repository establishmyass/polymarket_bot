"""24/7 three-loop BotEngine supervisor and TradingAdapterProtocol contract."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
import uuid
from collections.abc import Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any, Protocol, runtime_checkable

from polybot.config import Settings
from polybot.db import Database
from polybot.llm.base import LLMError, LLMQuotaExceededError
from polybot.llm.router import FallbackLLMRouter
from polybot.models import (
    AccountReadiness,
    ActionRequestKind,
    ActionRequestRecord,
    CompiledMarketRules,
    DecisionRecord,
    EngineStateName,
    EngineStatus,
    EnsembleForecastSummary,
    FeeScheduleModel,
    ForecastResult,
    MarketCandidate,
    OrderBookSnapshot,
    OrderRecord,
    OrderSide,
    OutcomeSide,
    SettlementRoute,
    TradingMode,
    WalletBalances,
)
from polybot.polymarket.execution import CANCELLABLE, spendable_profit
from polybot.research.aggregator import ResearchAggregator
from polybot.research.rules import (
    apply_compiled_rules_to_market,
    compile_market_rules,
    persist_rule_snapshot,
)
from polybot.strategy.arbitrage import quote_binary_arbitrage
from polybot.strategy.exits import evaluate_position_exit, find_stale_resting_orders
from polybot.strategy.filters import (
    evaluate_market_filters,
    evaluate_pre_llm_trigger_gate,
    rank_and_diversify_candidates,
)
from polybot.strategy.health import requires_direct_pol_gas
from polybot.strategy.promotion import may_increase_risk
from polybot.strategy.quant import (
    evaluate_directional_trade,
    is_daily_loss_breached,
    next_utc_midnight,
)
from polybot.strategy.quotes import (
    check_quote_cancel_triggers,
    compute_maker_vs_taker_plan,
    should_replace_resting_quote,
)
from polybot.strategy.structure import scan_structural_opportunities

logger = logging.getLogger(__name__)


class ScanAlreadyRunningError(RuntimeError):
    """Raised when a manual scan is requested while a scan is already active."""


@dataclass(slots=True)
class OrderExecutionResult:
    """Result returned by a trading adapter after submitting an order."""

    accepted: bool
    status: str  # "filled" | "open" | "partially_filled" | "rejected" | "cancelled"
    exchange_order_id: str | None = None
    filled_size: float = 0.0
    avg_fill_price: float = 0.0
    fee_usd: float = 0.0
    slippage_bps: float = 0.0
    reason: str = ""
    order_id: str | None = None


@dataclass(slots=True)
class CancelAllResult:
    """Result of cancelling owned open orders (used by halt() and shutdown)."""

    cancelled: list[str] = field(default_factory=list)
    not_cancelled: list[dict[str, str]] = field(default_factory=list)


@dataclass(slots=True)
class RedeemResult:
    """Result of redeeming a resolved winning/losing position."""

    redeemed: bool
    payout_usd: float = 0.0
    tx_hash: str | None = None
    reason: str = ""


@dataclass(slots=True)
class MergeResult:
    """Result of merging a matched YES + NO pair back into $1.00/share collateral."""

    merged: bool
    merged_shares: float = 0.0
    proceeds_usd: float = 0.0
    tx_hash: str | None = None
    reason: str = ""


@dataclass(slots=True)
class WithdrawalExecutionResult:
    """Result of broadcasting/simulating an outbound withdrawal transfer."""

    status: str  # "sent" | "confirmed" | "failed"
    tx_hash: str | None = None
    nonce: int | None = None
    error: str | None = None


@runtime_checkable
class SliceNotifierProtocol(Protocol):
    """Minimal SSE Hub interface called by BotEngine when slices mutate."""

    def changed(self, *names: str) -> None: ...


@runtime_checkable
class TradingAdapterProtocol(Protocol):
    """Decoupled Polymarket execution & wallet interface implemented by Paper and Live adapters."""

    mode: TradingMode

    async def discover_markets(self, *, limit: int = 100) -> list[MarketCandidate]: ...

    async def get_orderbook(self, token_id: str) -> OrderBookSnapshot: ...

    async def place_order(
        self,
        order: OrderRecord,
        *,
        orderbook: OrderBookSnapshot | None = None,
    ) -> OrderExecutionResult: ...

    async def execute_pair(self, market: MarketCandidate, shares: float, gas: float) -> bool: ...

    async def reconcile_resting(self) -> None: ...

    async def market_fee_schedule(self, market_id: str) -> FeeScheduleModel: ...

    async def cancel_order(
        self,
        order_id: str,
        exchange_order_id: str | None = None,
    ) -> tuple[bool, str]: ...

    async def cancel_all_open_orders(
        self,
        open_orders: Sequence[dict[str, Any]],
    ) -> CancelAllResult: ...

    async def get_wallet_balances(self) -> WalletBalances: ...

    async def redeem_position(self, position: dict[str, Any]) -> RedeemResult: ...

    async def merge_pair(
        self,
        yes_position: dict[str, Any],
        no_position: dict[str, Any],
    ) -> MergeResult: ...

    async def execute_withdrawal(
        self,
        withdrawal: dict[str, Any],
    ) -> WithdrawalExecutionResult: ...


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


def _forecast_from_decision_row(row: dict[str, Any] | None) -> ForecastResult | None:
    """Reconstruct a lightweight ``ForecastResult`` from a persisted ``ai_decisions`` row."""
    if not row:
        return None
    raw_p = row.get("raw_ai_prob_yes")
    cal_p = row.get("calibrated_ai_prob_yes")
    p_blended = row.get("p_blended")
    if raw_p is None and cal_p is None and p_blended is None:
        return None
    base_cal = float(p_blended if p_blended is not None else (cal_p if cal_p is not None else raw_p))
    base_raw = float(raw_p if raw_p is not None else base_cal)
    conf = float(row.get("confidence") if row.get("confidence") is not None else 0.5)
    action = str(row.get("recommended_action") or "SKIP").upper()
    return ForecastResult(
        raw_probability_yes=max(0.0, min(1.0, base_raw)),
        calibrated_probability_yes=max(0.0, min(1.0, base_cal)),
        p_blended=max(0.0, min(1.0, float(p_blended))) if p_blended is not None else None,
        p_extremized=float(row["p_extremized"]) if row.get("p_extremized") is not None else None,
        disagreement_std=(
            float(row["disagreement_std"]) if row.get("disagreement_std") is not None else None
        ),
        abstain_code=str(row.get("abstain_code") or ""),
        rules_hash=str(row.get("rules_hash") or ""),
        confidence=max(0.0, min(1.0, conf)),
        recommended_action=action,
        provider_name=str(row.get("provider_name") or ""),
        model_name=str(row.get("model_name") or ""),
    )


class BotEngine:
    """Three-loop trading supervisor with persistent SQLite engine state, rule guards, and SSE updates."""

    def __init__(
        self,
        *,
        settings: Settings,
        db: Database,
        adapter: TradingAdapterProtocol,
        llm_router: FallbackLLMRouter | None,
        researcher: ResearchAggregator | None,
        hub: SliceNotifierProtocol | None = None,
        inbox: Any | None = None,
        alert_callback: Any | None = None,
        account_readiness: AccountReadiness | None = None,
    ) -> None:
        self.settings = settings
        self.db = db
        self.adapter = adapter
        self.llm_router = llm_router
        self.researcher = researcher
        self.hub = hub
        self.inbox = inbox
        self.alert_callback = alert_callback
        self.account_readiness = account_readiness

        self.mode: TradingMode = adapter.mode
        self.state: EngineStateName = EngineStateName.RUNNING
        self.reason: str = ""
        self.resumes_at: datetime | None = None
        self.next_scan_at: datetime | None = None
        self.loop_heartbeats: dict[str, float] = {}
        self.latest_balances: WalletBalances | None = None

        self._scan_lock = asyncio.Lock()
        self._stop_event = asyncio.Event()
        self._wake = {name: asyncio.Event() for name in ("scan", "guardian", "wallet_sync")}
        self._tasks: list[asyncio.Task[Any]] = []
        self._pending_cancel_retry: dict[str, dict[str, Any]] = {}
        self._last_markets: list[MarketCandidate] = []
        self._markets_by_id: dict[str, MarketCandidate] = {}
        self._compiled_rules_by_id: dict[str, CompiledMarketRules] = {}
        self._last_order_mid: dict[str, float] = {}

    def _emit(self, *slices: str) -> None:
        if self.hub is not None and slices:
            self.hub.changed(*slices)

    @property
    def status(self) -> EngineStatus:
        return EngineStatus(
            mode=self.mode,
            state=self.state,
            reason=self.reason,
            resumes_at=self.resumes_at,
            next_scan_at=self.next_scan_at,
            loop_heartbeats=dict(self.loop_heartbeats),
        )

    async def _resolve_account_readiness(self) -> AccountReadiness | None:
        getter = getattr(self.adapter, "get_account_readiness", None)
        if callable(getter):
            try:
                res = getter()
                if asyncio.iscoroutine(res):
                    res = await res
                if isinstance(res, AccountReadiness):
                    return res
            except Exception as exc:
                logger.warning("Adapter get_account_readiness failed: %s", type(exc).__name__)
        return self.account_readiness

    async def _maybe_sync_resolutions(self) -> int:
        sync_fn = getattr(self.adapter, "sync_resolutions", None)
        if not callable(sync_fn):
            return 0
        try:
            res = sync_fn()
            if asyncio.iscoroutine(res):
                res = await res
            if isinstance(res, int):
                return res
            if isinstance(res, dict):
                return int(res.get("labeled", res.get("count", 0)) or 0)
        except Exception as exc:
            logger.warning("Resolution sync failed (%s)", type(exc).__name__)
        return 0

    async def _cancel_resting_entry_orders(
        self,
        *,
        market_id: str | None = None,
        reason: str = "risk_cancel",
    ) -> int:
        """Immediately cancel open/resting BUY entry orders (globally or for one market)."""
        open_orders = await self.db.list_orders(self.mode, statuses=CANCELLABLE, limit=-1)
        targets = [
            o
            for o in open_orders
            if str(o.get("side", "")).upper() == OrderSide.BUY.value
            and (market_id is None or str(o.get("market_id")) == market_id)
        ]
        if not targets:
            return 0

        cancelled_count = 0
        for order in targets:
            oid = str(order["id"])
            try:
                ok, fail_reason = await self.adapter.cancel_order(
                    oid,
                    order.get("exchange_order_id"),
                )
            except Exception as exc:
                ok, fail_reason = False, type(exc).__name__
            if ok:
                cancelled_count += 1
                self._pending_cancel_retry.pop(oid, None)
                self._last_order_mid.pop(oid, None)
            else:
                self._pending_cancel_retry[oid] = order
                logger.warning("Failed to cancel entry order %s (%s): %s", oid, reason, fail_reason)
        if cancelled_count:
            await self.db.log_event(
                "WARNING",
                "orders",
                f"Cancelled {cancelled_count} resting entry order(s): {reason}",
                data={"market_id": market_id, "reason": reason, "count": cancelled_count},
            )
            self._emit("orders", "exposure", "decisions", "log")
        return cancelled_count

    async def load_state(self) -> EngineStatus:
        """Load persistent ``engine_state`` from SQLite BEFORE any background loop begins."""
        raw = await self.db.get_engine_state()
        raw_state = str(raw.get("state", EngineStateName.RUNNING.value)).lower()
        try:
            self.state = EngineStateName(raw_state)
        except ValueError:
            self.state = EngineStateName.STOPPED
        self.reason = str(raw.get("reason", "") or "")
        self.resumes_at = _parse_dt(raw.get("resumes_at"))
        return self.status

    async def enforce_running_gate(self, trigger: str) -> None:
        """Revoke working entries as well as new orders when the permission changes."""
        await self.load_state()
        if self.mode.uses_real_funds and self.state == EngineStateName.RUNNING:
            readiness = await self._resolve_account_readiness()
            allowed, reasons, _report = await may_increase_risk(
                self.db,
                self.settings,
                mode=self.mode,
                account_readiness=readiness,
                persist_gate=True,
            )
            if not allowed:
                reason = f"Promotion/readiness gate blocked {trigger}: {', '.join(reasons[:3])}"
                if any(r.startswith("canary_drawdown_breached") for r in reasons):
                    await self.halt(reason=reason, actor="system")
                else:
                    await self.pause(reason=reason, actor="system")

    async def start(self) -> None:
        await self.enforce_running_gate("boot")
        if self._tasks:
            return
        self._stop_event.clear()
        self._tasks = [
            asyncio.create_task(self._scan_loop(), name="polybot-scan-loop"),
            asyncio.create_task(self._guardian_loop(), name="polybot-guardian-loop"),
            asyncio.create_task(self._wallet_loop(), name="polybot-wallet-loop"),
        ]
        self._emit("engine", "health")

    async def shutdown(self) -> None:
        """Stop background tasks cleanly and optionally cancel owned resting orders."""
        self._stop_event.set()
        for task in self._tasks:
            task.cancel()
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)
            self._tasks.clear()

        if self.settings.cancel_open_orders_on_shutdown:
            open_orders = await self.db.list_orders(
                self.mode,
                statuses=CANCELLABLE,
                limit=-1,
            )
            if open_orders:
                await self.adapter.cancel_all_open_orders(open_orders)

    async def pause(
        self,
        *,
        reason: str = "Paused by operator",
        resumes_at: datetime | None = None,
        actor: str = "operator",
    ) -> EngineStatus:
        """Pause new trade entries, immediately cancel resting entry orders, and keep exits active."""
        await self.db.set_engine_state(
            EngineStateName.PAUSED,
            reason=reason,
            resumes_at=resumes_at,
        )
        if (await self.load_state()).state != EngineStateName.PAUSED:
            return self.status
        await self._cancel_resting_entry_orders(reason=f"pause:{reason}")
        await self.db.log_event(
            "WARNING",
            "engine",
            f"Trading paused: {reason}",
            actor=actor,
            data={"resumes_at": resumes_at.isoformat() if resumes_at else None},
        )
        self._emit("engine", "log")
        return self.status

    async def resume(self, *, actor: str = "operator") -> EngineStatus:
        """Resume autonomous trading after verifying unified promotion/readiness gate."""
        current = await self.db.get_engine_state()
        if (
            self.mode.uses_real_funds and current["state"] == "stopped"
            or actor == "system" and (
                current["state"] != "paused" or not self.resumes_at
                or _parse_dt(current["resumes_at"]) != self.resumes_at
            )
        ):
            return await self.load_state()

        if self.mode.uses_real_funds:
            readiness = await self._resolve_account_readiness()
            allowed, reasons, _report = await may_increase_risk(
                self.db,
                self.settings,
                mode=self.mode,
                account_readiness=readiness,
                persist_gate=True,
                check_engine_state=False,
            )
            if not allowed:
                await self.db.log_event(
                    "WARNING",
                    "engine",
                    f"Resume blocked by promotion gate: {', '.join(reasons[:3])}",
                    actor=actor,
                    data={"blocking_reasons": reasons},
                )
                self._emit("engine", "log")
                return await self.load_state()

        await self.db.set_engine_state(EngineStateName.RUNNING, expected=current)
        if (await self.load_state()).state != EngineStateName.RUNNING:
            return self.status
        await self.db.log_event("INFO", "engine", "Trading resumed", actor=actor)
        self._emit("engine", "log")
        return self.status

    async def halt(
        self,
        *,
        actor: str = "operator",
        reason: str = "Stopped by operator",
    ) -> dict[str, Any]:
        """Emergency Stop: persist ``stopped`` FIRST, cancel owned open orders, report failures."""
        self.state = EngineStateName.STOPPED
        self.reason = reason
        self.resumes_at = None
        await self.db.set_engine_state(EngineStateName.STOPPED, reason=reason, resumes_at=None)

        open_orders = await self.db.list_orders(
            self.mode,
            statuses=CANCELLABLE,
            limit=-1,
        )
        order_by_id = {str(o["id"]): o for o in open_orders}

        cancelled: list[str] = []
        not_cancelled: list[dict[str, str]] = []
        if open_orders:
            try:
                cancel_res = await self.adapter.cancel_all_open_orders(open_orders)
                cancelled = list(cancel_res.cancelled)
                not_cancelled = list(cancel_res.not_cancelled)
            except Exception as exc:
                logger.exception("Bulk cancel failed during halt: %s", exc)
                not_cancelled = [
                    {"id": str(o["id"]), "reason": type(exc).__name__} for o in open_orders
                ]

        for oid in cancelled:
            self._pending_cancel_retry.pop(oid, None)
            self._last_order_mid.pop(oid, None)

        for entry in not_cancelled:
            oid = str(entry.get("id", ""))
            if oid and oid in order_by_id:
                self._pending_cancel_retry[oid] = order_by_id[oid]

        await self.db.log_event(
            "ERROR",
            "engine",
            f"Trading stopped ({len(cancelled)} cancelled, {len(not_cancelled)} pending retry)",
            actor=actor,
            data={"reason": reason, "cancelled": cancelled, "not_cancelled": not_cancelled},
        )
        self._emit("engine", "orders", "exposure", "decisions", "log")
        return {
            "state": EngineStateName.STOPPED.value,
            "cancelled": cancelled,
            "not_cancelled": not_cancelled,
        }

    # -----------------------------------------------------------------------
    # Loop 1: Discovery, Rules, Research, AI Forecast, Quoter & Structural Scan
    # -----------------------------------------------------------------------

    def refresh_timers(self, changes: dict[str, Any], *, activated: bool) -> None:
        for name, event in self._wake.items():
            if f"{name}_interval_seconds" in changes or (name == "scan" and activated):
                event.set()

    async def _next_tick(self, name: str) -> None:
        event = self._wake[name]
        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(
                event.wait(),
                timeout=getattr(self.settings, f"{name}_interval_seconds"),
            )
        event.clear()

    async def _scan_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                await self.run_scan_once(trigger="scheduled")
            except ScanAlreadyRunningError:
                pass
            except Exception:
                logger.exception("Unhandled error in scan_loop")
            self.next_scan_at = datetime.now(UTC) + timedelta(
                seconds=self.settings.scan_interval_seconds
            )
            self._emit("engine")
            await self._next_tick("scan")

    async def _get_latest_market_decision(self, market_id: str) -> dict[str, Any] | None:
        async with self.db.conn.execute(
            """
            SELECT * FROM ai_decisions
            WHERE mode = ? AND market_id = ?
            ORDER BY id DESC LIMIT 1
            """,
            (self.mode.value, market_id),
        ) as cur:
            row = await cur.fetchone()
        return dict(row) if row is not None else None

    async def _raise_action_request(
        self,
        *,
        kind: ActionRequestKind,
        title: str,
        payload: dict[str, Any],
        amount_usd: float | None = None,
        checks: dict[str, Any] | None = None,
    ) -> ActionRequestRecord | None:
        if self.inbox is not None:
            req = await self.inbox.create_or_dedup_request(
                mode=self.mode,
                kind=kind,
                title=title,
                payload=payload,
                amount_usd=amount_usd,
                checks=checks,
            )
            if req is not None:
                self._emit("inbox")
                if self.alert_callback is not None:
                    with contextlib.suppress(Exception):
                        await self.alert_callback(req)
            return req

        existing = await self.db.list_open_action_requests(self.mode)
        for item in existing:
            if item.get("kind") == kind.value:
                return None
        record = ActionRequestRecord(
            id=f"act_{uuid.uuid4().hex[:12]}",
            mode=self.mode,
            kind=kind,
            title=title,
            payload=payload,
            amount_usd=amount_usd,
            checks=checks or {},
        )
        await self.db.create_action_request(record)
        self._emit("inbox")
        if self.alert_callback is not None:
            with contextlib.suppress(Exception):
                await self.alert_callback(record)
        return record

    def _order_budget(self, account: dict[str, Any]) -> float:
        cash = float(account["cash_usd"])
        if self.settings.can_auto_wrap and self.latest_balances:
            cash += self.latest_balances.usdce
        return cash

    async def _resolve_market_for_id(self, market_id: str, *, refresh: bool = False) -> MarketCandidate | None:
        cached = self._markets_by_id.get(market_id)
        if cached is not None and not refresh:
            return cached
        getter = getattr(self.adapter, "get_market", None)
        if callable(getter):
            try:
                res = getter(market_id)
                if asyncio.iscoroutine(res):
                    res = await res
                if isinstance(res, MarketCandidate):
                    self._markets_by_id[res.market_id] = res
                    return res
            except Exception:
                return None
        return cached

    async def _check_nav_circuit_breaker(
        self,
        *,
        bankroll_usd: float,
        ts_now: datetime,
    ) -> tuple[bool, float, float]:
        """Check UTC flow-adjusted daily NAV loss and peak drawdown breaches."""
        nav_metrics = await self.db.get_daily_nav_risk_metrics(self.mode, now=ts_now)
        daily_pnl = float(nav_metrics["daily_pnl_usd"])
        peak_dd = float(nav_metrics["peak_drawdown_usd"])

        breached, loss_limit = is_daily_loss_breached(
            daily_pnl,
            self.settings,
            bankroll_usd=bankroll_usd,
        )
        dd_breached = (
            self.mode == TradingMode.CANARY
            and peak_dd >= self.settings.canary_max_drawdown_usd
        )
        if breached or dd_breached:
            resumes = next_utc_midnight(ts_now)
            reason = (
                f"Canary peak drawdown reached (${peak_dd:.2f} >= ${self.settings.canary_max_drawdown_usd:.2f})"
                if dd_breached
                else f"Daily loss limit reached (${daily_pnl:.2f} <= -${loss_limit:.2f})"
            )
            if dd_breached:
                await self.halt(reason=reason, actor="system")
            else:
                await self.pause(reason=reason, resumes_at=resumes, actor="system")
            await self._raise_action_request(
                kind=ActionRequestKind.CIRCUIT_BREAKER,
                title="Canary drawdown reached. Trading stopped." if dd_breached else "Risk circuit breaker tripped — trading paused until UTC midnight",
                payload={
                    "daily_pnl_usd": round(daily_pnl, 2),
                    "peak_drawdown_usd": round(peak_dd, 2),
                    "resumes_at": None if dd_breached else resumes.isoformat(),
                },
            )
            return True, daily_pnl, peak_dd
        return False, daily_pnl, peak_dd

    async def run_scan_once(
        self,
        *,
        trigger: str = "scheduled",
        now: datetime | None = None,
    ) -> dict[str, Any]:
        """Execute one full discovery -> rules -> filter -> research -> LLM -> quant -> execution pass."""
        await self.load_state()
        if self._scan_lock.locked():
            raise ScanAlreadyRunningError("A market scan is already in progress")

        async with self._scan_lock:
            ts_now = (now or datetime.now(UTC)).astimezone(UTC)
            self.loop_heartbeats["scan"] = time.time()

            # Auto-resume from scheduled daily-loss pause once UTC midnight arrives
            if (
                self.state == EngineStateName.PAUSED
                and self.resumes_at is not None
                and ts_now >= self.resumes_at
            ):
                await self.resume(actor="system")

            if self.state != EngineStateName.RUNNING:
                self._emit("engine", "health")
                return {
                    "skipped": True,
                    "reason": f"engine_{self.state.value}",
                    "steps": {},
                    "skips": {},
                }

            account = await self.db.get_account(self.mode)
            cash_usd = self._order_budget(account)
            open_positions = await self.db.list_positions(self.mode, status="open")
            positions_val = sum(
                float(p["shares"]) * float(p["current_bid"]) for p in open_positions
            )
            bankroll_usd = max(0.0, cash_usd + positions_val)

            cb_tripped, daily_pnl, peak_dd = await self._check_nav_circuit_breaker(
                bankroll_usd=bankroll_usd,
                ts_now=ts_now,
            )
            if cb_tripped:
                code = "canary_drawdown_breached" if self.state == EngineStateName.STOPPED else "daily_loss_limit_reached"
                return {
                    "skipped": True,
                    "reason": code,
                    "resumes_at": self.resumes_at.isoformat() if self.resumes_at else None,
                    "steps": {},
                    "skips": {code: 1},
                }

            # Unified promotion & readiness gate for real-funds modes (CANARY / LIVE)
            if self.mode.uses_real_funds:
                readiness = await self._resolve_account_readiness()
                allowed, block_reasons, _gate = await may_increase_risk(
                    self.db,
                    self.settings,
                    mode=self.mode,
                    account_readiness=readiness,
                    persist_gate=True,
                    now=ts_now,
                )
                if not allowed:
                    await self._cancel_resting_entry_orders(reason="promotion_gate_blocked")
                    return {
                        "skipped": True,
                        "reason": "promotion_gate_blocked",
                        "blocking_reasons": block_reasons,
                        "steps": {},
                        "skips": {"promotion_gate_blocked": 1},
                    }

            if self.llm_router is None or not self.llm_router.configured:
                self._emit("engine", "health", "inbox")
                return {"skipped": True, "reason": "ai_unconfigured", "steps": {}, "skips": {}}

            scan_id = await self.db.start_scan_run(self.mode)
            steps: dict[str, int] = {
                "open": 0,
                "passed_filters": 0,
                "researched": 0,
                "llm_evaluated": 0,
                "had_edge": 0,
                "traded": 0,
                "structural_signals": 0,
            }
            skips: dict[str, int] = {}
            error_msg: str | None = None

            def _bump_skip(code: str) -> None:
                skips[code] = skips.get(code, 0) + 1

            async def skip_quote(decision: DecisionRecord, code: str) -> None:
                decision.recommended_action, decision.kelly_stake_usd = "SKIP", 0
                decision.skip_code = code
                await self.db.insert_ai_decision(decision)
                _bump_skip(code)

            try:
                raw_markets = await self.adapter.discover_markets(limit=100)
                enriched_markets: list[MarketCandidate] = []
                require_verified_rules = self.mode != TradingMode.PAPER

                for raw_mkt in raw_markets:
                    compiled = compile_market_rules(raw_mkt)
                    rules_changed, _prev = await persist_rule_snapshot(
                        self.db, raw_mkt, compiled, observed_at=ts_now
                    )
                    mkt = apply_compiled_rules_to_market(raw_mkt, compiled)
                    self._markets_by_id[mkt.market_id] = mkt
                    self._compiled_rules_by_id[mkt.market_id] = compiled
                    enriched_markets.append(mkt)
                    if rules_changed or mkt.clear_book_on_start:
                        await self._cancel_resting_entry_orders(
                            market_id=mkt.market_id,
                            reason="rules_changed" if rules_changed else "clear_book_on_start",
                        )

                self._last_markets = list(enriched_markets)
                steps["open"] = len(enriched_markets)

                passed_candidates: list[tuple[MarketCandidate, list[dict[str, Any]]]] = []
                for market in enriched_markets:
                    compiled = self._compiled_rules_by_id[market.market_id]
                    if compiled.rejection_reason == "contradictory_rules":
                        _bump_skip("contradictory_rules")
                        continue
                    if require_verified_rules and not compiled.is_tradable_rule:
                        _bump_skip(compiled.rejection_reason or "unverified_rules")
                        continue

                    blocked = await self.db.is_market_blocked(
                        market.market_id,
                        self.mode,
                        now_iso=ts_now.isoformat(),
                    )
                    filt = evaluate_market_filters(
                        market,
                        self.settings,
                        is_blocked=blocked,
                        now=ts_now,
                    )
                    if not filt.passed:
                        _bump_skip(filt.skip_code or "filtered")
                        continue
                    passed_candidates.append((market, filt.checks))

                steps["passed_filters"] = len(passed_candidates)

                # Rank by Tier-1 edge potential and diversify across risk_factor & event_id
                selected = rank_and_diversify_candidates(
                    passed_candidates,
                    self.settings,
                    now=ts_now,
                )

                # Always review ALL held open-position markets even if they dropped out of top-N!
                selected_ids = {m.market_id for m, _ in selected}
                open_by_market: dict[str, dict[str, Any]] = {
                    str(p["market_id"]): p for p in open_positions
                }
                for held_mid in open_by_market:
                    if held_mid in selected_ids:
                        continue
                    held_mkt = await self._resolve_market_for_id(held_mid)
                    if held_mkt is not None:
                        compiled = compile_market_rules(held_mkt)
                        await persist_rule_snapshot(self.db, held_mkt, compiled, observed_at=ts_now)
                        held_mkt = apply_compiled_rules_to_market(held_mkt, compiled)
                        self._markets_by_id[held_mkt.market_id] = held_mkt
                        self._compiled_rules_by_id[held_mkt.market_id] = compiled
                        selected.append((held_mkt, [{"id": "held_position_review", "ok": True}]))
                        selected_ids.add(held_mid)

                open_market_ids = set(open_by_market.keys())
                scanned_books: dict[str, OrderBookSnapshot] = {}

                for market, filter_checks in selected:
                    if self.state != EngineStateName.RUNNING:
                        break
                    try:
                        yes_book = await self.adapter.get_orderbook(market.yes_token_id)
                        scanned_books[market.yes_token_id] = yes_book
                    except Exception as exc:
                        logger.warning(
                            "Quote unavailable for %s (%s)", market.market_id, type(exc).__name__
                        )
                        _bump_skip("book_unavailable")
                        continue

                    router, researcher = self.llm_router, self.researcher
                    if router is None or not router.configured or researcher is None:
                        break
                    research = await researcher.gather(market.question, now=ts_now)
                    steps["researched"] += 1

                    last_decision = await self._get_latest_market_decision(market.market_id)
                    has_open = market.market_id in open_market_ids
                    existing_pos = open_by_market.get(market.market_id)
                    compiled_rules = self._compiled_rules_by_id.get(market.market_id)

                    gate = evaluate_pre_llm_trigger_gate(
                        market,
                        research.news_hash,
                        last_decision=last_decision,
                        settings=self.settings,
                        orderbook=yes_book,
                        has_open_position=has_open,
                        rules_hash=compiled_rules.rules_hash if compiled_rules else market.rules_hash,
                        now=ts_now,
                    )
                    if not gate.should_call_llm:
                        _bump_skip(gate.skip_code or "no_material_change")
                        continue

                    try:
                        if router is not self.llm_router or researcher is not self.researcher:
                            break
                        forecast = await router.forecast(
                            market,
                            research,
                            is_open_position=has_open,
                            orderbook=yes_book,
                            existing_position=existing_pos,
                            compiled_rules=compiled_rules,
                            now=ts_now,
                        )
                    except LLMQuotaExceededError:
                        _bump_skip("llm_budget_exhausted")
                        continue
                    except LLMError as exc:
                        logger.warning("LLM forecast failed for %s: %s", market.market_id, exc)
                        _bump_skip("llm_error")
                        continue

                    steps["llm_evaluated"] += 1
                    ensemble_summary = EnsembleForecastSummary(
                        p_extremized=forecast.p_extremized,
                        p_market_mid=forecast.p_market_mid,
                        p_blended=forecast.p_blended,
                        disagreement_std=forecast.disagreement_std,
                        uncertainty_band=forecast.uncertainty_band,
                        dispute_haircut=forecast.dispute_haircut,
                        abstain_code=forecast.abstain_code,
                        rules_hash=forecast.rules_hash or market.rules_hash,
                        role_votes=list(forecast.role_votes),
                    )
                    decision = DecisionRecord(
                        mode=self.mode,
                        market_id=market.market_id,
                        condition_id=market.condition_id,
                        event_id=market.event_id,
                        question=market.question,
                        market_price_yes=yes_book.mid_price if yes_book.mid_price is not None else market.yes_price,
                        raw_ai_prob_yes=forecast.raw_probability_yes,
                        calibrated_ai_prob_yes=forecast.calibrated_probability_yes,
                        confidence=forecast.confidence,
                        rationale={
                            "why_bullets": [b.model_dump() for b in forecast.why_bullets],
                            "key_risks": forecast.key_risks,
                            "invalidation_triggers": forecast.invalidation_triggers,
                        },
                        sources=[s.model_dump() for s in research.snippets],
                        news_hash=research.news_hash,
                        provider_name=forecast.provider_name,
                        model_name=forecast.model_name,
                        prompt_tokens=forecast.prompt_tokens,
                        completion_tokens=forecast.completion_tokens,
                        estimated_cost_usd=forecast.estimated_cost_usd,
                        rules_hash=forecast.rules_hash or market.rules_hash,
                        p_extremized=forecast.p_extremized,
                        p_blended=forecast.p_blended,
                        disagreement_std=forecast.disagreement_std,
                        abstain_code=forecast.abstain_code,
                        ensemble=ensemble_summary,
                        created_at=ts_now,
                    )

                    if router is not self.llm_router or researcher is not self.researcher:
                        decision.skip_code = "settings_changed"
                        await self.db.insert_ai_decision(decision)
                        break
                    if self.state != EngineStateName.RUNNING:
                        decision.skip_code = "engine_not_running"
                        await self.db.insert_ai_decision(decision)
                        break

                    try:
                        yes_book, no_book = await asyncio.gather(
                            self.adapter.get_orderbook(market.yes_token_id),
                            self.adapter.get_orderbook(market.no_token_id),
                        )
                        scanned_books[market.yes_token_id] = yes_book
                        scanned_books[market.no_token_id] = no_book
                    except Exception as exc:
                        logger.warning(
                            "Quote refresh failed for %s (%s)", market.market_id, type(exc).__name__
                        )
                        decision.skip_code = "book_unavailable"
                        decision.trace = {"checks": filter_checks + gate.checks}
                        await self.db.insert_ai_decision(decision)
                        _bump_skip(decision.skip_code)
                        continue

                    # Refresh live exposures including risk_factor and canary limits
                    account = await self.db.get_account(self.mode)
                    cash_usd = self._order_budget(account)
                    mkt_exp = await self.db.get_market_exposure_usd(self.mode, market.market_id)
                    evt_exp = await self.db.get_event_exposure_usd(self.mode, market.event_id)
                    cat_exp = await self.db.get_category_exposure_usd(self.mode, market.category)
                    fac_exp = await self.db.get_factor_exposure_usd(market.risk_factor, self.mode)
                    tot_exp = await self.db.get_total_exposure_usd(self.mode)
                    event_open_count = sum(
                        1
                        for p in open_positions
                        if market.event_id and str(p.get("event_id", "")) == market.event_id
                    )

                    canary_cap: float | None = None
                    if self.mode == TradingMode.CANARY:
                        working_orders = await self.db.list_orders(
                            self.mode, statuses=CANCELLABLE, limit=-1
                        )
                        canary_cap = self.settings.canary_order_risk_limit(
                            current_nav_usd=bankroll_usd,
                            daily_pnl_usd=daily_pnl,
                            peak_drawdown_usd=peak_dd,
                            open_positions=len(open_positions),
                            working_orders=len(working_orders),
                        )

                    evaluation = evaluate_directional_trade(
                        market,
                        forecast,
                        yes_book,
                        self.settings,
                        no_book=no_book,
                        bankroll_usd=bankroll_usd,
                        available_cash_usd=cash_usd,
                        market_exposure_usd=mkt_exp,
                        event_exposure_usd=evt_exp,
                        open_positions_in_event=event_open_count,
                        category_exposure_usd=cat_exp,
                        factor_exposure_usd=fac_exp,
                        total_exposure_usd=tot_exp,
                        daily_pnl_usd=daily_pnl,
                        canary_max_stake_usd=canary_cap,
                        now=ts_now,
                        prior_checks=filter_checks + gate.checks,
                    )

                    if evaluation.horizon_adjusted_edge >= self.settings.min_edge:
                        steps["had_edge"] += 1

                    decision.net_edge = evaluation.sizing.net_edge
                    decision.kelly_stake_usd = evaluation.sizing.stake_usd
                    decision.recommended_action = (
                        forecast.recommended_action.upper()
                        if forecast.recommended_action.upper() == "EXIT"
                        else evaluation.recommended_action
                    )
                    decision.skip_code = evaluation.skip_code
                    decision.p_extremized = evaluation.p_extremized
                    decision.p_blended = evaluation.p_blended
                    decision.trace = evaluation.trace | {"llm_action": forecast.recommended_action}
                    if not evaluation.sizing.feasible or evaluation.sizing.side is None:
                        await self.db.insert_ai_decision(decision)
                        _bump_skip(evaluation.skip_code or "sizing_rejected")
                        continue

                    chosen_side = evaluation.sizing.side
                    token_id = (
                        market.yes_token_id if chosen_side == OutcomeSide.YES else market.no_token_id
                    )
                    chosen_book = yes_book if chosen_side == OutcomeSide.YES else no_book
                    fair_side = (
                        (evaluation.p_blended or forecast.calibrated_probability_yes)
                        if chosen_side == OutcomeSide.YES
                        else (1.0 - (evaluation.p_blended or forecast.calibrated_probability_yes))
                    )

                    # Maker-first EV_make vs EV_take quote planning & FIFO queue preservation
                    order_price = evaluation.order_price
                    order_shares = evaluation.sizing.shares
                    post_only = evaluation.post_only
                    if self.settings.prefer_maker_post_only:
                        qplan = compute_maker_vs_taker_plan(
                            market,
                            chosen_book,
                            chosen_side,
                            fair_prob=fair_side,
                            stake_usd=evaluation.sizing.stake_usd,
                            settings=self.settings,
                            hurdle_cost=evaluation.hurdle_cost,
                            uncertainty_band=forecast.uncertainty_band,
                        )
                        if qplan.mode == "skip":
                            await skip_quote(decision, qplan.reason or "negative_quote_ev")
                            continue
                        order_price = qplan.price
                        order_shares = qplan.shares
                        post_only = qplan.post_only

                        # Preserve FIFO queue on existing resting BUY order if drift is small
                        existing_orders = await self.db.list_orders(
                            self.mode, statuses=CANCELLABLE, limit=-1
                        )
                        same_token_resting = [
                            o
                            for o in existing_orders
                            if str(o.get("token_id")) == token_id
                            and str(o.get("side", "")).upper() == OrderSide.BUY.value
                            and bool(o.get("post_only"))
                        ]
                        if same_token_resting:
                            if not should_replace_resting_quote(
                                same_token_resting[0],
                                target_price=order_price,
                                target_shares=order_shares,
                                tick_size=market.tick_size,
                            ):
                                await skip_quote(decision, "queue_preserved")
                                continue
                            for old_ord in same_token_resting:
                                cancelled, _ = await self.adapter.cancel_order(
                                    str(old_ord["id"]),
                                    old_ord.get("exchange_order_id"),
                                )
                                if not cancelled:
                                    decision.skip_code = "cancel_unconfirmed"
                                    break
                            if decision.skip_code:
                                await skip_quote(decision, decision.skip_code)
                                continue

                    if abs(fair_side - order_price) > self.settings.max_plausible_edge:
                        await skip_quote(decision, "implausible_edge")
                        continue
                    if post_only:
                        fee = market.fee_schedule.maker_fee_per_share(order_price)
                        decision.trace["costs"].update(fee=fee, slippage=0)
                        decision.net_edge = fair_side - order_price - fee
                    decision.trace["quote"] = {"price": order_price, "post_only": post_only}
                    decision_id = await self.db.insert_ai_decision(decision)
                    order = OrderRecord(
                        id=f"ord_{uuid.uuid4().hex[:12]}",
                        client_intent_id=f"intent_{uuid.uuid4().hex[:16]}",
                        decision_id=decision_id,
                        mode=self.mode,
                        market_id=market.market_id,
                        condition_id=market.condition_id,
                        risk_factor=market.risk_factor,
                        token_id=token_id,
                        protocol_version=market.protocol_version,
                        settlement_route=market.settlement_route,
                        side=OrderSide.BUY,
                        outcome=chosen_side,
                        order_type="LIMIT" if post_only else "FOK",
                        post_only=post_only,
                        price=order_price,
                        requested_size=order_shares,
                        reserved_usd=evaluation.sizing.stake_usd,
                        status="pending",
                        reason=f"ai_directional_edge:{evaluation.sizing.net_edge:.4f}",
                        expires_at=ts_now + timedelta(seconds=self.settings.resting_order_ttl_seconds),
                        created_at=ts_now,
                        updated_at=ts_now,
                    )
                    try:
                        if self.mode.uses_real_funds:
                            await self.enforce_running_gate("order")
                            if self.state != EngineStateName.RUNNING:
                                _bump_skip("promotion_gate_blocked")
                                break
                        exec_res = await self.adapter.place_order(order, orderbook=chosen_book)
                    except ValueError as exc:
                        logger.warning(
                            "Order preflight failed for %s (%s)", market.market_id, type(exc).__name__
                        )
                        _bump_skip("order_preflight")
                        continue
                    if exec_res.accepted:
                        if post_only and chosen_book.mid_price is not None:
                            self._last_order_mid[exec_res.order_id or order.id] = chosen_book.mid_price
                        if exec_res.filled_size:
                            steps["traded"] += 1
                            open_positions = await self.db.list_positions(self.mode, status="open")
                            open_market_ids.add(market.market_id)
                    else:
                        _bump_skip(exec_res.reason or exec_res.status)

                # Optional rule-verified Structural & Endgame Data-Oracle Bond scanners
                if (
                    self.state == EngineStateName.RUNNING
                    and (self.settings.enable_endgame_data_bonds or self.settings.enable_structural_scanner)
                    and enriched_markets
                ):
                    struct_signals = scan_structural_opportunities(
                        enriched_markets,
                        scanned_books,
                        self.settings,
                        compiled_rules_by_id=self._compiled_rules_by_id,
                        now=ts_now,
                    )
                    steps["structural_signals"] = len(struct_signals)
            except Exception as exc:
                error_msg = type(exc).__name__
                logger.exception("Scan run %d failed: %s", scan_id, exc)
            finally:
                await self.db.finish_scan_run(
                    scan_id,
                    steps=steps,
                    skips=skips,
                    error=error_msg,
                )
                self.next_scan_at = ts_now + timedelta(seconds=self.settings.scan_interval_seconds)
                self._emit(
                    "scan",
                    "decisions",
                    "positions",
                    "orders",
                    "account",
                    "exposure",
                    "engine",
                    "health",
                    "log",
                )

            return {
                "scan_id": scan_id,
                "trigger": trigger,
                "steps": steps,
                "skips": skips,
                "error": error_msg,
            }

    # -----------------------------------------------------------------------
    # Loop 2: Guardian (Jump/Rule Cancels, Bid Mark-to-Market, Exits & Binary Arb)
    # -----------------------------------------------------------------------

    async def _guardian_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                await self.run_guardian_once()
            except Exception:
                logger.exception("Unhandled error in guardian_loop")
            await self._next_tick("guardian")

    async def run_guardian_once(self, *, now: datetime | None = None) -> dict[str, Any]:
        """Mark open positions, run jump/rule cancel reflexes, sweep stale orders, run exits & arb."""
        await self.load_state()
        ts_now = (now or datetime.now(UTC)).astimezone(UTC)
        self.loop_heartbeats["guardian"] = time.time()

        summary: dict[str, Any] = {
            "retried_cancels": 0,
            "marked_positions": 0,
            "stale_cancelled": 0,
            "reflex_cancelled": 0,
            "exits_executed": 0,
            "arbs_executed": 0,
            "resolutions_synced": 0,
        }

        # Always retry any orders that failed to cancel during halt() or pause()
        if self._pending_cancel_retry:
            for oid, order in list(self._pending_cancel_retry.items()):
                ok, _reason = await self.adapter.cancel_order(
                    oid,
                    order.get("exchange_order_id"),
                )
                if ok:
                    self._pending_cancel_retry.pop(oid, None)
                    self._last_order_mid.pop(oid, None)
                    summary["retried_cancels"] += 1

        if self.state == EngineStateName.STOPPED:
            if summary["retried_cancels"] > 0:
                self._emit("orders", "engine", "exposure", "decisions", "log")
            return summary

        summary["resolutions_synced"] = await self._maybe_sync_resolutions()

        # 1. Sweep stale resting post_only orders & jump/rule/dispute cancel reflexes
        open_orders = await self.db.list_orders(
            self.mode,
            statuses=CANCELLABLE,
            limit=-1,
        )
        stale_orders = find_stale_resting_orders(open_orders, self.settings, now=ts_now)
        stale_ids = {str(o["id"]) for o in stale_orders}
        for stale in stale_orders:
            ok, _reason = await self.adapter.cancel_order(
                str(stale["id"]),
                stale.get("exchange_order_id"),
            )
            if ok:
                summary["stale_cancelled"] += 1
                self._last_order_mid.pop(str(stale["id"]), None)

        # Jump / rule-change / dispute / stale-book cancel reflexes on remaining BUY resting orders
        rule_checks = {}
        for order in open_orders:
            oid = str(order["id"])
            if oid in stale_ids or str(order.get("side", "")).upper() != OrderSide.BUY.value:
                continue
            mkt_id = str(order.get("market_id", ""))
            tok_id = str(order.get("token_id", ""))
            if mkt_id not in rule_checks:
                market = await self._resolve_market_for_id(mkt_id, refresh=True)
                rules_changed = market is None
                if market is not None:
                    compiled = compile_market_rules(market)
                    rules_changed, _ = await persist_rule_snapshot(
                        self.db, market, compiled, observed_at=ts_now
                    )
                    market = apply_compiled_rules_to_market(market, compiled)
                    self._markets_by_id[market.market_id] = market
                    self._compiled_rules_by_id[market.market_id] = compiled
                rule_checks[mkt_id] = market, rules_changed
            market, rules_changed = rule_checks[mkt_id]

            book: OrderBookSnapshot | None = None
            try:
                book = await self.adapter.get_orderbook(tok_id)
            except Exception:
                book = None

            ref_mid = self._last_order_mid.get(oid)
            should_cancel, cancel_reason = check_quote_cancel_triggers(
                market=market,
                book=book,
                reference_mid=ref_mid,
                settings=self.settings,
                rules_changed=rules_changed,
            )
            if should_cancel:
                ok, _ = await self.adapter.cancel_order(oid, order.get("exchange_order_id"))
                if ok:
                    summary["reflex_cancelled"] += 1
                    self._last_order_mid.pop(oid, None)
                    await self.db.log_event(
                        "WARNING",
                        "orders",
                        f"Reflex-cancelled resting order {oid} ({cancel_reason})",
                        data={"order_id": oid, "market_id": mkt_id, "reason": cancel_reason},
                    )
            elif book is not None and book.mid_price is not None and ref_mid is None:
                self._last_order_mid[oid] = book.mid_price

        # Never award a simulated fill on a quote invalidated by a rule change or dispute.
        await self.adapter.reconcile_resting()

        # 2. Mark ALL open positions to best_bid & evaluate automatic exits (with latest forecast!)
        open_positions = await self.db.list_positions(self.mode, status="open")
        pair_counts: dict[str, int] = {}
        for p in open_positions:
            pid = p.get("pair_id")
            if pid:
                pair_counts[str(pid)] = pair_counts.get(str(pid), 0) + 1

        for pos in open_positions:
            try:
                book = await self.adapter.get_orderbook(str(pos["token_id"]))
                fee_schedule = await self.adapter.market_fee_schedule(str(pos["market_id"]))
            except Exception as exc:
                logger.warning("Cannot price position %s (%s)", pos["id"], type(exc).__name__)
                continue
            if book.best_bid is not None:
                pos["current_bid"] = book.best_bid
                pos["marked_at"] = ts_now.isoformat()
                async with self.db.write_tx() as conn:
                    cur = await conn.execute(
                        """UPDATE positions SET current_bid=?, marked_at=?
                           WHERE id=? AND mode=? AND status='open' AND shares=?""",
                        (book.best_bid, pos["marked_at"], pos["id"], self.mode, pos["shares"]),
                    )
                    if cur.rowcount != 1:
                        continue
                summary["marked_positions"] += 1

            pair_id = pos.get("pair_id")
            has_matched_pair = bool(pair_id and pair_counts.get(str(pair_id), 0) >= 2)
            latest_dec_row = await self._get_latest_market_decision(str(pos["market_id"]))
            latest_forecast = _forecast_from_decision_row(latest_dec_row)

            signal = evaluate_position_exit(
                pos,
                book,
                fee_schedule,
                self.settings,
                latest_forecast=latest_forecast,
                has_matched_pair=has_matched_pair,
            )
            if signal.should_exit:
                depth = book.walk_sell_vwap(pos["shares"], fee_schedule)
                if not depth.feasible:
                    continue
                try:
                    closed = await self._execute_position_close(
                        pos,
                        book=book,
                        min_price=depth.worst_price,
                        reason=f"auto_{signal.trigger}: {signal.reason}",
                        actor="guardian",
                        now=ts_now,
                    )
                except (ValueError, RuntimeError, PermissionError) as exc:
                    logger.warning(
                        "Exit deferred for position %s (%s)", pos["id"], type(exc).__name__
                    )
                    continue
                if closed:
                    summary["exits_executed"] += 1

        # Check UTC flow-adjusted NAV loss/drawdown after marking open positions
        if self.state == EngineStateName.RUNNING:
            account = await self.db.get_account(self.mode)
            cash_usd = self._order_budget(account)
            pos_val = sum(float(p["shares"]) * float(p["current_bid"]) for p in open_positions)
            await self._check_nav_circuit_breaker(bankroll_usd=max(0.0, cash_usd + pos_val), ts_now=ts_now)

        # 3. Optional single-condition binary arbitrage (ONLY in RUNNING state)
        if self.mode.uses_real_funds and (open_orders or self.settings.enable_live_arb):
            await self.enforce_running_gate("guardian")
        if self.state == EngineStateName.RUNNING and self.settings.enable_live_arb and self._last_markets:
            account = await self.db.get_account(self.mode)
            cash_usd = self._order_budget(account)
            for market in self._last_markets[: self.settings.max_markets_per_scan]:
                if cash_usd < market.min_order_size:
                    break
                try:
                    yes_book, no_book = await asyncio.gather(
                        self.adapter.get_orderbook(market.yes_token_id),
                        self.adapter.get_orderbook(market.no_token_id),
                    )
                except Exception as exc:
                    logger.warning(
                        "Pair unavailable for %s (%s)", market.market_id, type(exc).__name__
                    )
                    continue
                arb = quote_binary_arbitrage(
                    market,
                    yes_book,
                    no_book,
                    self.settings,
                    max_notional_usd=min(cash_usd, self.settings.max_trade_usd),
                )
                if not arb.feasible:
                    continue
                executed = await self.adapter.execute_pair(
                    market, arb.target_shares, arb.gas_reserve_usd
                )
                if executed:
                    summary["arbs_executed"] += 1
                    account = await self.db.get_account(self.mode)
                    cash_usd = self._order_budget(account)

        if any(summary.values()) or open_orders:
            self._emit("positions", "orders", "decisions", "account", "exposure", "inbox", "log")
        return summary

    async def _execute_position_close(
        self,
        pos: dict[str, Any],
        *,
        book: OrderBookSnapshot | None = None,
        min_price: float | None = None,
        block_reentry: bool = False,
        reason: str = "manual_close",
        actor: str = "operator",
        now: datetime | None = None,
    ) -> dict[str, Any] | None:
        ts_now = (now or datetime.now(UTC)).astimezone(UTC)
        ob = book or await self.adapter.get_orderbook(str(pos["token_id"]))
        bid = ob.best_bid
        if bid is None:
            return None
        if min_price is not None and bid < min_price:
            raise ValueError(f"Current bid {bid:.4f} is below min_price {min_price:.4f}")

        order = OrderRecord(
            id=f"ord_{uuid.uuid4().hex[:12]}",
            client_intent_id=f"close_{uuid.uuid4().hex[:16]}",
            pair_id=pos.get("pair_id"),
            position_id=str(pos["id"]),
            mode=self.mode,
            market_id=str(pos["market_id"]),
            condition_id=str(pos.get("condition_id", "")),
            risk_factor=str(pos.get("risk_factor") or "uncategorized"),
            token_id=str(pos["token_id"]),
            protocol_version=pos.get("protocol_version", "v1"),
            settlement_route=SettlementRoute(pos.get("settlement_route", "v1_standard")),
            side=OrderSide.SELL,
            outcome=OutcomeSide(str(pos["outcome"]).upper()),
            order_type="FOK",
            post_only=False,
            price=min_price if min_price is not None else bid,
            requested_size=float(pos["shares"]),
            status="pending",
            reason=reason,
            created_at=ts_now,
            updated_at=ts_now,
        )
        res = await self.adapter.place_order(order, orderbook=ob)
        if not res.accepted or res.filled_size <= 0.0:
            return None
        closed = await self.db.get_position(order.position_id)
        if not closed or closed["mode"] != self.mode or closed["status"] != "closed":
            raise RuntimeError("Position has not fully settled. Check the remaining shares.")
        realized_pnl = closed["realized_pnl_usd"] - pos["realized_pnl_usd"]
        proceeds = pos["cost_basis_usd"] + realized_pnl

        if block_reentry:
            await self.db.block_market(
                str(pos["market_id"]),
                self.mode,
                blocked_until=ts_now + timedelta(hours=24),
                reason=f"Closed by {actor}",
            )

        await self.db.log_event(
            "INFO",
            "positions",
            f"Closed {pos['outcome']} position {pos['id']} ({reason}) PnL ${realized_pnl:+.2f}",
            actor=actor,
            data={
                "position_id": pos["id"],
                "proceeds_usd": proceeds,
                "realized_pnl_usd": realized_pnl,
            },
        )
        self._emit("positions", "orders", "account", "exposure", "log")
        return closed

    # -----------------------------------------------------------------------
    # Loop 3: Wallet Sync, Resolution Labeling, Equity Curve, Redemptions & Profits
    # -----------------------------------------------------------------------

    async def _wallet_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                await self.run_wallet_sync_once()
            except Exception:
                logger.exception("Unhandled error in wallet_loop")
            await self._next_tick("wallet_sync")

    async def run_wallet_sync_once(self, *, now: datetime | None = None) -> dict[str, Any]:
        """Sync wallet balances, sync resolution labels, record NAV/equity, redeem, and prompt profits."""
        await self.load_state()
        ts_now = (now or datetime.now(UTC)).astimezone(UTC)
        self.loop_heartbeats["wallet"] = time.time()

        balances = await self.adapter.get_wallet_balances()
        self.latest_balances = balances

        resolutions_synced = await self._maybe_sync_resolutions()

        open_positions = await self.db.list_positions(self.mode, status="open")

        redeemed_count = 0
        if self.state != EngineStateName.STOPPED and self.settings.auto_redeem_positions:
            for pos in list(open_positions):
                end_dt = _parse_dt(pos.get("end_date"))
                if end_dt is not None and ts_now < end_dt:
                    continue
                res = await self.adapter.redeem_position(pos)
                if res.redeemed:
                    redeemed_count += 1

        # Recompute equity snapshot (also updates nav_checkpoints atomically inside db.record_equity_snapshot)
        account = await self.db.get_account(self.mode)
        open_positions = await self.db.list_positions(self.mode, status="open")
        positions = await self.db.list_positions(self.mode)

        cash_usd = float(account["cash_usd"])
        positions_usd = sum(float(p["shares"]) * float(p["current_bid"]) for p in open_positions)
        total_equity = cash_usd + positions_usd
        unrealized = sum(
            float(p["shares"]) * float(p["current_bid"]) - float(p["cost_basis_usd"])
            for p in open_positions
        )
        realized = sum(float(p["realized_pnl_usd"]) for p in positions)
        daily_pnl = await self.db.daily_pnl_usd(self.mode, now=ts_now)

        await self.db.record_equity_snapshot(
            self.mode,
            cash_usd=round(cash_usd, 4),
            positions_usd=round(positions_usd, 4),
            total_equity_usd=round(total_equity, 4),
            net_flows_usd=float(account.get("net_flows_usd", 0.0)),
            unrealized_pnl_usd=round(unrealized, 4),
            realized_pnl_usd=round(realized, 4),
            daily_pnl_usd=round(daily_pnl, 4),
            created_at=ts_now,
        )

        # Low gas and profit prompt checks (disabled while STOPPED)
        if self.state != EngineStateName.STOPPED:
            readiness = await self._resolve_account_readiness()
            if (
                self.mode.uses_real_funds
                and requires_direct_pol_gas(self.settings, balances, readiness)
                and balances.pol < self.settings.min_pol_gas
            ):
                await self._raise_action_request(
                    kind=ActionRequestKind.ADD_GAS,
                    title=f"Low POL gas ({balances.pol:.2f} POL left)",
                    payload={
                        "pol": balances.pol,
                        "min_pol_gas": self.settings.min_pol_gas,
                        "wallet_address": balances.wallet_address,
                    },
                )

            baseline = float(account["profit_baseline_usd"])
            available_profit = int(await spendable_profit(self.db, self.mode) * 100) / 100
            if available_profit >= self.settings.profit_prompt_threshold_usd:
                await self._raise_action_request(
                    kind=ActionRequestKind.PROFIT_AVAILABLE,
                    title=f"${available_profit:.2f} profit available to withdraw or compound",
                    amount_usd=round(available_profit, 2),
                    payload={
                        "cash_usd": round(cash_usd, 2),
                        "profit_baseline_usd": round(baseline, 2),
                        "available_profit_usd": round(available_profit, 2),
                    },
                )

        self._emit("wallet", "account", "positions", "inbox", "health")
        return {
            "total_equity_usd": round(total_equity, 4),
            "cash_usd": round(cash_usd, 4),
            "positions_usd": round(positions_usd, 4),
            "redeemed_count": redeemed_count,
            "resolutions_synced": resolutions_synced,
        }

    # -----------------------------------------------------------------------
    # Manual operator actions. Live submission still checks the persisted Stop.
    # -----------------------------------------------------------------------

    async def manual_close_position(
        self,
        position_id: str,
        *,
        min_price: float | None = None,
        block_reentry: bool = True,
        actor: str = "operator",
    ) -> dict[str, Any]:
        """Close an open position within the active adapter's custody rules."""
        pos = await self.db.get_position(position_id)
        if pos is None or pos["mode"] != self.mode.value or pos["status"] != "open":
            raise KeyError(f"Open position not found in {self.mode.value} mode: {position_id}")
        closed = await self._execute_position_close(
            pos,
            min_price=min_price,
            block_reentry=block_reentry,
            reason="manual_close",
            actor=actor,
        )
        if closed is None:
            raise RuntimeError(f"Unable to close position {position_id}")
        return closed

    async def manual_merge_pair(
        self,
        position_id: str,
        *,
        actor: str = "operator",
    ) -> MergeResult:
        """Merge a matched YES + NO pair back into collateral."""
        pos = await self.db.get_position(position_id)
        if pos is None or pos["mode"] != self.mode.value or pos["status"] != "open":
            raise KeyError(f"Open position not found: {position_id}")
        pair_id = pos.get("pair_id")
        if not pair_id:
            raise ValueError("Position is not part of a matched YES+NO pair")
        open_positions = await self.db.list_positions(self.mode, status="open")
        legs = [p for p in open_positions if p.get("pair_id") == pair_id]
        yes_leg = next((p for p in legs if str(p["outcome"]).upper() == "YES"), None)
        no_leg = next((p for p in legs if str(p["outcome"]).upper() == "NO"), None)
        if yes_leg is None or no_leg is None:
            raise ValueError("Matching counterpart leg not found")

        result = await self.adapter.merge_pair(yes_leg, no_leg)
        if result.merged:
            await self.db.log_event(
                "INFO",
                "positions",
                f"Merged pair {pair_id} for ${result.proceeds_usd:.2f}",
                actor=actor,
            )
            self._emit("positions", "account", "exposure", "log")
        return result

    async def cancel_resting_order(self, order_id: str, *, actor: str = "operator") -> bool:
        """Cancel a single open order manually."""
        orders = await self.db.list_orders(self.mode, limit=200)
        target = next((o for o in orders if str(o["id"]) == order_id), None)
        if target is None:
            return False
        ok, reason = await self.adapter.cancel_order(order_id, target.get("exchange_order_id"))
        if ok:
            self._pending_cancel_retry.pop(order_id, None)
            self._last_order_mid.pop(order_id, None)
            await self.db.log_event("INFO", "orders", f"Cancelled order {order_id}", actor=actor)
            self._emit("orders", "exposure", "decisions", "log")
        else:
            await self.db.log_event(
                "WARNING",
                "orders",
                f"Failed to cancel order {order_id}: {reason}",
                actor=actor,
            )
        return ok
