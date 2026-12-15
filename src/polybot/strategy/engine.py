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
    ActionRequestKind,
    ActionRequestRecord,
    DecisionRecord,
    EngineStateName,
    EngineStatus,
    FeeScheduleModel,
    MarketCandidate,
    OrderBookSnapshot,
    OrderRecord,
    OrderSide,
    OutcomeSide,
    PositionRecord,
    SettlementRoute,
    StrategyKind,
    TradingMode,
    WalletBalances,
)
from polybot.research.aggregator import ResearchAggregator
from polybot.strategy.arbitrage import quote_binary_arbitrage
from polybot.strategy.exits import evaluate_position_exit, find_stale_resting_orders
from polybot.strategy.filters import evaluate_market_filters, evaluate_pre_llm_trigger_gate
from polybot.strategy.quant import (
    evaluate_directional_trade,
    is_daily_loss_breached,
    next_utc_midnight,
)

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

    async def check_market_resolution(
        self,
        condition_id: str,
        settlement_route: SettlementRoute,
    ) -> dict[str, Any] | None: ...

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


class BotEngine:
    """Three-loop trading supervisor with persistent SQLite engine state and SSE updates."""

    def __init__(
        self,
        *,
        settings: Settings,
        db: Database,
        adapter: TradingAdapterProtocol,
        llm_router: FallbackLLMRouter,
        researcher: ResearchAggregator,
        hub: SliceNotifierProtocol | None = None,
        inbox: Any | None = None,
        alert_callback: Any | None = None,
    ) -> None:
        self.settings = settings
        self.db = db
        self.adapter = adapter
        self.llm_router = llm_router
        self.researcher = researcher
        self.hub = hub
        self.inbox = inbox
        self.alert_callback = alert_callback

        self.mode: TradingMode = adapter.mode
        self.state: EngineStateName = EngineStateName.RUNNING
        self.reason: str = ""
        self.resumes_at: datetime | None = None
        self.next_scan_at: datetime | None = None
        self.loop_heartbeats: dict[str, float] = {}
        self.latest_balances: WalletBalances | None = None

        self._scan_lock = asyncio.Lock()
        self._state_loaded = False
        self._stop_event = asyncio.Event()
        self._tasks: list[asyncio.Task[Any]] = []
        self._pending_cancel_retry: dict[str, dict[str, Any]] = {}
        self._last_markets: list[MarketCandidate] = []
        self._market_cache: dict[str, MarketCandidate] = {}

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
        self._state_loaded = True
        return self.status

    async def start(self) -> None:
        """Load persisted state first, then launch the 3 supervised async loops."""
        await self.load_state()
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
                statuses=("pending", "open", "resting", "partially_filled"),
            )
            if open_orders:
                result = await self.adapter.cancel_all_open_orders(open_orders)
                for oid in result.cancelled:
                    await self.db.update_order_status(oid, "cancelled", reason="shutdown")

    async def pause(
        self,
        *,
        reason: str = "Paused by operator",
        resumes_at: datetime | None = None,
        actor: str = "operator",
    ) -> EngineStatus:
        """Pause new trade entries while keeping exits and wallet sync active."""
        self.state = EngineStateName.PAUSED
        self.reason = reason
        self.resumes_at = resumes_at
        await self.db.set_engine_state(
            EngineStateName.PAUSED,
            reason=reason,
            resumes_at=resumes_at,
        )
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
        """Resume autonomous trading."""
        self.state = EngineStateName.RUNNING
        self.reason = ""
        self.resumes_at = None
        await self.db.set_engine_state(EngineStateName.RUNNING, reason="", resumes_at=None)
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
        # 1. Persist stopped state BEFORE network calls so restarts never undo Stop
        self.state = EngineStateName.STOPPED
        self.reason = reason
        self.resumes_at = None
        await self.db.set_engine_state(EngineStateName.STOPPED, reason=reason, resumes_at=None)

        # 2. Cancel all owned open/resting orders
        open_orders = await self.db.list_orders(
            self.mode,
            statuses=("pending", "open", "resting", "partially_filled"),
            limit=200,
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
                    {"id": str(o["id"]), "reason": str(exc)} for o in open_orders
                ]

        for oid in cancelled:
            await self.db.update_order_status(oid, "cancelled", reason=reason)
            self._pending_cancel_retry.pop(oid, None)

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
        self._emit("engine", "orders", "log")
        return {
            "state": EngineStateName.STOPPED.value,
            "cancelled": cancelled,
            "not_cancelled": not_cancelled,
        }

    # -----------------------------------------------------------------------
    # Loop 1: Discovery, Research, AI Forecast & Quant Execution
    # -----------------------------------------------------------------------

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
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(
                    self._stop_event.wait(),
                    timeout=self.settings.scan_interval_seconds,
                )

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

    async def _compute_daily_pnl_usd(self) -> float:
        """Compute today's UTC realized + open unrealized PnL for daily-loss breaker."""
        day_start = datetime.now(UTC).replace(hour=0, minute=0, second=0, microsecond=0).isoformat()
        async with self.db.conn.execute(
            """
            SELECT COALESCE(SUM(realized_pnl_usd), 0.0) AS realized
            FROM positions
            WHERE mode = ? AND closed_at IS NOT NULL AND closed_at >= ?
            """,
            (self.mode.value, day_start),
        ) as cur:
            row = await cur.fetchone()
        realized_today = float(row["realized"]) if row is not None else 0.0

        open_positions = await self.db.list_positions(self.mode, status="open")
        unrealized = 0.0
        for pos in open_positions:
            mark_val = float(pos["shares"]) * float(pos["current_bid"])
            unrealized += mark_val - float(pos["cost_basis_usd"])
        return realized_today + unrealized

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

        # Direct DB fallback if InboxService isn't attached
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

    async def run_scan_once(
        self,
        *,
        trigger: str = "scheduled",
        now: datetime | None = None,
    ) -> dict[str, Any]:
        """Execute one full discovery -> filter -> research -> LLM -> quant -> execution pass."""
        if not self._state_loaded:
            await self.load_state()
        if self._scan_lock.locked():
            raise ScanAlreadyRunningError("A market scan is already in progress")

        async with self._scan_lock:
            ts_now = now or datetime.now(UTC)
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
            cash_usd = float(account["cash_usd"])
            open_positions = await self.db.list_positions(self.mode, status="open")
            positions_val = sum(
                float(p["shares"]) * float(p["current_bid"]) for p in open_positions
            )
            bankroll_usd = max(cash_usd + positions_val, float(account["initial_balance_usd"]))
            daily_pnl = await self._compute_daily_pnl_usd()

            breached, loss_limit = is_daily_loss_breached(daily_pnl, self.settings)
            if breached:
                resumes = next_utc_midnight(ts_now)
                await self.pause(
                    reason=f"Daily loss limit reached (${daily_pnl:.2f} <= -${loss_limit:.2f})",
                    resumes_at=resumes,
                    actor="system",
                )
                await self._raise_action_request(
                    kind=ActionRequestKind.CIRCUIT_BREAKER,
                    title="Daily loss limit reached — trading paused until UTC midnight",
                    payload={"daily_pnl_usd": round(daily_pnl, 2), "resumes_at": resumes.isoformat()},
                )
                return {
                    "skipped": True,
                    "reason": "daily_loss_limit_reached",
                    "resumes_at": resumes.isoformat(),
                    "steps": {},
                    "skips": {"daily_loss_limit_reached": 1},
                }

            scan_id = await self.db.start_scan_run(self.mode)
            steps: dict[str, int] = {
                "open": 0,
                "passed_filters": 0,
                "researched": 0,
                "llm_evaluated": 0,
                "had_edge": 0,
                "traded": 0,
            }
            skips: dict[str, int] = {}
            error_msg: str | None = None

            def _bump_skip(code: str) -> None:
                skips[code] = skips.get(code, 0) + 1

            try:
                markets = await self.adapter.discover_markets(limit=100)
                self._last_markets = list(markets)
                for m in markets:
                    self._market_cache[m.market_id] = m
                steps["open"] = len(markets)

                passed_candidates: list[tuple[MarketCandidate, list[dict[str, Any]]]] = []
                for market in markets:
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

                # Prioritize highest 24h volume / liquidity candidates up to max_markets_per_scan
                passed_candidates.sort(
                    key=lambda item: (item[0].volume_24h_usd, item[0].liquidity_usd),
                    reverse=True,
                )
                selected = passed_candidates[: self.settings.max_markets_per_scan]

                open_market_ids = {str(p["market_id"]) for p in open_positions}

                for market, filter_checks in selected:
                    yes_book = await self.adapter.get_orderbook(market.yes_token_id)
                    no_book = await self.adapter.get_orderbook(market.no_token_id)

                    research = await self.researcher.gather(market.question)
                    steps["researched"] += 1

                    last_decision = await self._get_latest_market_decision(market.market_id)
                    has_open = market.market_id in open_market_ids
                    gate = evaluate_pre_llm_trigger_gate(
                        market,
                        research.news_hash,
                        last_decision=last_decision,
                        settings=self.settings,
                        orderbook=yes_book,
                        has_open_position=has_open,
                        now=ts_now,
                    )
                    if not gate.should_call_llm:
                        _bump_skip(gate.skip_code or "no_material_change")
                        continue

                    try:
                        forecast = await self.llm_router.forecast(
                            market,
                            research,
                            is_open_position=has_open,
                            orderbook=yes_book,
                        )
                    except LLMQuotaExceededError:
                        _bump_skip("llm_budget_exhausted")
                        continue
                    except LLMError as exc:
                        logger.warning("LLM forecast failed for %s: %s", market.market_id, exc)
                        _bump_skip("llm_error")
                        continue

                    steps["llm_evaluated"] += 1

                    # Refresh live exposure numbers before sizing
                    account = await self.db.get_account(self.mode)
                    cash_usd = float(account["cash_usd"])
                    mkt_exp = await self.db.get_market_exposure_usd(self.mode, market.market_id)
                    evt_exp = await self.db.get_event_exposure_usd(self.mode, market.event_id)
                    cat_exp = await self.db.get_category_exposure_usd(self.mode, market.category)
                    tot_exp = await self.db.get_total_exposure_usd(self.mode)
                    event_open_count = sum(
                        1
                        for p in open_positions
                        if market.event_id and str(p.get("event_id", "")) == market.event_id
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
                        total_exposure_usd=tot_exp,
                        daily_pnl_usd=daily_pnl,
                        now=ts_now,
                        prior_checks=filter_checks + gate.checks,
                    )

                    if evaluation.horizon_adjusted_edge >= self.settings.min_edge:
                        steps["had_edge"] += 1

                    decision = DecisionRecord(
                        mode=self.mode,
                        market_id=market.market_id,
                        event_id=market.event_id,
                        question=market.question,
                        market_price_yes=market.yes_price,
                        raw_ai_prob_yes=forecast.raw_probability_yes,
                        calibrated_ai_prob_yes=forecast.calibrated_probability_yes,
                        confidence=forecast.confidence,
                        net_edge=evaluation.sizing.net_edge,
                        kelly_stake_usd=evaluation.sizing.stake_usd,
                        recommended_action=evaluation.recommended_action,
                        skip_code=evaluation.skip_code,
                        rationale={
                            "why_bullets": [b.model_dump() for b in forecast.why_bullets],
                            "key_risks": forecast.key_risks,
                            "invalidation_triggers": forecast.invalidation_triggers,
                        },
                        sources=[s.model_dump() for s in research.snippets],
                        trace=evaluation.trace,
                        news_hash=research.news_hash,
                        provider_name=forecast.provider_name,
                        model_name=forecast.model_name,
                        prompt_tokens=forecast.prompt_tokens,
                        completion_tokens=forecast.completion_tokens,
                        estimated_cost_usd=forecast.estimated_cost_usd,
                        created_at=ts_now,
                    )
                    decision_id = await self.db.insert_ai_decision(decision)

                    if not evaluation.sizing.feasible or evaluation.sizing.side is None:
                        _bump_skip(evaluation.skip_code or "sizing_rejected")
                        continue

                    chosen_side = evaluation.sizing.side
                    token_id = (
                        market.yes_token_id if chosen_side == OutcomeSide.YES else market.no_token_id
                    )
                    pos_id_v2 = (
                        market.yes_position_id
                        if chosen_side == OutcomeSide.YES
                        else market.no_position_id
                    )
                    chosen_book = yes_book if chosen_side == OutcomeSide.YES else no_book

                    order = OrderRecord(
                        id=f"ord_{uuid.uuid4().hex[:12]}",
                        client_intent_id=f"intent_{uuid.uuid4().hex[:16]}",
                        decision_id=decision_id,
                        mode=self.mode,
                        market_id=market.market_id,
                        condition_id=market.condition_id,
                        token_id=token_id,
                        protocol_version=market.protocol_version,
                        settlement_route=market.settlement_route,
                        side=OrderSide.BUY,
                        outcome=chosen_side,
                        order_type="LIMIT" if evaluation.post_only else "FOK",
                        post_only=evaluation.post_only,
                        price=evaluation.order_price,
                        requested_size=evaluation.sizing.shares,
                        reserved_usd=evaluation.sizing.stake_usd,
                        status="pending",
                        reason=f"ai_directional_edge:{evaluation.sizing.net_edge:.4f}",
                        expires_at=ts_now + timedelta(seconds=self.settings.resting_order_ttl_seconds),
                        created_at=ts_now,
                        updated_at=ts_now,
                    )
                    await self.db.create_order(order)
                    exec_res = await self.adapter.place_order(order, orderbook=chosen_book)
                    await self.db.update_order_status(
                        order.id,
                        exec_res.status,
                        exchange_order_id=exec_res.exchange_order_id,
                        filled_size=exec_res.filled_size,
                        fee_usd=exec_res.fee_usd,
                        reason=exec_res.reason or order.reason,
                    )

                    if exec_res.accepted and exec_res.filled_size > 0.0:
                        fill_price = exec_res.avg_fill_price or evaluation.order_price
                        cost_basis = fill_price * exec_res.filled_size + exec_res.fee_usd
                        pos = PositionRecord(
                            id=f"pos_{uuid.uuid4().hex[:12]}",
                            mode=self.mode,
                            market_id=market.market_id,
                            condition_id=market.condition_id,
                            event_id=market.event_id,
                            event_title=market.event_title,
                            category=market.category,
                            market_slug=market.slug,
                            question=market.question,
                            outcome=chosen_side,
                            token_id=token_id,
                            position_id_v2=pos_id_v2,
                            protocol_version=market.protocol_version,
                            settlement_route=market.settlement_route,
                            strategy=StrategyKind.AI,
                            decision_id=decision_id,
                            status="open",
                            shares=exec_res.filled_size,
                            avg_entry_price=fill_price,
                            current_bid=chosen_book.best_bid or fill_price,
                            cost_basis_usd=round(cost_basis, 4),
                            fees_paid_usd=round(exec_res.fee_usd, 4),
                            entry_slippage_bps=exec_res.slippage_bps,
                            take_profit_price=min(0.99, fill_price * (1.0 + self.settings.take_profit_pct)),
                            stop_loss_price=max(0.01, fill_price * (1.0 - self.settings.stop_loss_pct)),
                            end_date=market.end_date,
                            resolution_status=market.resolution_status,
                            marked_at=ts_now,
                            opened_at=ts_now,
                        )
                        await self.db.upsert_position(pos)
                        new_cash = max(0.0, cash_usd - cost_basis)
                        await self.db.update_account_balances(self.mode, cash_usd=round(new_cash, 4))
                        open_positions.append(pos.model_dump())
                        open_market_ids.add(market.market_id)
                        steps["traded"] += 1
                    elif exec_res.accepted and exec_res.status in ("open", "resting"):
                        steps["traded"] += 1
                    else:
                        _bump_skip("order_rejected")
            except Exception as exc:
                error_msg = str(exc)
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

            return {"scan_id": scan_id, "trigger": trigger, "steps": steps, "skips": skips, "error": error_msg}

    # -----------------------------------------------------------------------
    # Loop 2: Guardian (Bid Mark-to-Market, Exits, Stale Orders & Binary Arb)
    # -----------------------------------------------------------------------

    async def _guardian_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                await self.run_guardian_once()
            except Exception:
                logger.exception("Unhandled error in guardian_loop")
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(
                    self._stop_event.wait(),
                    timeout=self.settings.guardian_interval_seconds,
                )

    async def run_guardian_once(self, *, now: datetime | None = None) -> dict[str, Any]:
        """Mark open positions to best_bid, retry halt cancels, sweep stale orders, run exits & arb."""
        if not self._state_loaded:
            await self.load_state()
        ts_now = now or datetime.now(UTC)
        self.loop_heartbeats["guardian"] = time.time()

        summary: dict[str, Any] = {
            "retried_cancels": 0,
            "marked_positions": 0,
            "stale_cancelled": 0,
            "exits_executed": 0,
            "arbs_executed": 0,
        }

        # Always retry any orders that failed to cancel during halt()
        if self._pending_cancel_retry:
            for oid, order in list(self._pending_cancel_retry.items()):
                ok, _reason = await self.adapter.cancel_order(
                    oid,
                    order.get("exchange_order_id"),
                )
                if ok:
                    await self.db.update_order_status(oid, "cancelled", reason="halt_retry")
                    self._pending_cancel_retry.pop(oid, None)
                    summary["retried_cancels"] += 1

        if self.state == EngineStateName.STOPPED:
            if summary["retried_cancels"] > 0:
                self._emit("orders", "engine", "log")
            return summary

        # 1. Sweep stale resting post_only orders
        open_orders = await self.db.list_orders(
            self.mode,
            statuses=("pending", "open", "resting", "partially_filled"),
            limit=200,
        )
        stale_orders = find_stale_resting_orders(open_orders, self.settings, now=ts_now)
        for stale in stale_orders:
            ok, _reason = await self.adapter.cancel_order(
                str(stale["id"]),
                stale.get("exchange_order_id"),
            )
            if ok:
                await self.db.update_order_status(
                    str(stale["id"]),
                    "cancelled",
                    reason="stale_post_only_ttl",
                )
                summary["stale_cancelled"] += 1

        # 2. Mark open positions to best_bid & evaluate automatic exits
        open_positions = await self.db.list_positions(self.mode, status="open")
        pair_counts: dict[str, int] = {}
        for p in open_positions:
            pid = p.get("pair_id")
            if pid:
                pair_counts[str(pid)] = pair_counts.get(str(pid), 0) + 1

        for pos in open_positions:
            book = await self.adapter.get_orderbook(str(pos["token_id"]))
            if book.best_bid is not None:
                pos["current_bid"] = book.best_bid
                pos["marked_at"] = ts_now.isoformat()
                await self.db.upsert_position(pos)
                summary["marked_positions"] += 1

            market = self._market_cache.get(str(pos["market_id"]))
            fee_schedule = market.fee_schedule if market is not None else FeeScheduleModel()
            pair_id = pos.get("pair_id")
            has_matched_pair = bool(pair_id and pair_counts.get(str(pair_id), 0) >= 2)

            signal = evaluate_position_exit(
                pos,
                book,
                fee_schedule,
                self.settings,
                has_matched_pair=has_matched_pair,
            )
            if signal.should_exit:
                closed = await self._execute_position_close(
                    pos,
                    book=book,
                    reason=f"auto_{signal.trigger}: {signal.reason}",
                    actor="guardian",
                    now=ts_now,
                )
                if closed:
                    summary["exits_executed"] += 1

        # 3. Optional single-condition binary arbitrage (ONLY in RUNNING state)
        if self.state == EngineStateName.RUNNING and self.settings.enable_live_arb and self._last_markets:
            account = await self.db.get_account(self.mode)
            cash_usd = float(account["cash_usd"])
            for market in self._last_markets[: self.settings.max_markets_per_scan]:
                if cash_usd < market.min_order_size:
                    break
                yes_book = await self.adapter.get_orderbook(market.yes_token_id)
                no_book = await self.adapter.get_orderbook(market.no_token_id)
                arb = quote_binary_arbitrage(
                    market,
                    yes_book,
                    no_book,
                    self.settings,
                    max_notional_usd=min(cash_usd, self.settings.max_trade_usd),
                )
                if not arb.feasible:
                    continue
                executed = await self._execute_arb_pair(market, arb, yes_book, no_book, ts_now)
                if executed:
                    summary["arbs_executed"] += 1
                    account = await self.db.get_account(self.mode)
                    cash_usd = float(account["cash_usd"])

        if any(summary.values()):
            self._emit("positions", "orders", "account", "exposure", "inbox", "log")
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
        ts_now = now or datetime.now(UTC)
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
        await self.db.create_order(order)
        res = await self.adapter.place_order(order, orderbook=ob)
        await self.db.update_order_status(
            order.id,
            res.status,
            exchange_order_id=res.exchange_order_id,
            filled_size=res.filled_size,
            fee_usd=res.fee_usd,
            reason=res.reason or reason,
        )
        if not res.accepted or res.filled_size <= 0.0:
            return None

        fill_price = res.avg_fill_price or bid
        proceeds = max(0.0, fill_price * res.filled_size - res.fee_usd)
        cost_basis = float(pos["cost_basis_usd"])
        realized_pnl = proceeds - cost_basis

        pos["status"] = "closed"
        pos["current_bid"] = fill_price
        pos["realized_pnl_usd"] = round(realized_pnl, 4)
        pos["fees_paid_usd"] = round(float(pos.get("fees_paid_usd", 0.0)) + res.fee_usd, 4)
        pos["closed_at"] = ts_now.isoformat()
        pos["marked_at"] = ts_now.isoformat()
        await self.db.upsert_position(pos)

        account = await self.db.get_account(self.mode)
        await self.db.update_account_balances(
            self.mode,
            cash_usd=round(float(account["cash_usd"]) + proceeds, 4),
        )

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
            data={"position_id": pos["id"], "proceeds_usd": proceeds, "realized_pnl_usd": realized_pnl},
        )
        self._emit("positions", "orders", "account", "exposure", "log")
        return pos

    async def _execute_arb_pair(
        self,
        market: MarketCandidate,
        arb: Any,
        yes_book: OrderBookSnapshot,
        no_book: OrderBookSnapshot,
        ts_now: datetime,
    ) -> bool:
        pair_id = f"pair_{uuid.uuid4().hex[:12]}"
        yes_order = OrderRecord(
            id=f"ord_{uuid.uuid4().hex[:12]}",
            client_intent_id=f"arb_yes_{uuid.uuid4().hex[:12]}",
            pair_id=pair_id,
            mode=self.mode,
            market_id=market.market_id,
            condition_id=market.condition_id,
            token_id=market.yes_token_id,
            protocol_version=market.protocol_version,
            settlement_route=market.settlement_route,
            side=OrderSide.BUY,
            outcome=OutcomeSide.YES,
            order_type="FOK",
            post_only=False,
            price=arb.yes_quote.worst_price,
            requested_size=arb.target_shares,
            reserved_usd=arb.yes_quote.notional_usd + arb.yes_quote.fee_usd,
            status="pending",
            reason="binary_arb_yes",
            created_at=ts_now,
            updated_at=ts_now,
        )
        no_order = OrderRecord(
            id=f"ord_{uuid.uuid4().hex[:12]}",
            client_intent_id=f"arb_no_{uuid.uuid4().hex[:12]}",
            pair_id=pair_id,
            mode=self.mode,
            market_id=market.market_id,
            condition_id=market.condition_id,
            token_id=market.no_token_id,
            protocol_version=market.protocol_version,
            settlement_route=market.settlement_route,
            side=OrderSide.BUY,
            outcome=OutcomeSide.NO,
            order_type="FOK",
            post_only=False,
            price=arb.no_quote.worst_price,
            requested_size=arb.target_shares,
            reserved_usd=arb.no_quote.notional_usd + arb.no_quote.fee_usd,
            status="pending",
            reason="binary_arb_no",
            created_at=ts_now,
            updated_at=ts_now,
        )
        await self.db.create_order(yes_order)
        await self.db.create_order(no_order)

        yes_res, no_res = await asyncio.gather(
            self.adapter.place_order(yes_order, orderbook=yes_book),
            self.adapter.place_order(no_order, orderbook=no_book),
        )
        await self.db.update_order_status(
            yes_order.id,
            yes_res.status,
            exchange_order_id=yes_res.exchange_order_id,
            filled_size=yes_res.filled_size,
            fee_usd=yes_res.fee_usd,
        )
        await self.db.update_order_status(
            no_order.id,
            no_res.status,
            exchange_order_id=no_res.exchange_order_id,
            filled_size=no_res.filled_size,
            fee_usd=no_res.fee_usd,
        )

        yes_filled = yes_res.accepted and yes_res.filled_size > 0
        no_filled = no_res.accepted and no_res.filled_size > 0
        if yes_filled and no_filled:
            account = await self.db.get_account(self.mode)
            total_cost = 0.0
            for outcome, res, token_id, pos_v2, book in (
                (OutcomeSide.YES, yes_res, market.yes_token_id, market.yes_position_id, yes_book),
                (OutcomeSide.NO, no_res, market.no_token_id, market.no_position_id, no_book),
            ):
                fill_price = res.avg_fill_price or (book.best_ask or 0.5)
                cost = fill_price * res.filled_size + res.fee_usd
                total_cost += cost
                await self.db.upsert_position(
                    PositionRecord(
                        id=f"pos_{uuid.uuid4().hex[:12]}",
                        mode=self.mode,
                        market_id=market.market_id,
                        condition_id=market.condition_id,
                        event_id=market.event_id,
                        event_title=market.event_title,
                        category=market.category,
                        market_slug=market.slug,
                        question=market.question,
                        outcome=outcome,
                        token_id=token_id,
                        position_id_v2=pos_v2,
                        protocol_version=market.protocol_version,
                        settlement_route=market.settlement_route,
                        strategy=StrategyKind.ARB,
                        pair_id=pair_id,
                        status="open",
                        shares=res.filled_size,
                        avg_entry_price=fill_price,
                        current_bid=book.best_bid or fill_price,
                        cost_basis_usd=round(cost, 4),
                        fees_paid_usd=round(res.fee_usd, 4),
                        end_date=market.end_date,
                        marked_at=ts_now,
                        opened_at=ts_now,
                    )
                )
            await self.db.update_account_balances(
                self.mode,
                cash_usd=round(max(0.0, float(account["cash_usd"]) - total_cost), 4),
            )
            return True

        # Unmatched single-leg arb fill: quarantine market & alert operator
        if yes_filled ^ no_filled:
            await self.db.block_market(
                market.market_id,
                self.mode,
                blocked_until=ts_now + timedelta(hours=6),
                reason="unmatched_arb_leg_quarantine",
            )
            await self._raise_action_request(
                kind=ActionRequestKind.UNMATCHED_ARB_LEG,
                title=f"Unmatched arbitrage leg on {market.question[:60]}",
                payload={
                    "pair_id": pair_id,
                    "market_id": market.market_id,
                    "yes_filled": yes_res.filled_size,
                    "no_filled": no_res.filled_size,
                },
            )
        return False

    # -----------------------------------------------------------------------
    # Loop 3: Wallet Sync, Equity Curve, Redemptions & Profit Prompts
    # -----------------------------------------------------------------------

    async def _wallet_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                await self.run_wallet_sync_once()
            except Exception:
                logger.exception("Unhandled error in wallet_loop")
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(
                    self._stop_event.wait(),
                    timeout=self.settings.wallet_sync_interval_seconds,
                )

    async def run_wallet_sync_once(self, *, now: datetime | None = None) -> dict[str, Any]:
        """Sync 4 wallet balances, snapshot equity, check gas, auto-redeem, and prompt profits."""
        if not self._state_loaded:
            await self.load_state()
        ts_now = now or datetime.now(UTC)
        self.loop_heartbeats["wallet"] = time.time()

        balances = await self.adapter.get_wallet_balances()
        self.latest_balances = balances

        if self.mode == TradingMode.LIVE:
            await self.db.update_account_balances(self.mode, cash_usd=round(balances.pusd, 4))

        account = await self.db.get_account(self.mode)
        open_positions = await self.db.list_positions(self.mode, status="open")
        closed_positions = await self.db.list_positions(self.mode, status="closed")

        redeemed_count = 0
        if self.state != EngineStateName.STOPPED and self.settings.auto_redeem_positions:
            for pos in list(open_positions):
                end_dt = _parse_dt(pos.get("end_date"))
                if end_dt is not None and ts_now < end_dt:
                    continue
                resolution = await self.adapter.check_market_resolution(
                    str(pos["condition_id"]),
                    SettlementRoute(pos.get("settlement_route", "v1_standard")),
                )
                if resolution and resolution.get("finalized"):
                    res = await self.adapter.redeem_position(pos)
                    if res.redeemed:
                        pnl = res.payout_usd - float(pos["cost_basis_usd"])
                        pos["status"] = "closed"
                        pos["resolution_status"] = "resolved"
                        pos["realized_pnl_usd"] = round(pnl, 4)
                        pos["closed_at"] = ts_now.isoformat()
                        await self.db.upsert_position(pos)
                        account = await self.db.get_account(self.mode)
                        await self.db.update_account_balances(
                            self.mode,
                            cash_usd=round(float(account["cash_usd"]) + res.payout_usd, 4),
                        )
                        redeemed_count += 1

        # Recompute equity snapshot
        account = await self.db.get_account(self.mode)
        open_positions = await self.db.list_positions(self.mode, status="open")
        closed_positions = await self.db.list_positions(self.mode, status="closed")

        cash_usd = float(account["cash_usd"])
        positions_usd = sum(float(p["shares"]) * float(p["current_bid"]) for p in open_positions)
        total_equity = cash_usd + positions_usd
        unrealized = sum(
            float(p["shares"]) * float(p["current_bid"]) - float(p["cost_basis_usd"])
            for p in open_positions
        )
        realized = sum(float(p["realized_pnl_usd"]) for p in closed_positions)
        daily_pnl = await self._compute_daily_pnl_usd()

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
            if self.mode == TradingMode.LIVE and balances.pol < self.settings.min_pol_gas:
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
            available_profit = cash_usd - baseline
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
        }

    # -----------------------------------------------------------------------
    # Manual Operator Actions (Allowed in EVERY state, including STOPPED)
    # -----------------------------------------------------------------------

    async def manual_close_position(
        self,
        position_id: str,
        *,
        min_price: float | None = None,
        block_reentry: bool = True,
        actor: str = "operator",
    ) -> dict[str, Any]:
        """Close an open position manually regardless of engine state."""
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
            now_iso = datetime.now(UTC).isoformat()
            total_cost = float(yes_leg["cost_basis_usd"]) + float(no_leg["cost_basis_usd"])
            pnl_each = (result.proceeds_usd - total_cost) / 2.0
            for leg in (yes_leg, no_leg):
                leg["status"] = "closed"
                leg["realized_pnl_usd"] = round(pnl_each, 4)
                leg["closed_at"] = now_iso
                await self.db.upsert_position(leg)
            account = await self.db.get_account(self.mode)
            await self.db.update_account_balances(
                self.mode,
                cash_usd=round(float(account["cash_usd"]) + result.proceeds_usd, 4),
            )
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
            await self.db.update_order_status(order_id, "cancelled", reason=f"cancelled_by_{actor}")
            self._pending_cancel_retry.pop(order_id, None)
            await self.db.log_event("INFO", "orders", f"Cancelled order {order_id}", actor=actor)
            self._emit("orders", "log")
        else:
            await self.db.log_event(
                "WARNING",
                "orders",
                f"Failed to cancel order {order_id}: {reason}",
                actor=actor,
            )
        return ok
