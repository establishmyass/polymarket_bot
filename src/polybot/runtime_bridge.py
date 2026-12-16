"""End-to-end runtime bridge wiring Polymarket adapters, BotEngine, LLM, Research, Notify & Web."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import time
from collections.abc import Callable, Sequence
from decimal import Decimal
from typing import Any

import httpx
from polymarket import AsyncPublicClient

from polybot.config import Settings
from polybot.db import Database
from polybot.llm.router import FallbackLLMRouter
from polybot.models import (
    ActionRequestRecord,
    ComponentHealth,
    EngineStateName,
    FeeScheduleModel,
    MarketCandidate,
    OrderBookSnapshot,
    OrderRecord,
    TradingMode,
    WalletBalances,
)
from polybot.notify.telegram import TelegramBotClient
from polybot.notify.webhook import WebhookNotifier
from polybot.polymarket.book import decimal, fee_usd, is_fresh, quantize_price
from polybot.polymarket.client import PolymarketAdapter
from polybot.polymarket.discovery import asset_id
from polybot.polymarket.execution import ACTIVE
from polybot.polymarket.live import LivePolymarketAdapter
from polybot.polymarket.paper import PaperPolymarketAdapter
from polybot.research.aggregator import ResearchAggregator
from polybot.runtime_settings import RESEARCH_FIELDS, TELEGRAM_FIELDS
from polybot.strategy.engine import (
    BotEngine,
    CancelAllResult,
    MergeResult,
    OrderExecutionResult,
    RedeemResult,
    WithdrawalExecutionResult,
    _parse_dt,
)
from polybot.strategy.health import HealthDiagnostics, live_configuration_issues
from polybot.web.api import NotSent, Runtime, Trader, TradeRefused

logger = logging.getLogger(__name__)


def _health_state_from_component(comp: ComponentHealth) -> str:
    status = comp.status.lower()
    if status in ("ok", "ready", "paper", "idle", "info"):
        return "ok"
    if status in ("off", "unconfigured", "no_data"):
        return "off"
    if status in ("unverified", "unknown"):
        return "unknown"
    if status in ("degraded", "warn", "stale"):
        return "warn"
    return "fail" if not comp.ok else "ok"


class PolymarketEngineAdapter:
    """Adapts Stage 2A ``PolymarketAdapter`` to Stage 2B ``BotEngine``'s ``TradingAdapterProtocol``.

    Guarantees:
    - Paper mode NEVER instantiates ``AsyncSecureClient``, deploys wallets, signs, broadcasts,
      or sends CLOB heartbeats.
    - Paper fills walk the normalized L2 orderbook in ``Decimal`` with exact non-linear
      ``FeeScheduleModel`` fees under a single ledger transaction.
    - Live mode delegates execution, bounded approvals, reconciliation, heartbeats, and
      single-sender ``WalletChain`` custody to ``LivePolymarketAdapter``.
    """

    def __init__(
        self,
        raw: PolymarketAdapter,
        *,
        settings: Settings,
        db: Database,
    ) -> None:
        self.raw = raw
        self.settings = settings
        self.db = db
        self._markets_by_id: dict[str, MarketCandidate] = {}

    @property
    def mode(self) -> TradingMode:
        return self.raw.mode

    async def connect(self) -> None:
        await self.raw.connect()

    async def close(self) -> dict[str, list[str]]:
        return await self.raw.close()

    async def discover_markets(self, *, limit: int = 100) -> list[MarketCandidate]:
        markets = await self.raw.discover_markets(limit=limit)
        for m in markets:
            self._markets_by_id[m.market_id] = m
        return markets

    async def get_orderbook(self, token_id: str) -> OrderBookSnapshot:
        book = await self.raw.get_order_book(token_id)
        if not is_fresh(book, self.settings.max_book_age_ms):
            raise TradeRefused("The exchange book is stale. Wait for a fresh quote.")
        return book

    async def market_fee_schedule(self, market_id: str) -> FeeScheduleModel:
        market = await self._resolve_market(market_id)
        if market is None:
            raise TradeRefused("The market's fee schedule is unavailable.")
        return market.fee_schedule

    async def _resolve_market(self, market_id: str) -> MarketCandidate | None:
        cached = self._markets_by_id.get(market_id)
        if cached is not None:
            return cached
        try:
            fetched = await self.raw.get_market(market_id)
        except Exception:
            return None
        self._markets_by_id[fetched.market_id] = fetched
        return fetched

    async def place_order(
        self,
        order: OrderRecord,
        *,
        orderbook: OrderBookSnapshot | None = None,
    ) -> OrderExecutionResult:
        market = await self._resolve_market(order.market_id)
        if (
            order.mode != self.mode
            or order.pair_id
            or market is None
            or order.condition_id != market.condition_id
            or order.protocol_version != market.protocol_version
            or order.settlement_route != market.settlement_route
            or order.token_id != asset_id(market, order.outcome)
        ):
            raise ValueError("Order identity changed or requires paired execution")
        qty = decimal(order.requested_size)
        if order.side == "BUY":
            limit = quantize_price(order.price, market.tick_size, order.side)
            # Reserve the worst executable spend, including fees, even on a multi-level walk.
            unit = limit + fee_usd(
                1, min(limit, Decimal("0.5")), market.fee_schedule, post_only=order.post_only
            )
            qty = min(qty, decimal(order.reserved_usd) / unit)
        placed = await self.raw.place_order(
            market,
            order.outcome,
            order.side,
            qty,
            order.price,
            post_only=order.post_only,
            order_type=order.order_type,
            client_intent_id=order.client_intent_id,
            position_id=order.position_id,
            decision_id=order.decision_id,
        )
        return OrderExecutionResult(
            accepted=placed.status in ("filled", "open", "partial"),
            status=placed.status,
            exchange_order_id=placed.exchange_order_id,
            filled_size=placed.filled_size,
            fee_usd=placed.fee_usd,
            reason=placed.reason,
        )

    async def execute_pair(self, market: MarketCandidate, shares: float, gas: float) -> bool:
        orders = await self.raw.execute_pair(market, shares, gas_reserve_usd=gas)
        return all(o.status == "filled" for o in orders)

    async def reconcile_resting(self) -> None:
        if self.mode == TradingMode.PAPER:
            await self.raw.reconcile()

    async def cancel_order(
        self,
        order_id: str,
        exchange_order_id: str | None = None,
    ) -> tuple[bool, str]:
        try:
            ok = await self.raw.cancel_order(order_id)
            return (True, "") if ok else (False, "exchange_cancel_rejected")
        except Exception as exc:
            return False, type(exc).__name__

    async def cancel_all_open_orders(
        self,
        open_orders: Sequence[dict[str, Any]],
    ) -> CancelAllResult:
        ids = {str(o["id"]) for o in open_orders if o["mode"] == self.mode}
        report = await self.raw.cancel_owned_orders(order_ids=ids)
        # CLOB reports exchange hashes. The engine retries using local order IDs.
        local = {o["exchange_order_id"]: o["id"] for o in open_orders if o["exchange_order_id"]}
        return CancelAllResult(
            cancelled=[local.get(oid, oid) for oid in report["cancelled"]],
            not_cancelled=[
                {"id": local.get(oid, oid), "reason": "exchange_cancel_failed"}
                for oid in report["not_cancelled"]
            ],
        )

    async def get_wallet_balances(self) -> WalletBalances:
        if isinstance(self.raw, PaperPolymarketAdapter):
            account = await self.db.get_account(self.mode)
            return WalletBalances(
                wallet_address=self.settings.polymarket_funder_address or "paper",
                wallet_type=self.settings.polymarket_wallet_type,
                pusd=float(account["cash_usd"]),
                usdce=0.0,
                usdc_native=0.0,
                pol=0.0,
            )
        return await self.raw.get_balances()

    async def redeem_position(self, position: dict[str, Any]) -> RedeemResult:
        try:
            market = await self.raw.get_market(str(position["market_id"]))
            if (
                market.condition_id != position["condition_id"]
                or market.settlement_route != position["settlement_route"]
                or market.resolution_status not in ("resolved", "settled")
            ):
                return RedeemResult(redeemed=False, reason="unverified_resolution")
            old = await self.db.get_position(position["id"])
            if not old or old["status"] != "open":
                return RedeemResult(redeemed=False, reason="already_settled")
            payout = await self.raw.redeem_positions(market)
            return RedeemResult(redeemed=True, payout_usd=float(payout))
        except Exception as exc:
            return RedeemResult(redeemed=False, reason=type(exc).__name__)

    async def merge_pair(
        self,
        yes_position: dict[str, Any],
        no_position: dict[str, Any],
    ) -> MergeResult:
        pairs = min(float(yes_position["shares"]), float(no_position["shares"]))
        if pairs <= 0.0:
            return MergeResult(merged=False, reason="no_matched_shares")
        if (
            not yes_position.get("pair_id")
            or any(yes_position[k] != no_position[k] for k in (
                "market_id", "condition_id", "protocol_version", "settlement_route", "pair_id", "mode"
            ))
            or yes_position["mode"] != self.mode
        ):
            return MergeResult(merged=False, reason="pair_identity_mismatch")
        market = await self._resolve_market(str(yes_position["market_id"]))
        if market is None:
            return MergeResult(merged=False, reason="market_not_found")
        try:
            proceeds = await self.raw.merge_positions(
                market,
                shares=pairs,
                pair_id=yes_position.get("pair_id"),
            )
            return MergeResult(
                merged=proceeds > 0,
                merged_shares=pairs,
                proceeds_usd=float(proceeds),
                reason="onchain_merge",
            )
        except Exception as exc:
            return MergeResult(merged=False, reason=type(exc).__name__)

    async def execute_withdrawal(
        self,
        withdrawal: dict[str, Any],
    ) -> WithdrawalExecutionResult:
        if withdrawal["mode"] != self.mode or withdrawal["status"] != "sending":
            raise NotSent("Withdrawal mode or status changed.")
        if self.mode == TradingMode.PAPER:
            return WithdrawalExecutionResult(status="confirmed")
        if not isinstance(self.raw, LivePolymarketAdapter):
            raise NotSent("Live wallet is not connected.")
        await self.raw.send_claimed_withdrawal(withdrawal["id"])
        row = await self.db.get_withdrawal(withdrawal["id"])
        return WithdrawalExecutionResult(
            status=row["status"], tx_hash=row["tx_hash"], nonce=row["nonce"]
        )


class BotTrader:
    """Implements ``web.api.Trader`` over the full BotEngine + Polymarket + AI + Notify stack."""

    def __init__(
        self,
        rt: Runtime,
        *,
        public_client: AsyncPublicClient | None = None,
        llm_http_client: httpx.AsyncClient | None = None,
        research_http_client: httpx.AsyncClient | None = None,
        telegram_http_client: httpx.AsyncClient | None = None,
        webhook_http_client: httpx.AsyncClient | None = None,
        health_http_client: httpx.AsyncClient | None = None,
        auto_start_loops: bool = True,
    ) -> None:
        self.rt = rt
        self._public_client = public_client
        self._auto_start_loops = auto_start_loops
        self._manual_scan_task: asyncio.Task[Any] | None = None

        self._llm_http = llm_http_client
        self._research_http = research_http_client
        self._telegram_http = telegram_http_client
        self._webhook_http = webhook_http_client
        self.llm_router = FallbackLLMRouter.from_settings(
            rt.settings,
            db=rt.db,
            http_client=llm_http_client,
        )
        self.researcher = ResearchAggregator.from_settings(
            rt.settings,
            http_client=research_http_client,
        )
        self.inbox = rt.inbox
        self.webhook = WebhookNotifier.from_settings(
            rt.settings,
            http_client=webhook_http_client,
        )
        self.health_diag = HealthDiagnostics(
            rt.settings,
            db=rt.db,
            llm_router=self.llm_router,
            researcher=self.researcher,
            http_client=health_http_client,
        )
        self.adapter = self._build_adapter(rt.settings.trading_mode)
        self.engine = self._new_engine()
        self.telegram = TelegramBotClient(
            settings=rt.settings,
            db=rt.db,
            engine=self.engine,
            inbox=self.inbox,
            http_client=telegram_http_client,
        )

    def _new_engine(self) -> BotEngine:
        return BotEngine(
            settings=self.rt.settings, db=self.rt.db, adapter=self.adapter,
            llm_router=self.llm_router, researcher=self.researcher, hub=self.rt.hub,
            inbox=self.inbox, alert_callback=self._dispatch_alert,
        )

    def _build_adapter(self, mode: TradingMode) -> PolymarketEngineAdapter:
        if mode == TradingMode.LIVE:
            raw: PolymarketAdapter = LivePolymarketAdapter(
                self.rt.settings,
                self.rt.db,
                public_client=self._public_client,
                verified_eoa=self.rt.settings.polymarket_verified_eoa.strip() or None,
                allow_approvals=self.rt.settings.polymarket_allow_approvals,
                allow_operator_approvals=self.rt.settings.polymarket_allow_operator_approvals,
                enable_heartbeat=self.rt.settings.polymarket_enable_heartbeat,
            )
        else:
            raw = PaperPolymarketAdapter(
                self.rt.settings,
                self.rt.db,
                public_client=self._public_client,
            )
        return PolymarketEngineAdapter(raw, settings=self.rt.settings, db=self.rt.db)

    async def _dispatch_alert(self, req: ActionRequestRecord) -> None:
        if self.telegram.is_configured:
            with contextlib.suppress(Exception):
                await self.telegram.send_action_request_alert(req)
        if self.webhook.is_configured:
            with contextlib.suppress(Exception):
                await self.webhook.send_event(
                    "action_request",
                    {
                        "id": req.id,
                        "mode": req.mode.value,
                        "kind": req.kind.value,
                        "title": req.title,
                        "amount_usd": req.amount_usd,
                    },
                )

    async def start(self) -> None:
        await self.engine.load_state()
        await self.adapter.connect()
        if self._auto_start_loops:
            await self.engine.start()
        if self.telegram.is_configured:
            await self.telegram.start_polling()
        self.rt.changed("engine", "health", "wallet")

    async def _cancel_scan(self) -> None:
        if self._manual_scan_task is not None and not self._manual_scan_task.done():
            self._manual_scan_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._manual_scan_task
        self._manual_scan_task = None

    async def stop(self) -> None:
        await self._cancel_scan()
        await self.telegram.aclose()
        await self.engine.shutdown()
        await self.adapter.close()
        await self.llm_router.aclose()
        await self.researcher.aclose()
        await self.webhook.aclose()
        await self.health_diag.aclose()

    async def telemetry(self) -> dict[str, Any]:
        return {
            "next_scan_at": self.engine.next_scan_at.timestamp() if self.engine.next_scan_at else None,
            "scan_running": self.engine._scan_lock.locked()
            or (self._manual_scan_task is not None and not self._manual_scan_task.done()),
            "heartbeats": dict(self.engine.loop_heartbeats),
        }

    async def health(self) -> list[dict[str, Any]]:
        s = self.rt.settings
        loop_comp = self.health_diag.check_loops(self.engine.loop_heartbeats)
        db_comp = await self.health_diag.check_database()
        llm_comp = await self.health_diag.check_llm_status()
        res_comp = self.health_diag.check_research_status()

        engine_state = self.engine.state.value
        if engine_state == "stopped":
            eng_row_state = "fail"
            eng_detail = self.engine.reason or "Trading is stopped"
        elif engine_state == "paused":
            eng_row_state = "warn"
            eng_detail = self.engine.reason or "New trades paused; exits active"
        elif isinstance(self.adapter.raw, LivePolymarketAdapter) and self.adapter.raw.issues:
            eng_row_state = "fail"
            eng_detail = "Live entries blocked. " + ", ".join(sorted(self.adapter.raw.issues))
        elif not loop_comp.ok:
            eng_row_state = "warn"
            eng_detail = loop_comp.detail
        else:
            eng_row_state = "ok"
            eng_detail = f"Running in {self.engine.mode.value} mode ({loop_comp.detail})"

        def probe_row(pid: str, label: str, fallback_detail: str, fallback_state: str = "unknown") -> dict[str, Any]:
            if pid in self.rt.probes:
                return self.rt.probes[pid]
            return {
                "id": pid,
                "name": label,
                "state": fallback_state,
                "detail": fallback_detail,
                "ms": None,
                "at": None,
                "testable": True,
            }

        telegram_on = self.telegram.is_configured
        return [
            {
                "id": "engine",
                "name": "Trading engine",
                "state": eng_row_state,
                "detail": eng_detail,
                "ms": None,
                "at": time.time(),
                "testable": False,
            },
            probe_row(
                "database",
                "Database",
                db_comp.detail,
                _health_state_from_component(db_comp),
            ),
            probe_row("polygon_rpc", "Polygon RPC", "Not checked yet"),
            probe_row("polymarket", "Polymarket", "Not checked yet"),
            probe_row("geoblock", "Region check", "Not checked yet"),
            {
                "id": "ai",
                "name": "Main AI",
                "state": _health_state_from_component(llm_comp),
                "detail": llm_comp.detail,
                "ms": llm_comp.metadata.get("last_latency_ms") or None,
                "at": time.time() if llm_comp.metadata.get("last_call_at") else None,
                "testable": False,
            },
            {
                "id": "news",
                "name": "News",
                "state": _health_state_from_component(res_comp),
                "detail": res_comp.detail,
                "ms": None,
                "at": self.researcher.last_fetched_at.timestamp() if self.researcher.last_fetched_at else None,
                "testable": False,
            },
            {
                "id": "telegram",
                "name": "Telegram",
                "state": "ok" if telegram_on else "off",
                "detail": f"Configured for chat {s.telegram_chat_id}" if telegram_on else "Not set up",
                "ms": None,
                "at": None,
                "testable": False,
            },
        ]

    async def test_connection(self, name: str) -> dict[str, Any]:
        t0 = time.monotonic()
        comp = await self.health_diag.test_connection(name)
        return {
            "id": comp.name,
            "name": comp.name.replace("_", " ").title(),
            "state": _health_state_from_component(comp),
            "detail": comp.detail,
            "ms": round((time.monotonic() - t0) * 1000),
            "at": time.time(),
            "testable": True,
        }

    async def go_live_checks(self) -> list[dict[str, Any]]:
        raw = self.adapter.raw
        if isinstance(raw, LivePolymarketAdapter):
            balances = self.engine.latest_balances
            eligible = bool(
                balances
                and raw.eligibility_verified
                and not (raw.issues - {"engine_not_running", "approvals_incomplete"})
            )
            report = await self.health_diag.evaluate_go_live_checklist(
                balances=balances,
                approvals_complete=raw.buy_authorized,
                closed_only=False if eligible else None,
                geoblock_ok=eligible,
            )
            return report["checks"]

        # Never authenticate just to populate a paper dashboard. Live-only checks
        # run after password confirmation, before the mode is committed or loops start.
        issues = live_configuration_issues(self.rt.settings)
        region = self.rt.probes.get("geoblock") or {}
        checked = region.get("state") == "ok" and time.time() - (region.get("at") or 0) < 60
        report = await self.health_diag.evaluate_go_live_checklist()
        return [
            {
                "id": "wallet_configured",
                "label": "Live holder and key configured",
                "ok": not issues,
                "detail": ". ".join(issues)
                or (
                    "Funding, gas, approvals, account restrictions and reconciliation are checked "
                    "after password confirmation, before trading."
                ),
            },
            {
                "id": "region",
                "label": "Recent region check passed",
                "ok": checked,
                "detail": "" if checked else "Test the region connection before switching.",
            },
            next(c for c in report["checks"] if c["id"] == "ai_and_news"),
        ]

    async def wallet(self) -> dict[str, Any]:
        bal = self.engine.latest_balances
        if bal is None or self.rt.mode == "paper":
            bal = await self.adapter.get_wallet_balances()
            self.engine.latest_balances = bal
        raw = self.adapter.raw
        return {
            "address": bal.wallet_address if self.rt.mode == "live" else None,
            "eligibility_verified": isinstance(raw, LivePolymarketAdapter)
            and raw.eligibility_verified,
            "signer": bal.signer_address or None,
            "wallet_type": bal.wallet_type.value,
            "pusd": bal.pusd,
            "usdce": bal.usdce,
            "usdc": bal.usdc_native,
            "pol": bal.pol if self.rt.mode == "live" else None,
            "updated_at": bal.updated_at.timestamp(),
        }

    async def check_destination(self, address: str) -> list[dict[str, Any]]:
        if not isinstance(self.adapter.raw, LivePolymarketAdapter) or self.adapter.raw.wallet is None:
            return []
        try:
            eth = await self.adapter.raw.wallet._rpc()
            code = await eth.get_code(address)
            if code:
                return [{"ok": False, "text": "This address is a smart contract, not a plain wallet"}]
            return [{"ok": True, "text": "Destination is an externally owned wallet"}]
        except Exception:
            return [{"ok": False, "text": "Could not check whether destination is a contract"}]

    async def request_scan(self) -> bool:
        if self.engine._scan_lock.locked():
            return False
        if self._manual_scan_task is not None and not self._manual_scan_task.done():
            return False

        async def _run() -> None:
            try:
                await self.engine.run_scan_once(trigger="manual")
            except Exception:
                logger.exception("Manual scan failed")

        self._manual_scan_task = asyncio.create_task(_run(), name="polybot-manual-scan")
        return True

    async def cancel_orders(self, orders: list[dict[str, Any]]) -> list[dict[str, Any]]:
        if not orders:
            return []
        res = await self.adapter.cancel_all_open_orders(orders)
        return list(res.not_cancelled)

    async def quote_close(self, position: dict[str, Any]) -> dict[str, Any]:
        book = await self.adapter.get_orderbook(str(position["token_id"]))
        if book.best_bid is None:
            raise TradeRefused("No buyers on the order book right now.")
        shares = float(position["shares"])
        schedule = await self.adapter.market_fee_schedule(str(position["market_id"]))
        quote = book.walk_sell_vwap(shares, schedule)
        if not quote.feasible or quote.filled_shares <= 0:
            raise TradeRefused("Not enough bids on the order book to close the full position.")
        fee = round(quote.fee_usd, 4)
        proceeds = round(max(0.0, quote.notional_usd - quote.fee_usd), 4)
        profit = round(proceeds - float(position["cost_basis_usd"]), 4)
        return {
            "shares": shares,
            "price": round(quote.vwap_price, 4),
            "min_price": round(max(0.01, quote.worst_price * 0.99), 4),
            "fee": fee,
            "proceeds": proceeds,
            "profit": profit,
        }

    async def close_position(self, position: dict[str, Any], min_price: float) -> dict[str, Any]:
        try:
            closed = await self.engine.manual_close_position(
                str(position["id"]),
                min_price=min_price,
                block_reentry=False,
                actor="dashboard",
            )
        except (ValueError, RuntimeError, KeyError, PermissionError) as exc:
            raise TradeRefused(f"Operation could not settle ({type(exc).__name__}). Check the ledger.") from None
        pnl = closed["realized_pnl_usd"] - position["realized_pnl_usd"]
        proceeds = position["cost_basis_usd"] + pnl
        fee = closed["fees_paid_usd"] - position["fees_paid_usd"]
        return {
            "shares": position["shares"],
            "price": round((proceeds + fee) / position["shares"], 4),
            "proceeds": round(proceeds, 4),
        }

    async def merge_pair(self, legs: list[dict[str, Any]]) -> dict[str, Any]:
        if not legs:
            raise TradeRefused("No open pair legs provided.")
        try:
            res = await self.engine.manual_merge_pair(str(legs[0]["id"]), actor="dashboard")
        except (ValueError, KeyError) as exc:
            raise TradeRefused(f"Operation could not settle ({type(exc).__name__}). Check the ledger.") from None
        if not res.merged:
            raise TradeRefused(res.reason or "Could not merge pair.")
        return {"pairs": res.merged_shares, "proceeds": res.proceeds_usd}

    async def send_withdrawal(self, withdrawal: dict[str, Any]) -> dict[str, Any]:
        try:
            res = await self.adapter.execute_withdrawal(withdrawal)
        finally:
            self.engine.latest_balances = None
        if res.status == "failed":
            raise NotSent(res.error or "Withdrawal could not be sent.")
        return {"status": res.status, "tx_hash": res.tx_hash}

    async def engine_state_changed(self, state: dict[str, Any]) -> None:
        raw_state = str(state.get("state", EngineStateName.RUNNING.value)).lower()
        try:
            self.engine.state = EngineStateName(raw_state)
        except ValueError:
            self.engine.state = EngineStateName.STOPPED
        self.engine.reason = str(state.get("reason", "") or "")
        self.engine.resumes_at = _parse_dt(state.get("resumes_at"))

    async def settings_changed(self, changes: dict[str, Any]) -> None:
        settings = self.rt.settings
        retiring = []
        was_configured = self.llm_router.configured
        if changes.keys() & {"primary", "fallback", "llm_timeout_seconds", "oauth"}:
            retiring.append(self.llm_router)
            self.llm_router = FallbackLLMRouter.from_settings(
                settings, db=self.rt.db, http_client=self._llm_http,
            )
            self.engine.llm_router = self.health_diag.llm_router = self.llm_router
        if changes.keys() & RESEARCH_FIELDS:
            retiring.append(self.researcher)
            self.researcher = ResearchAggregator.from_settings(settings, http_client=self._research_http)
            self.engine.researcher = self.health_diag.researcher = self.researcher
        if "webhook_url" in changes:
            retiring.append(self.webhook)
            self.webhook = WebhookNotifier.from_settings(settings, http_client=self._webhook_http)
        if changes.keys() & TELEGRAM_FIELDS:
            await self.telegram.aclose()
            self.telegram = TelegramBotClient(
                settings=settings, db=self.rt.db, engine=self.engine, inbox=self.inbox,
                http_client=self._telegram_http,
            )
            await self.telegram.start_polling()
        self.engine.refresh_timers(changes, activated=not was_configured and self.llm_router.configured)
        for client in retiring:
            await client.aclose()
        self.rt.changed("engine", "health", "inbox")

    async def switch_mode(self, mode: str, *, actor: str) -> int:
        target = TradingMode(mode)
        previous = self.adapter.mode
        if target == previous:
            return 0
        if target == TradingMode.LIVE and not all(c["ok"] for c in await self.go_live_checks()):
            raise TradeRefused("The live readiness checks have not passed.")
        await self._cancel_scan()
        await self.telegram.stop_polling()
        await self.engine.shutdown()
        candidate = None
        try:
            if previous == TradingMode.LIVE:
                if await self.rt.db.list_orders(previous, statuses=ACTIVE, limit=1):
                    await self.adapter.raw.cancel_owned_orders()
                    await self.adapter.raw.reconcile()
                if await self.rt.db.list_orders(
                    previous, statuses=ACTIVE, limit=1
                ) or await self.rt.rows(
                    "SELECT id FROM withdrawals WHERE mode='live' AND status IN ('sending','sent')"
                ):
                    raise TradeRefused(
                        "Resolve outstanding live orders or transfers before switching."
                    )
            await self.adapter.close()
            self.rt.settings.trading_mode = target
            candidate = self._build_adapter(target)
            await candidate.connect()
            if target == TradingMode.LIVE:
                live = candidate.raw
                if not isinstance(live, LivePolymarketAdapter):
                    raise TradeRefused("The live adapter is unavailable.")
                balances = await live.get_balances()
                if (
                    live.issues - {"engine_not_running"}
                    or not live.buy_authorized
                    or not balances.eligibility_verified
                    or balances.pusd <= 0
                    or balances.pol < self.rt.settings.min_pol_gas
                ):
                    raise TradeRefused(
                        "Check live funding, gas, approvals and account reconciliation."
                    )
            closed = await self.rt.db.close_open_requests_for_mode_switch(
                previous, actor=actor, new_mode=target
            )
        except BaseException as exc:
            if candidate:
                await candidate.close()
            self.rt.settings.trading_mode = previous
            if self.adapter.raw._closing:
                self.adapter = self._build_adapter(previous)
                await self.adapter.connect()
            if not isinstance(exc, Exception) or isinstance(exc, TradeRefused):
                raise
            raise TradeRefused(
                f"Could not connect in {mode} mode ({type(exc).__name__})."
            ) from None
        else:
            self.adapter = candidate
            return closed
        finally:
            self.engine = self.telegram.engine = self._new_engine()
            await self.engine.load_state()
            if self._auto_start_loops:
                await self.engine.start()
            if self.telegram.is_configured:
                await self.telegram.start_polling()


def build_trader_factory(
    *,
    public_client: AsyncPublicClient | None = None,
    llm_http_client: httpx.AsyncClient | None = None,
    research_http_client: httpx.AsyncClient | None = None,
    telegram_http_client: httpx.AsyncClient | None = None,
    webhook_http_client: httpx.AsyncClient | None = None,
    health_http_client: httpx.AsyncClient | None = None,
    auto_start_loops: bool = True,
) -> Callable[[Runtime], Trader]:
    """Create a ``trader_factory`` for ``create_app(settings, trader_factory=...)``."""

    def _factory(rt: Runtime) -> Trader:
        return BotTrader(
            rt,
            public_client=public_client,
            llm_http_client=llm_http_client,
            research_http_client=research_http_client,
            telegram_http_client=telegram_http_client,
            webhook_http_client=webhook_http_client,
            health_http_client=health_http_client,
            auto_start_loops=auto_start_loops,
        )

    return _factory
