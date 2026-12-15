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
from polymarket.calls import erc20_transfer_call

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
    SettlementRoute,
    TradingMode,
    WalletBalances,
)
from polybot.notify.inbox import InboxService
from polybot.notify.telegram import TelegramBotClient
from polybot.notify.webhook import WebhookNotifier
from polybot.polymarket.book import decimal, fee_usd
from polybot.polymarket.client import PolymarketAdapter
from polybot.polymarket.live import LivePolymarketAdapter
from polybot.polymarket.paper import PaperPolymarketAdapter
from polybot.polymarket.wallet_chain import (
    PUSD,
    SCALE,
    USDCE,
    raw_units,
    validate_destination,
)
from polybot.research.aggregator import ResearchAggregator
from polybot.strategy.engine import (
    BotEngine,
    CancelAllResult,
    MergeResult,
    OrderExecutionResult,
    RedeemResult,
    WithdrawalExecutionResult,
    _parse_dt,
)
from polybot.strategy.health import HealthDiagnostics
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
      ``FeeScheduleModel`` fees while letting ``BotEngine`` remain the single DB writer.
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
        self._markets_by_condition: dict[str, MarketCandidate] = {}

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
            if m.condition_id:
                self._markets_by_condition[m.condition_id] = m
        return markets

    async def get_orderbook(self, token_id: str) -> OrderBookSnapshot:
        return await self.raw.get_order_book(token_id)

    def _market_fee_schedule(self, market_id: str) -> FeeScheduleModel:
        market = self._markets_by_id.get(market_id)
        return market.fee_schedule if market is not None else FeeScheduleModel()

    async def _resolve_market(self, market_id: str) -> MarketCandidate | None:
        cached = self._markets_by_id.get(market_id)
        if cached is not None:
            return cached
        try:
            fetched = await self.raw.get_market(market_id)
        except Exception:
            return None
        self._markets_by_id[fetched.market_id] = fetched
        if fetched.condition_id:
            self._markets_by_condition[fetched.condition_id] = fetched
        return fetched

    async def place_order(
        self,
        order: OrderRecord,
        *,
        orderbook: OrderBookSnapshot | None = None,
    ) -> OrderExecutionResult:
        book = orderbook or await self.get_orderbook(order.token_id)
        if isinstance(self.raw, PaperPolymarketAdapter):
            return self._simulate_paper_fill(order, book)
        if isinstance(self.raw, LivePolymarketAdapter):
            return await self._execute_live_order(order, book)
        raise RuntimeError(f"Unsupported adapter type: {type(self.raw).__name__}")

    def _simulate_paper_fill(
        self,
        order: OrderRecord,
        book: OrderBookSnapshot,
    ) -> OrderExecutionResult:
        """Exact Decimal L2 book walk + non-linear FeeScheduleModel without double DB writes."""
        buy = order.side.value == "BUY"
        limit = decimal(order.price)
        remaining = decimal(order.requested_size)
        levels = book.asks if buy else book.bids
        schedule = self._market_fee_schedule(order.market_id)

        if order.post_only:
            best = levels[0].price_dec if levels else None
            if best is not None and (best <= limit if buy else best >= limit):
                return OrderExecutionResult(
                    accepted=False,
                    status="rejected",
                    reason="post_only_would_cross",
                )
            return OrderExecutionResult(
                accepted=True,
                status="open",
                exchange_order_id=f"paper_{order.id}",
                filled_size=0.0,
                avg_fill_price=order.price,
                fee_usd=0.0,
                slippage_bps=0.0,
                reason="resting_post_only",
            )

        qty = Decimal(0)
        notional = Decimal(0)
        fees = Decimal(0)
        for level in levels:
            if (level.price_dec > limit) if buy else (level.price_dec < limit):
                break
            take = min(remaining - qty, level.size_dec)
            if take <= 0:
                continue
            qty += take
            notional += take * level.price_dec
            fees += fee_usd(take, level.price_dec, schedule, post_only=False)
            if qty >= remaining:
                break

        if qty <= 0 or (order.order_type == "FOK" and qty < remaining):
            return OrderExecutionResult(
                accepted=False,
                status="rejected",
                reason="insufficient_depth_at_limit",
            )

        best_px = levels[0].price_dec
        avg_px = notional / qty
        slippage_bps = float(abs(avg_px - best_px) * Decimal(10000) / best_px) if best_px > 0 else 0.0
        status = "filled" if qty >= remaining else "partially_filled"
        return OrderExecutionResult(
            accepted=True,
            status=status,
            exchange_order_id=f"paper_{order.id}",
            filled_size=float(qty),
            avg_fill_price=float(avg_px),
            fee_usd=float(fees),
            slippage_bps=round(slippage_bps, 2),
            reason="paper_l2_fill",
        )

    async def _execute_live_order(
        self,
        order: OrderRecord,
        book: OrderBookSnapshot,
    ) -> OrderExecutionResult:
        """Delegate live execution through LivePolymarketAdapter's verified CLOB + WalletChain."""
        live = self.raw
        assert isinstance(live, LivePolymarketAdapter)
        live._verify_holder()
        if not live.risk_enabled:
            return OrderExecutionResult(
                accepted=False,
                status="rejected",
                reason="Live risk disabled until account reconciliation succeeds",
            )
        market = await self._resolve_market(order.market_id)
        if market is None:
            return OrderExecutionResult(
                accepted=False,
                status="rejected",
                reason="Market metadata unavailable for live submission",
            )
        try:
            await live._check_market(market)
            await live.wallet.ensure_trading_approval(
                market.settlement_route,
                order.side,
                order.reserved_usd,
                allow_approvals=live.allow_approvals,
                allow_operator_approvals=live.allow_operator_approvals,
            )
            signed = await live._sign(order, book)
            reply = await live._client.post_order(signed)
            if not reply.ok:
                return OrderExecutionResult(
                    accepted=False,
                    status="rejected",
                    reason=str(getattr(reply, "code", "exchange_rejected")),
                )
            raw_status = str(getattr(reply, "status", "open")).lower()
            status = "open" if raw_status == "live" else raw_status
            matched_raw = getattr(reply, "taking_amount", 0) if order.side.value == "BUY" else getattr(reply, "making_amount", 0)
            filled = float(Decimal(str(matched_raw)) / Decimal(SCALE)) if matched_raw else (
                order.requested_size if status in ("filled", "matched") else 0.0
            )
            await live._arm_heartbeat()
            return OrderExecutionResult(
                accepted=True,
                status="filled" if status == "matched" else status,
                exchange_order_id=str(getattr(reply, "order_id", "") or ""),
                filled_size=filled,
                avg_fill_price=order.price,
                fee_usd=0.0,
                slippage_bps=0.0,
                reason="live_clob_submitted",
            )
        except Exception as exc:
            logger.warning("Live order %s rejected: %s", order.id, exc)
            return OrderExecutionResult(
                accepted=False,
                status="rejected",
                reason=str(exc)[:240],
            )

    async def cancel_order(
        self,
        order_id: str,
        exchange_order_id: str | None = None,
    ) -> tuple[bool, str]:
        if isinstance(self.raw, PaperPolymarketAdapter):
            return True, ""
        try:
            ok = await self.raw.cancel_order(order_id)
            return (True, "") if ok else (False, "exchange_cancel_rejected")
        except Exception as exc:
            return False, str(exc)[:200]

    async def cancel_all_open_orders(
        self,
        open_orders: Sequence[dict[str, Any]],
    ) -> CancelAllResult:
        if isinstance(self.raw, PaperPolymarketAdapter):
            return CancelAllResult(
                cancelled=[str(o["id"]) for o in open_orders],
                not_cancelled=[],
            )
        report = await self.raw.cancel_owned_orders()
        return CancelAllResult(
            cancelled=list(report.get("cancelled", [])),
            not_cancelled=[
                {"id": str(oid), "reason": "exchange_cancel_failed"}
                for oid in report.get("not_cancelled", [])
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

    async def check_market_resolution(
        self,
        condition_id: str,
        settlement_route: SettlementRoute,
    ) -> dict[str, Any] | None:
        market = self._markets_by_condition.get(condition_id)
        if market is None:
            return None
        try:
            fresh = await self.raw.get_market(market.market_id)
            self._markets_by_id[fresh.market_id] = fresh
            self._markets_by_condition[fresh.condition_id] = fresh
            finalized = fresh.resolution_status in ("resolved", "settled")
            return {
                "finalized": finalized,
                "resolution_status": fresh.resolution_status,
                "yes_price": fresh.yes_price,
                "no_price": fresh.no_price,
            }
        except Exception:
            return None

    async def redeem_position(self, position: dict[str, Any]) -> RedeemResult:
        market = await self._resolve_market(str(position["market_id"]))
        if isinstance(self.raw, PaperPolymarketAdapter):
            outcome = str(position.get("outcome", "YES")).upper()
            winning = False
            if market is not None:
                winning = (market.yes_price >= 0.99) if outcome == "YES" else (market.no_price >= 0.99)
            payout = float(position["shares"]) if winning else 0.0
            return RedeemResult(redeemed=True, payout_usd=round(payout, 4), reason="paper_redeem")
        if market is None:
            return RedeemResult(redeemed=False, reason="market_not_found")
        try:
            payout = await self.raw.redeem_positions(market)
            return RedeemResult(redeemed=True, payout_usd=float(payout), reason="onchain_redeem")
        except Exception as exc:
            return RedeemResult(redeemed=False, reason=str(exc)[:200])

    async def merge_pair(
        self,
        yes_position: dict[str, Any],
        no_position: dict[str, Any],
    ) -> MergeResult:
        pairs = min(float(yes_position["shares"]), float(no_position["shares"]))
        if pairs <= 0.0:
            return MergeResult(merged=False, reason="no_matched_shares")
        if isinstance(self.raw, PaperPolymarketAdapter):
            return MergeResult(
                merged=True,
                merged_shares=pairs,
                proceeds_usd=round(pairs, 4),
                reason="paper_merge",
            )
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
                merged=True,
                merged_shares=pairs,
                proceeds_usd=float(proceeds),
                reason="onchain_merge",
            )
        except Exception as exc:
            return MergeResult(merged=False, reason=str(exc)[:200])

    async def execute_withdrawal(
        self,
        withdrawal: dict[str, Any],
    ) -> WithdrawalExecutionResult:
        if isinstance(self.raw, PaperPolymarketAdapter):
            return WithdrawalExecutionResult(
                status="confirmed",
                tx_hash=f"paper_wd_{str(withdrawal['id'])[:12]}",
            )
        assert isinstance(self.raw, LivePolymarketAdapter)
        wallet = self.raw.wallet
        if wallet is None:
            raise NotSent("Live wallet is not connected.")
        tx_id = f"withdrawal:{withdrawal['id']}"
        try:
            async with wallet.lock:
                wallet.require_sender()
                destination = str(withdrawal["destination_address"])
                validate_destination(destination, wallet.holder)
                units = raw_units(withdrawal["amount_usd"])
                token_symbol = str(withdrawal["token_symbol"])
                token_addr = USDCE if token_symbol == "USDC.e" else PUSD
                eth = await wallet._rpc()
                if await eth.get_code(destination):
                    raise NotSent("Contract withdrawals require manual review.")
                # Unwrap pUSD -> USDC.e via CollateralOfframp if needed so exchanges receive USDC.e
                if token_symbol == "USDC.e":
                    usdce_bal = await wallet.balance(USDCE, eth=eth)
                    if usdce_bal < units:
                        shortfall = Decimal(units - usdce_bal) / Decimal(SCALE)
                        await wallet.unwrap_collateral(
                            shortfall,
                            request_id=f"wd_{withdrawal['id']}",
                        )
                if await wallet.balance(token_addr, eth=eth) < units:
                    raise NotSent("Insufficient on-chain collateral balance for withdrawal.")
                call = erc20_transfer_call(
                    token_address=token_addr,
                    recipient=destination,
                    amount=units,
                )
                journal = await wallet._send_locked(
                    "withdrawal",
                    tx_id,
                    call,
                    {
                        "withdrawal_id": withdrawal["id"],
                        "receive_token": token_addr,
                        "recipient": destination,
                        "sender": wallet.holder,
                        "expected_units": units,
                    },
                )
                return WithdrawalExecutionResult(
                    status="confirmed" if journal.get("status") == "confirmed" else "sent",
                    tx_hash=journal.get("tx_hash"),
                    nonce=journal.get("nonce"),
                )
        except NotSent:
            raise
        except Exception as exc:
            if not await wallet._journal(tx_id):
                raise NotSent(str(exc)[:240]) from exc
            raise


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

        self.llm_router = FallbackLLMRouter.from_settings(
            rt.settings,
            db=rt.db,
            http_client=llm_http_client,
        )
        self.researcher = ResearchAggregator.from_settings(
            rt.settings,
            http_client=research_http_client,
        )
        self.inbox = InboxService(
            db=rt.db,
            settings=rt.settings,
            hub=rt.hub,
        )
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
        self.engine = BotEngine(
            settings=rt.settings,
            db=rt.db,
            adapter=self.adapter,
            llm_router=self.llm_router,
            researcher=self.researcher,
            hub=rt.hub,
            inbox=self.inbox,
            alert_callback=self._dispatch_alert,
        )
        self.telegram = TelegramBotClient(
            settings=rt.settings,
            db=rt.db,
            engine=self.engine,
            inbox=self.inbox,
            http_client=telegram_http_client,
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
        await self.adapter.connect()
        await self.engine.load_state()
        if self._auto_start_loops:
            await self.engine.start()
        if self.telegram.is_configured:
            await self.telegram.start_polling()
        self.rt.changed("engine", "health", "wallet")

    async def stop(self) -> None:
        if self._manual_scan_task is not None and not self._manual_scan_task.done():
            self._manual_scan_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._manual_scan_task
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
        balances = self.engine.latest_balances
        approvals_complete: bool | None = None
        closed_only: bool | None = None
        if isinstance(self.adapter.raw, LivePolymarketAdapter):
            approvals_complete = "approvals_incomplete" not in self.adapter.raw.issues
            closed_only = "closed_only" in self.adapter.raw.issues
        geoblock_probe = self.rt.probes.get("geoblock")
        geoblock_ok = (geoblock_probe["state"] == "ok") if geoblock_probe else None
        report = await self.health_diag.evaluate_go_live_checklist(
            balances=balances,
            approvals_complete=approvals_complete,
            closed_only=closed_only,
            geoblock_ok=geoblock_ok,
        )
        return list(report["checks"])

    async def wallet(self) -> dict[str, Any]:
        bal = self.engine.latest_balances
        if bal is None or self.rt.mode == "paper":
            bal = await self.adapter.get_wallet_balances()
            self.engine.latest_balances = bal
        return {
            "address": bal.wallet_address if bal.wallet_address != "paper" else (self.rt.settings.polymarket_funder_address or None),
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
        for oid in res.cancelled:
            await self.rt.db.update_order_status(oid, "cancelled", reason="cancelled_by_operator")
        return list(res.not_cancelled)

    async def quote_close(self, position: dict[str, Any]) -> dict[str, Any]:
        book = await self.adapter.get_orderbook(str(position["token_id"]))
        if book.best_bid is None:
            raise TradeRefused("No buyers on the order book right now.")
        shares = float(position["shares"])
        schedule = self.adapter._market_fee_schedule(str(position["market_id"]))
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
        except (ValueError, RuntimeError, KeyError) as exc:
            raise TradeRefused(str(exc)) from exc
        proceeds = round(float(closed["cost_basis_usd"]) + float(closed["realized_pnl_usd"]), 4)
        return {
            "shares": float(closed["shares"]),
            "price": float(closed["current_bid"]),
            "proceeds": proceeds,
        }

    async def merge_pair(self, legs: list[dict[str, Any]]) -> dict[str, Any]:
        if not legs:
            raise TradeRefused("No open pair legs provided.")
        try:
            res = await self.engine.manual_merge_pair(str(legs[0]["id"]), actor="dashboard")
        except (ValueError, KeyError) as exc:
            raise TradeRefused(str(exc)) from exc
        if not res.merged:
            raise TradeRefused(res.reason or "Could not merge pair.")
        return {"pairs": res.merged_shares, "proceeds": res.proceeds_usd}

    async def send_withdrawal(self, withdrawal: dict[str, Any]) -> dict[str, Any]:
        res = await self.adapter.execute_withdrawal(withdrawal)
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
        self.researcher.clear_cache()
        self.rt.changed("engine", "health")

    async def switch_mode(self, mode: str) -> None:
        target = TradingMode(mode)
        previous = self.rt.settings.trading_mode
        if target == previous:
            return
        await self.engine.shutdown()
        await self.adapter.close()
        self.rt.settings.trading_mode = target
        new_adapter = self._build_adapter(target)
        try:
            await new_adapter.connect()
        except Exception as exc:
            # Roll back cleanly to previous mode so dashboard stays operational
            await new_adapter.close()
            self.rt.settings.trading_mode = previous
            restored = self._build_adapter(previous)
            await restored.connect()
            self.adapter = restored
            self.engine.adapter = restored
            self.engine.mode = restored.mode
            if self._auto_start_loops:
                await self.engine.start()
            raise TradeRefused(f"Could not connect in {mode} mode: {exc}") from exc

        self.adapter = new_adapter
        self.engine.adapter = new_adapter
        self.engine.mode = new_adapter.mode
        self.engine.latest_balances = None
        if self._auto_start_loops:
            await self.engine.start()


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
