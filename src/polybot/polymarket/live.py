"""Authenticated CLOB execution. Only connect() crosses the secure SDK boundary."""

import asyncio
from collections.abc import Sequence
from dataclasses import asdict
from decimal import ROUND_CEILING, ROUND_FLOOR, Decimal
from time import monotonic

from polymarket import AsyncPublicClient, AsyncSecureClient, SignedOrder
from polymarket._internal.actions.orders.context import MIN_SUPPORTED_TICK_SIZE
from polymarket._internal.actions.orders.typed_data import (
    _app_domain_separator,
    _order_contents_hash,
)
from polymarket._internal.actions.orders.types import UnsignedOrder
from web3 import Web3

from polybot.config import Settings
from polybot.db import Database
from polybot.models import (
    MarketCandidate,
    OrderBookSnapshot,
    OrderRecord,
    OrderSide,
    TradingMode,
    WalletBalances,
    WalletType,
    WithdrawalRecord,
    utc_now,
)
from polybot.polymarket.book import (
    Number,
    decimal,
    fee_usd,
    is_fresh,
    quote_complementary_pair,
    validate_book,
)
from polybot.polymarket.client import PolymarketAdapter, check_geoblock
from polybot.polymarket.discovery import validate_tradable
from polybot.polymarket.execution import (
    ACTIVE,
    can_submit,
    context_key,
    find_order,
    freeze_pair,
    order_intent,
    order_market,
    pair_inventory,
    pending_cash,
    reserve_orders,
    save_order,
)
from polybot.polymarket.reconcile import cancel_owned_orders, reconcile_account, save_context
from polybot.polymarket.redemption import settle
from polybot.polymarket.streams import watch_user
from polybot.polymarket.wallet_chain import (
    CHAIN_ID,
    EXCHANGES,
    PUSD,
    SCALE,
    USDCE,
    WalletChain,
    load_wallet,
)


def _market_buy_amount(order: OrderRecord, book: OrderBookSnapshot) -> Decimal:
    # SDK market BUY is pre-fee collateral, rounded down to cents.
    price = decimal(order.price)
    amount = (decimal(order.requested_size) * price).quantize(Decimal("0.01"), rounding=ROUND_FLOOR)
    if amount < max(Decimal(1), price * decimal(book.min_order_size)):
        raise ValueError("Market BUY below minimum after spend rounding")
    return amount


def order_hash(signed: SignedOrder, order: OrderRecord) -> str:
    """Reconstruct the exchange's EIP-712 order ID before the first POST (SDK 0.24)."""
    fields = asdict(signed)
    del fields["signature"], fields["post_only"]
    unsigned = UnsignedOrder(
        **fields,
        chain_id=CHAIN_ID,
        exchange_address=EXCHANGES[order.settlement_route],
        protocol_version="3" if order.protocol_version == "v2" else "2",
    )
    domain = _app_domain_separator(unsigned, protocol_version=unsigned.protocol_version)
    return Web3.to_hex(
        Web3.keccak(b"\x19\x01" + bytes.fromhex(domain[2:]) + _order_contents_hash(unsigned))
    )


class LivePolymarketAdapter(PolymarketAdapter):
    mode = TradingMode.LIVE

    def __init__(
        self,
        settings: Settings,
        db: Database,
        *,
        public_client: AsyncPublicClient | None = None,
        wallet_chain: WalletChain | None = None,
        verified_eoa: str | None = None,
        allow_approvals: bool = False,
        allow_operator_approvals: bool = False,
        enable_heartbeat: bool = False,
    ):
        super().__init__(settings, db, public_client=public_client)
        self.wallet = wallet_chain
        self._verified_eoa = verified_eoa
        self.allow_approvals = allow_approvals
        self.allow_operator_approvals = allow_operator_approvals
        self._enable_heartbeat = enable_heartbeat
        self._heartbeat: asyncio.Task | None = None
        self._poll: asyncio.Task | None = None
        self._dirty = asyncio.Event()
        self._client: AsyncSecureClient | None = None
        self._checked_at = 0.0
        self.risk_enabled = False
        self.buy_authorized = False
        self.issues: set[str] = {"not_connected"}

    def _verify_holder(self) -> None:
        self._assert_mode()
        if not self._client or not self.wallet:
            raise PermissionError("Live client is not connected")
        self.wallet._check_live()
        if (
            self._client.wallet.lower() != self.wallet.holder.lower()
            or self._client.wallet_type.lower() != self.settings.polymarket_wallet_type
            or self._client.signer.lower() != self.wallet.signer.lower()
        ):
            raise PermissionError("Authenticated holder, signer or wallet type mismatch")

    async def _eligibility(self, *, geographic: bool = True) -> None:
        self._verify_holder()
        if geographic:
            await check_geoblock()
        try:
            restricted = await self._client.get_closed_only_mode()
        except Exception:
            raise PermissionError("Account eligibility check unavailable") from None
        if restricted is not False:
            raise PermissionError("Account is closed-only or eligibility is unverified")
        self._checked_at = monotonic()

    async def connect(self) -> None:
        await super().connect()
        if self._client or self._closing:
            raise RuntimeError("Live adapter already used")
        await check_geoblock()
        if self.wallet is None:
            account = await asyncio.to_thread(load_wallet, self.settings)
            self.wallet = WalletChain(self.settings, self.db, account)
        wallet = self.wallet
        if wallet.db is not self.db or wallet.settings is not self.settings:
            raise PermissionError("Live wallet is bound to a different database or configuration")
        # 0.24 has no EOA allowlist query. Require independent holder-specific evidence.
        if (
            wallet.wallet_type == WalletType.EOA
            and (self._verified_eoa or "").lower() != wallet.holder.lower()
        ):
            raise PermissionError("EOA allowlisting has not been verified for this holder")
        await wallet.verify_holder()
        bound = await self.db.get_runtime_setting("live_holder")
        if bound and bound != wallet.holder:
            raise PermissionError("Live ledger belongs to another holder")
        self._assert_mode()
        try:
            self._client = await AsyncSecureClient.create(
                private_key=Web3.to_hex(wallet.account.key), wallet=wallet.holder
            )
        except Exception:
            raise PermissionError(
                "Polymarket authentication failed for the configured holder"
            ) from None
        try:
            await self._eligibility(geographic=False)
            async with self.db.write_tx() as conn:
                await conn.execute(
                    """INSERT OR IGNORE INTO runtime_settings VALUES ('live_holder',json_quote(?),?)""",
                    (wallet.holder, utc_now().isoformat()),
                )
                if await self.db.get_runtime_setting("live_holder") != wallet.holder:
                    raise PermissionError("Live ledger belongs to another holder")
            await self._sync_or_block()
            self._poll = asyncio.create_task(self._monitor())
        except BaseException:
            self.risk_enabled = False
            if self._client:
                await self._client.close()
                self._client = None
            raise

    async def start_streams(self, markets: Sequence[MarketCandidate]) -> None:
        self._verify_holder()
        await super().start_streams(markets)
        if markets:
            self._streams.append(
                asyncio.create_task(
                    watch_user(self._client, [m.condition_id for m in markets], self._dirty)
                )
            )

    @property
    def eligibility_verified(self) -> bool:
        return (
            self._client is not None and not self._closing
            and monotonic() - self._checked_at < 60
            and "reconciliation_failed" not in self.issues
        )

    async def get_balances(self) -> WalletBalances:
        self._verify_holder()
        balances = await self.wallet.get_balances()
        balances.eligibility_verified = self.eligibility_verified
        return balances

    async def _monitor(self) -> None:
        while not self._closing:
            try:
                await asyncio.wait_for(
                    self._dirty.wait(), timeout=min(30, self.settings.guardian_interval_seconds)
                )
            except TimeoutError:
                pass
            await self._sync_or_block()

    async def _sync_or_block(self) -> None:
        try:
            await self.reconcile()
        except Exception:
            # Keep Stop and the transaction ledger available during recovery.
            self.risk_enabled = False
            self.issues = {"reconciliation_failed"}
            await self.db.log_event(
                "ERROR", "polymarket", "Live account reconciliation failed. New risk disabled.", mode=self.mode
            )

    async def reconcile(self) -> None:
        async with self._lock:
            self._dirty.clear()
            await self._refresh()

    async def _refresh(self, *, handle_pairs: bool = True) -> None:
        self.risk_enabled = False
        self._verify_holder()
        if monotonic() - self._checked_at >= 60:
            await self._eligibility()
        state = await self.db.get_engine_state()
        expired = {
            row["id"]
            for row in await self.db.list_orders(self.mode, statuses=["open", "partial"], limit=-1)
            if row["expires_at"] and OrderRecord.model_validate(row).expires_at <= utc_now()
        }
        if expired or state["state"] == "stopped":
            await cancel_owned_orders(
                self.db, self._client, order_ids=None if state["state"] == "stopped" else expired
            )
        result = await reconcile_account(self.db, self._client, self.wallet)
        self.issues = result.issues
        self.buy_authorized = result.has_allowance or (
            self.allow_approvals and self.wallet.wallet_type == WalletType.EOA
        )
        if handle_pairs:
            await self._guard_pairs()
        if (await self.db.get_engine_state())["state"] != "running":
            self.issues.add("engine_not_running")
        if not self.buy_authorized:
            self.issues.add("approvals_incomplete")
        self.risk_enabled = handle_pairs and not self.issues and not self._closing
        await self._arm_heartbeat()

    async def _arm_heartbeat(self) -> None:
        if (
            self._enable_heartbeat
            and not self._closing
            and (self._heartbeat is None or self._heartbeat.done())
            and (await self.db.get_engine_state())["state"] != "stopped"
            and await self.db.list_orders(self.mode, statuses=["open", "partial"], limit=1)
        ):
            self._heartbeat = asyncio.create_task(self._send_heartbeats())

    async def _send_heartbeats(self) -> None:
        heartbeat_id = ""
        try:
            while not self._closing and self._enable_heartbeat:
                self._verify_holder()
                if (await self.db.get_engine_state())["state"] == "stopped":
                    return
                if not await self.db.list_orders(self.mode, statuses=["open", "partial"], limit=1):
                    return
                started = monotonic()
                async with asyncio.timeout(4):
                    ack = await self._client.send_order_heartbeat(heartbeat_id=heartbeat_id)
                heartbeat_id = ack.heartbeat_id
                await asyncio.sleep(max(0, 5 - (monotonic() - started)))
        except Exception:
            self.risk_enabled = False
            self._dirty.set()
            await self.db.log_event("ERROR", "polymarket", "Resting order heartbeat failed", mode=self.mode)

    async def cancel_order(self, order_id: str) -> bool:
        async with self._lock:
            self._verify_holder()
            result = await cancel_owned_orders(self.db, self._client, order_ids={order_id})
            self.risk_enabled = False
            self._dirty.set()
            return bool(result["cancelled"])

    async def cancel_owned_orders(self, *, order_ids: set[str] | None = None) -> dict[str, list[str]]:
        async with self._lock:
            self.risk_enabled = False
            if self._client:
                self._verify_holder()
            result = await cancel_owned_orders(self.db, self._client, order_ids=order_ids)
            self._dirty.set()
            if result["not_cancelled"]:
                await self.db.log_event(
                    "ERROR", "polymarket", "Could not cancel all owned orders", data=result, mode=self.mode
                )
            return result

    async def close(self) -> dict[str, list[str]]:
        self._closing = True
        self.risk_enabled = False
        tasks = [t for t in (self._poll, self._heartbeat) if t]
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        try:
            return await super().close()
        finally:
            if self._client:
                await self._client.close()
                self._client = None
            if self.wallet:
                await self.wallet.close()

    async def _check_state(self, order: OrderRecord) -> None:
        state = (await self.db.get_engine_state())["state"]
        if self._closing or not can_submit(state, self.mode, order.side):
            raise PermissionError("Engine stopped during order preparation")

    async def _sign(self, order: OrderRecord, book: OrderBookSnapshot) -> SignedOrder:
        self._verify_holder()
        await self._check_state(order)
        price, qty = decimal(order.price), decimal(order.requested_size)
        args = dict(asset_id=order.token_id, side=order.side.value)
        if order.order_type == "GTC":
            signed = await self._client.create_limit_order(
                **args, price=price, size=qty, post_only=order.post_only
            )
        elif order.side == "BUY":
            signed = await self._client.create_market_order(
                **args,
                amount=_market_buy_amount(order, book),
                max_price=price,
                max_spend=decimal(order.reserved_usd),
                order_type="FOK",
            )
        else:
            signed = await self._client.create_market_order(
                **args, shares=qty, min_price=price, order_type="FOK"
            )
        buy = order.side == "BUY"
        money, shares = (
            (signed.maker_amount, signed.taker_amount)
            if buy
            else (signed.taker_amount, signed.maker_amount)
        )
        wallet = self.wallet
        signer = wallet.holder if wallet.wallet_type == WalletType.DEPOSIT_WALLET else wallet.signer
        if (
            signed.token_id != order.token_id
            or signed.side != order.side
            or signed.post_only != order.post_only
            or signed.maker.lower() != wallet.holder.lower()
            or signed.signer.lower() != signer.lower()
            or signed.signature_type != list(WalletType).index(wallet.wallet_type)
            or signed.order_type != order.order_type
            or money <= 0
            or shares < decimal(book.min_order_size) * SCALE
            or shares > qty * SCALE
            or buy
            and money > qty * price * SCALE
            # Protected market BUYs floor shares. Their ratio must never reach a higher tick.
            or buy
            and (
                money >= shares * (price + MIN_SUPPORTED_TICK_SIZE)
                if order.order_type == "FOK" else money > shares * price
            )
            or not buy
            and money < shares * price
            or (not buy or order.order_type == "GTC")
            and shares != qty * SCALE
        ):
            raise ValueError("SDK order differs from reserved intent")
        return signed

    async def _check_market(self, market: MarketCandidate) -> None:
        current = await self.get_market(market.market_id)
        validate_tradable(current)
        if any(
            getattr(current, key) != getattr(market, key)
            for key in (
                "condition_id",
                "settlement_route",
                "yes_token_id",
                "no_token_id",
                "fee_schedule",
                "fees_enabled",
                "min_order_size",
                "tick_size",
                "neg_risk",
            )
        ):
            raise ValueError("Market metadata changed before submission")

    def _check_quotes(
        self,
        current: MarketCandidate,
        orders: list[OrderRecord],
        books: list[OrderBookSnapshot],
        gas: Number,
    ) -> None:
        for order, book in zip(orders, books, strict=True):
            validate_book(book, current)
            if not is_fresh(book, self.settings.max_book_age_ms):
                raise ValueError("stale_book")
            buy = order.side == "BUY"
            best = book.best_ask if buy else book.best_bid
            if (
                order.post_only
                and best is not None
                and (best <= order.price if buy else best >= order.price)
            ):
                raise ValueError("post_only_would_cross")
            if order.order_type == "FOK":
                if buy:
                    _market_buy_amount(order, book)
                walk = book.walk_buy_vwap if buy else book.walk_sell_vwap
                quote = walk(order.requested_size, current.fee_schedule)
                if not quote.feasible or (
                    quote.worst_price > order.price if buy else quote.worst_price < order.price
                ):
                    raise ValueError("insufficient_depth_at_limit")
        if len(orders) == 2:
            pair = quote_complementary_pair(
                *books,
                orders[0].requested_size,
                current.fee_schedule,
                current.fee_schedule,
                self.settings.max_book_age_ms,
                self.settings.max_pair_skew_ms,
                gas,
                min_net_edge_per_share=self.settings.min_net_arb_edge_per_share,
                market=current,
            )
            worst = sum(decimal(o.reserved_usd) for o in orders) + decimal(gas)
            if (
                not pair.feasible
                or decimal(pair.target_shares)
                * (1 - decimal(self.settings.min_net_arb_edge_per_share))
                <= worst
            ):
                raise ValueError("Pair no longer profitable at both caps")

    async def _prepare(
        self, market: MarketCandidate, orders: list[OrderRecord], gas: Number
    ) -> list[SignedOrder]:
        await self._check_market(market)
        route = market.settlement_route
        active = await self.db.list_orders(self.mode, statuses=ACTIVE, limit=-1)
        reserved = sum(
            (decimal(row["reserved_usd"]) for row in active if row["settlement_route"] == route),
            Decimal(0),
        )
        if orders[0].side == "SELL":
            token = orders[0].token_id
            balance = await self._client.get_balance_allowance(
                asset_type="CONDITIONAL-V2" if market.protocol_version == "v2" else "CONDITIONAL",
                asset_id=token,
            )
            required = sum(
                decimal(o["requested_size"]) - decimal(o["filled_size"])
                for o in active
                if o["token_id"] == token and o["side"] == "SELL"
            )
            if required * SCALE > balance.balance:
                raise ValueError("Insufficient unreserved holder shares")
        elif self.allow_approvals and self.settings.can_auto_wrap:
            cash = decimal((await self.db.get_account(self.mode))["cash_usd"])
            shortfall = await pending_cash(self.db, self.mode) - cash
            if shortfall > 0:
                await self._check_state(orders[0])
                if await self.wallet.balance(PUSD) != cash * SCALE:
                    raise ValueError("Collateral balance changed before wrap")
                amount = shortfall.quantize(Decimal("0.000001"), rounding=ROUND_CEILING)
                await self.wallet.wrap_collateral(amount, request_id=orders[0].id)
                updated = await self._client.get_balance_allowance(asset_type="COLLATERAL")
                if updated.balance < (cash + amount) * SCALE:
                    raise ValueError("CLOB has not yet recognized wrapped collateral")
        await self.wallet.ensure_trading_approval(
            route,
            orders[0].side,
            reserved,
            allow_approvals=self.allow_approvals,
            allow_operator_approvals=self.allow_operator_approvals,
        )
        if self.allow_approvals or self.allow_operator_approvals:
            await self._check_market(market)
        if monotonic() - self._checked_at >= 60:
            await self._eligibility()
        books = await asyncio.gather(*(self.get_order_book(o.token_id, fresh=True) for o in orders))
        self._check_quotes(market, orders, books, gas)
        signed = [await self._sign(order, book) for order, book in zip(orders, books, strict=True)]
        if any(not is_fresh(b, self.settings.max_book_age_ms) for b in books):
            raise ValueError("Book expired during order preparation")
        return signed

    async def _submit(
        self,
        market: MarketCandidate,
        orders: list[OrderRecord],
        books: list[OrderBookSnapshot],
        gas_reserve_usd: Number = 0,
        *,
        unwind: bool = False,
    ) -> None:
        self._verify_holder()
        if not unwind and self._dirty.is_set():
            self._dirty.clear()
            await self._refresh()
        if (
            not unwind
            and not self.risk_enabled
            and not (
                orders[0].side == "SELL"
                and self.issues
                and self.issues <= {"engine_not_running", "approvals_incomplete"}
            )
            and not await find_order(self.db, self.mode, intent=orders[0].client_intent_id)
        ):
            raise PermissionError("New risk disabled until account reconciliation succeeds")
        wrappable = Decimal(0)
        if orders[0].side == "BUY" and self.allow_approvals and self.settings.can_auto_wrap:
            wrappable = Decimal(await self.wallet.balance(USDCE)) / SCALE
        async with self.db.write_tx():
            if not await reserve_orders(
                self.db, orders, market, self.settings, wrappable=wrappable
            ):
                return
        self.risk_enabled = False
        try:
            self._check_quotes(market, orders, books, gas_reserve_usd)
            if monotonic() - self._checked_at >= 60:
                await self._eligibility()
            signed = await self._prepare(market, orders, gas_reserve_usd)
            async with self.db.write_tx() as conn:
                await self._check_state(orders[0])
                for order, envelope in zip(orders, signed, strict=True):
                    order.exchange_order_id = order_hash(envelope, order)
                    context = await self.db.get_runtime_setting(context_key(order))
                    context["holder"] = self.wallet.holder
                    context["posted_at"] = utc_now().timestamp()
                    await save_context(self.db, order, context)
                    await save_order(conn, order, "submitting")
        except (Exception, asyncio.CancelledError):
            async with self.db.write_tx() as conn:
                for order in orders:
                    await save_order(conn, order, "rejected", "preflight_failed")
            self._dirty.set()
            raise
        try:
            self._verify_holder()
            await self._check_state(orders[0])
            async with asyncio.timeout(min(10, self.settings.max_unhedged_ms / 1000)):
                replies = (
                    await self._client.post_orders(signed)
                    if len(signed) > 1
                    else [await self._client.post_order(signed[0])]
                )
            async with self.db.write_tx() as conn:
                for order, reply in zip(orders, replies, strict=True):
                    if not reply.ok:
                        await save_order(conn, order, "rejected", reply.code)
                        continue
                    if reply.order_id != order.exchange_order_id:
                        raise RuntimeError("Unverified exchange order ID")
                    context = await self.db.get_runtime_setting(context_key(order))
                    context["matched"] = str(
                        reply.taking_amount if order.side == "BUY" else reply.making_amount
                    )
                    context["trade_ids"] = list(reply.trade_ids)
                    await save_context(self.db, order, context)
                    await save_order(
                        conn, order, "open" if reply.status == "live" else reply.status
                    )
        except (Exception, asyncio.CancelledError) as exc:
            async with self.db.write_tx() as conn:
                for order in orders:
                    prior = await find_order(self.db, self.mode, order_id=order.id)
                    await save_order(conn, prior, "quarantined", "ambiguous_post")
            if isinstance(exc, asyncio.CancelledError):
                if len(orders) == 2:
                    await freeze_pair(self.db, orders[0].pair_id, "interrupted_submission")
                self._dirty.set()
                raise
        try:
            await self._refresh(handle_pairs=not unwind)
        except (Exception, asyncio.CancelledError):
            if len(orders) == 2:
                await freeze_pair(self.db, orders[0].pair_id, "reconciliation_failed")
            raise
        orders[:] = [await find_order(self.db, self.mode, order_id=o.id) for o in orders]

    async def request_withdrawal(
        self,
        amount: Number,
        destination: str,
        *,
        actor: str,
        token_symbol: str = "pUSD",
        action_request_id: str | None = None,
    ) -> WithdrawalRecord:
        self._verify_holder()
        return await self.wallet.request_withdrawal(
            amount,
            destination,
            actor=actor,
            token_symbol=token_symbol,
            action_request_id=action_request_id,
        )

    async def confirm_withdrawal(self, withdrawal_id: str, *, password: str) -> bool:
        async with self._lock:
            self._verify_holder()
            self.risk_enabled = False
            try:
                return await self.wallet.confirm_withdrawal(withdrawal_id, password=password)
            finally:
                self._dirty.set()

    async def send_claimed_withdrawal(self, withdrawal_id: str) -> None:
        async with self._lock:
            self._verify_holder()
            self.risk_enabled = False
            try:
                await self.wallet.send_claimed_withdrawal(withdrawal_id)
            finally:
                self._dirty.set()

    async def merge_positions(
        self, market: MarketCandidate, shares: Number | None = None, *, pair_id: str | None = None
    ) -> Decimal:
        async with self._lock:
            self._verify_holder()
            self.risk_enabled = False
            try:
                return await settle(
                    self.db,
                    self.mode,
                    market,
                    "merge",
                    shares=shares,
                    pair_id=pair_id,
                    wallet=self.wallet,
                    allow_operator_approvals=self.allow_operator_approvals,
                )
            finally:
                self._dirty.set()

    async def redeem_positions(self, market: MarketCandidate) -> Decimal:
        async with self._lock:
            self._verify_holder()
            current = await self.get_market(market.market_id)
            if (market.condition_id, market.settlement_route) != (
                current.condition_id,
                current.settlement_route,
            ):
                raise ValueError("Historical settlement identity changed")
            self.risk_enabled = False
            try:
                return await settle(
                    self.db,
                    self.mode,
                    current,
                    "redeem",
                    wallet=self.wallet,
                    allow_operator_approvals=self.allow_operator_approvals,
                )
            finally:
                self._dirty.set()

    async def _guard_pairs(self) -> None:
        pairs = await self.db.conn.execute_fetchall(
            """SELECT pair_id FROM positions WHERE mode='live' AND status='open' AND pair_id IS NOT NULL
               UNION SELECT pair_id FROM orders WHERE mode='live' AND pair_id IS NOT NULL
               AND status NOT IN ('filled','rejected','cancelled','failed')"""
        )
        for row in pairs:
            pair_id = row["pair_id"]
            orders, held, delta = await pair_inventory(self.db, pair_id)
            active = [o for o in orders if o.status in ACTIVE]
            if not active and not delta:
                continue
            reason = "unverified_leg"
            try:
                if any(o.status != "matched" for o in active):
                    await cancel_owned_orders(
                        self.db, self._client, order_ids={o.id for o in active}
                    )
                    result = await reconcile_account(self.db, self._client, self.wallet)
                    self.issues = result.issues
                    orders, held, delta = await pair_inventory(self.db, pair_id)
                context = await self.db.get_runtime_setting(context_key(orders[0]))
                budget = self.settings.max_unhedged_ms / 1000
                remaining = context["posted_at"] + budget - utc_now().timestamp()
                if 0 < remaining <= budget:
                    async with asyncio.timeout(remaining):
                        while any(o.status == "matched" for o in orders) and not self._closing:
                            if (await self.db.get_engine_state())["state"] != "running":
                                break
                            await asyncio.sleep(0.25)
                            result = await reconcile_account(self.db, self._client, self.wallet)
                            self.issues = result.issues
                            orders, held, delta = await pair_inventory(self.db, pair_id)
                        if not any(o.status in ACTIVE for o in orders):
                            if not delta:
                                continue
                            reason = "outside_unwind_limits"
                            if (
                                not self.issues
                                and self.settings.enable_live_arb
                                and len(orders) == 2
                                and await self._unwind(orders, held, delta)
                            ):
                                continue
            except TimeoutError:
                reason = "unhedged_timeout"
            except Exception:
                reason = "unwind_failed"
            await freeze_pair(self.db, pair_id, reason)
            self.issues.add("unmatched_arb_leg")

    async def _unwind(self, orders, held, delta: Decimal) -> bool:
        qty = abs(delta)
        excess = [pos for pos in held if (pos.outcome == "YES") == (delta > 0)]
        if len(excess) != 1 or qty != qty.quantize(Decimal("0.01")):
            return False
        pos = excess[0]
        buy = next(o for o in orders if o.position_id == pos.id and o.side == "BUY")
        market = await order_market(self.db, buy)
        book = await self.get_order_book(pos.token_id, fresh=True)
        quote = book.walk_sell_vwap(qty, market.fee_schedule)
        if not quote.feasible:
            return False
        floor = decimal(quote.worst_price)
        fees = fee_usd(qty, max(floor, Decimal("0.5")), market.fee_schedule)
        loss = qty * (decimal(pos.cost_basis_usd) / decimal(pos.shares) - floor) + fees
        if loss > decimal(self.settings.max_unwind_loss_usd):
            return False
        hedge = order_intent(
            self.settings,
            market,
            book,
            pos.outcome,
            OrderSide.SELL,
            qty,
            floor,
            client_intent_id=f"{pos.pair_id}:unwind",
            position_id=pos.id,
            pair_id=pos.pair_id,
        )
        await self._submit(market, [hedge], [book], unwind=True)
        after, _, remaining = await pair_inventory(self.db, pos.pair_id)
        return not remaining and not any(o.status in ACTIVE for o in after)
