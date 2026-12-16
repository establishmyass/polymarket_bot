"""Public market data only. All fills and settlement stay in the paper ledger."""

import asyncio
from decimal import Decimal
from time import monotonic

from polybot.models import (
    MarketCandidate,
    OrderBookSnapshot,
    OrderRecord,
    TradingMode,
    WalletBalances,
    WithdrawalRecord,
    utc_now,
)
from polybot.polymarket.book import Number, decimal, fee_usd, is_fresh, validate_book
from polybot.polymarket.client import PolymarketAdapter
from polybot.polymarket.execution import (
    CANCELLABLE,
    book_fill,
    context_key,
    find_order,
    order_market,
    reserve_orders,
    save_order,
)
from polybot.polymarket.redemption import settle
from polybot.polymarket.wallet_chain import confirm_paper_withdrawal, request_withdrawal


class PaperPolymarketAdapter(PolymarketAdapter):
    mode = TradingMode.PAPER

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._markouts: set[asyncio.Task] = set()

    async def _stop_streams(self) -> None:
        tasks = list(self._markouts)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await super()._stop_streams()

    async def connect(self) -> None:
        await super().connect()
        if (await self.db.get_engine_state())["state"] == "stopped":
            await self.cancel_owned_orders()

    async def merge_positions(
        self, market: MarketCandidate, shares: Number | None = None, *, pair_id: str | None = None
    ) -> Decimal:
        self._assert_mode()
        async with self._lock:
            return await settle(self.db, self.mode, market, "merge", shares=shares, pair_id=pair_id)

    async def redeem_positions(self, market: MarketCandidate) -> Decimal:
        self._assert_mode()
        async with self._lock:
            return await settle(self.db, self.mode, market, "redeem")

    async def request_withdrawal(
        self,
        amount: Number,
        destination: str,
        *,
        actor: str,
        token_symbol: str = "pUSD",
        action_request_id: str | None = None,
    ) -> WithdrawalRecord:
        self._assert_mode()
        if self.mode == TradingMode.SHADOW:
            raise PermissionError("Shadow trading does not move funds")
        return await request_withdrawal(
            self.db,
            self.mode,
            "paper",
            amount,
            destination,
            actor=actor,
            token_symbol=token_symbol,
            action_request_id=action_request_id,
        )

    async def confirm_withdrawal(self, withdrawal_id: str) -> bool:
        self._assert_mode()
        if self.mode == TradingMode.SHADOW:
            raise PermissionError("Shadow trading does not move funds")
        return await confirm_paper_withdrawal(self.db, withdrawal_id)

    async def get_balances(self) -> WalletBalances:
        account = await self.db.get_account(self.mode)
        return WalletBalances(wallet_address=self.mode.value, pusd=account["cash_usd"])

    async def _submit(
        self,
        market: MarketCandidate,
        orders: list[OrderRecord],
        books: list[OrderBookSnapshot],
        gas_reserve_usd: Number = 0,
    ) -> None:
        self._assert_mode()
        async with self.db.write_tx():
            if await reserve_orders(self.db, orders, market, self.settings):
                for order, book in zip(orders, books, strict=True):
                    await self._match(order, book, market, resting=False)

    async def _match(
        self, order: OrderRecord, book: OrderBookSnapshot, market: MarketCandidate, *, resting: bool
    ) -> None:
        buy = order.side == "BUY"
        limit = decimal(order.price)
        levels = book.asks if buy else book.bids
        remaining = decimal(order.requested_size) - decimal(order.filled_size)
        qty = notional = fees = Decimal(0)
        for level in levels:
            if level.price_dec > limit if buy else level.price_dec < limit:
                break
            if resting and self.mode == TradingMode.SHADOW and level.price_dec == limit:
                break  # A touch alone does not establish that the queue ahead traded out.
            if not resting and order.post_only:
                await save_order(self.db.conn, order, "rejected", "post_only_would_cross")
                return
            take = min(remaining - qty, level.size_dec)
            price = limit if resting else level.price_dec
            qty += take
            notional += take * price
            fees += fee_usd(take, price, market.fee_schedule, post_only=resting)
            if resting:
                level.size = float(level.size_dec - take)
            if qty == remaining:
                break
        if qty < remaining and order.order_type == "FOK":
            await save_order(self.db.conn, order, "rejected", "insufficient_depth_at_limit")
            return
        if qty:
            best = levels[0].price_dec
            slippage = 0 if resting else float(abs(notional / qty - best) * 10000 / best)
            await book_fill(
                self.db,
                order,
                market,
                qty,
                notional,
                fees,
                current_bid=book.best_bid or 0,
                slippage=slippage,
            )
            if self.mode == TradingMode.SHADOW:
                stamp = utc_now().isoformat()
                price = notional / qty
                await self.db.conn.execute(
                    """INSERT INTO order_markouts
                       (order_id,market_id,fill_price,mid_at_fill,recorded_at) VALUES (?,?,?,?,?)""",
                    (order.id, order.market_id, float(price), book.mid_price, stamp),
                )
                task = asyncio.create_task(self._record_markouts(order, price, stamp))
                self._markouts.add(task)
                task.add_done_callback(self._markouts.discard)
        status = "filled" if qty == remaining else ("partial" if order.filled_size else "open")
        await save_order(self.db.conn, order, status)

    async def _record_markouts(self, order: OrderRecord, price: Decimal, stamp: str) -> None:
        start = monotonic()
        for seconds in (10, 60, 300):
            await asyncio.sleep(max(0, start + seconds - monotonic()))
            try:
                book = await self.get_order_book(order.token_id)
                if book.spread is None or not is_fresh(book, self.settings.max_book_age_ms):
                    continue
                mid = book.mid_price
                bps = (decimal(mid) / price - 1) * (10000 if order.side == "BUY" else -10000)
                async with self.db.write_tx() as conn:
                    await conn.execute(
                        f"""UPDATE order_markouts SET mid_{seconds}s=?,
                            markout_60s_bps=COALESCE(?,markout_60s_bps)
                            WHERE order_id=? AND recorded_at=?""",
                        (mid, float(bps) if seconds == 60 else None, order.id, stamp),
                    )
            except Exception:
                await self.db.log_event(
                    "WARNING", "polymarket", f"Missing {seconds}s shadow markout.", mode=self.mode
                )

    async def reconcile(self) -> None:
        self._assert_mode()
        async with self._lock:
            rows = await self.db.list_orders(self.mode, statuses=["open", "partial"], limit=-1)
            books = {}
            for row in reversed(rows):
                order = OrderRecord.model_validate(row)
                market = await order_market(self.db, order)
                expired = order.expires_at is not None and order.expires_at <= utc_now()
                if not expired:
                    if order.token_id not in books:
                        books[order.token_id] = (
                            await self.get_order_book(order.token_id)
                        ).model_copy(deep=True)
                    book = books[order.token_id]
                    if not is_fresh(book, self.settings.max_book_age_ms):
                        continue
                    validate_book(book, market)
                async with self.db.write_tx() as conn:
                    current = await find_order(self.db, self.mode, order_id=order.id)
                    if current != order:
                        continue
                    if expired or (await self.db.get_engine_state())["state"] == "stopped":
                        await save_order(
                            conn, order, "cancelled", "expired" if expired else "stopped"
                        )
                    else:
                        if book.server_timestamp_ms is not None:
                            cur = await conn.execute(
                                """UPDATE runtime_settings SET value_json=json_set(value_json,'$.last_book_ms',?)
                                   WHERE key=? AND COALESCE(json_extract(value_json,'$.last_book_ms'),0) < ?""",
                                (
                                    book.server_timestamp_ms,
                                    context_key(order),
                                    book.server_timestamp_ms,
                                ),
                            )
                            if not cur.rowcount:
                                continue
                        await self._match(order, book, market, resting=True)

    async def cancel_order(self, order_id: str) -> bool:
        async with self._lock, self.db.write_tx() as conn:
            order = await find_order(self.db, self.mode, order_id=order_id)
            if not order or order.status not in CANCELLABLE:
                return False
            await save_order(conn, order, "cancelled")
            return True

    async def cancel_owned_orders(
        self, *, order_ids: set[str] | None = None
    ) -> dict[str, list[str]]:
        cancelled = []
        async with self._lock, self.db.write_tx() as conn:
            for row in await self.db.list_orders(self.mode, statuses=CANCELLABLE, limit=-1):
                if order_ids is not None and row["id"] not in order_ids:
                    continue
                order = OrderRecord.model_validate(row)
                await save_order(conn, order, "cancelled")
                cancelled.append(order.id)
        return {"cancelled": cancelled, "not_cancelled": []}
