"""Shared public data and execution interface. Connecting to public data needs no key."""

import asyncio
from abc import ABC, abstractmethod
from collections.abc import Sequence
from uuid import uuid4

import httpx
from polymarket import AsyncPublicClient

from polybot.config import Settings
from polybot.db import Database
from polybot.models import (
    MarketCandidate,
    OrderBookSnapshot,
    OrderRecord,
    OrderSide,
    OutcomeSide,
    TradingMode,
    WalletBalances,
)
from polybot.polymarket.account import check_geoblock as check_geoblock
from polybot.polymarket.book import Number, quote_complementary_pair
from polybot.polymarket.discovery import asset_id, candidate, discover_markets, validate_tradable
from polybot.polymarket.execution import ACTIVE, order_intent
from polybot.polymarket.resolution import apply_uma_states, label_decisions
from polybot.polymarket.streams import BookCache


class PolymarketAdapter(ABC):
    mode: TradingMode

    def __init__(
        self, settings: Settings, db: Database, *, public_client: AsyncPublicClient | None = None
    ):
        self.settings, self.db = settings, db
        mode = TradingMode(settings.trading_mode)
        if mode.uses_real_funds == self.mode.uses_real_funds:
            self.mode = mode
        self._assert_mode()
        self.public = public_client or AsyncPublicClient()
        self._owns_public = public_client is None
        self.books = BookCache(self.public, settings.max_book_age_ms)
        self._lock = asyncio.Lock()
        self._book_task: asyncio.Task | None = None
        self._labels: asyncio.Task | None = None
        self.resolution_http: httpx.AsyncClient | None = None
        self._closing = False

    def _assert_mode(self) -> None:
        if self.settings.trading_mode != self.mode:
            raise PermissionError("Adapter trading mode mismatch")

    async def connect(self) -> None:
        self._assert_mode()
        await self.db.get_engine_state()
        if hasattr(self.public, "subscribe"):
            await self.start_streams([])
        if self._labels is None and hasattr(self.public, "get_token_references"):
            self._labels = asyncio.create_task(self._label_loop())

    async def _label_loop(self) -> None:
        while not self._closing:
            try:
                await label_decisions(self.db, self.public, http=self.resolution_http)
            except Exception:
                await self.db.log_event(
                    "WARNING", "polymarket", "Could not refresh resolution labels.", mode=self.mode
                )
            await asyncio.sleep(self.settings.wallet_sync_interval_seconds)

    async def discover_markets(self, limit: int | None = None) -> list[MarketCandidate]:
        markets = await discover_markets(
            self.public, self.settings.max_markets_per_scan if limit is None else limit
        )
        await apply_uma_states(self.db, markets)
        markets = [market for market in markets if market.accepting_orders]
        if hasattr(self.public, "subscribe"):
            await self.start_streams(markets)
        return markets

    async def get_market(self, market_id: str) -> MarketCandidate:
        raw = await self.public.get_market(id=market_id)
        if raw.id != market_id:
            raise ValueError("market_identity_changed")
        market = await candidate(self.public, raw, {})
        await apply_uma_states(self.db, [market])
        return market

    async def get_order_book(self, token_id: str, *, fresh: bool = False) -> OrderBookSnapshot:
        return await self.books.get_order_book(token_id, fresh=fresh)

    async def start_streams(self, markets: Sequence[MarketCandidate]) -> None:
        self._assert_mode()
        positions = await self.db.list_positions(self.mode, status="open")
        orders = await self.db.list_orders(self.mode, statuses=ACTIVE, limit=-1)
        self.books.set_markets(markets, [r["token_id"] for r in positions + orders])
        if not self._closing and (self._book_task is None or self._book_task.done()):
            self._book_task = asyncio.create_task(self.books.watch())

    async def _stop_streams(self) -> None:
        tasks = [task for task in (self._book_task, self._labels) if task]
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        self._book_task = self._labels = None
        self.books.disconnect()

    async def place_order(
        self,
        market: MarketCandidate,
        outcome: OutcomeSide | str,
        side: OrderSide | str,
        shares: Number,
        price: Number,
        *,
        post_only: bool = False,
        order_type: str = "FOK",
        position_id: str | None = None,
        client_intent_id: str | None = None,
        decision_id: int | None = None,
    ) -> OrderRecord:
        self._assert_mode()
        validate_tradable(market)
        outcome, side = OutcomeSide(outcome), OrderSide(side)
        async with self._lock:
            if self._closing:
                raise RuntimeError("Adapter is closing")
            book = await self.get_order_book(asset_id(market, outcome))
            order = order_intent(
                self.settings,
                market,
                book,
                outcome,
                side,
                shares,
                price,
                post_only=post_only,
                order_type=order_type,
                client_intent_id=client_intent_id or uuid4().hex,
                position_id=position_id,
                decision_id=decision_id,
            )
            orders = [order]
            await self._submit(market, orders, [book])
            return orders[0]

    async def execute_pair(
        self,
        market: MarketCandidate,
        target_shares: Number,
        *,
        gas_reserve_usd: Number,
        pair_id: str | None = None,
    ) -> tuple[OrderRecord, OrderRecord]:
        self._assert_mode()
        validate_tradable(market)
        if self.mode.uses_real_funds and not self.settings.enable_live_arb:
            raise PermissionError("Live arbitrage disabled")
        async with self._lock:
            if self._closing:
                raise RuntimeError("Adapter is closing")
            books = await asyncio.gather(
                *(self.get_order_book(asset_id(market, side), fresh=True) for side in OutcomeSide)
            )
            quote = quote_complementary_pair(
                *books,
                target_shares,
                market.fee_schedule,
                market.fee_schedule,
                self.settings.max_book_age_ms,
                self.settings.max_pair_skew_ms,
                gas_reserve_usd,
                min_net_edge_per_share=self.settings.min_net_arb_edge_per_share,
                market=market,
            )
            if not quote.feasible:
                raise ValueError(quote.reject_reason)
            pair_id = pair_id or uuid4().hex
            orders = [
                order_intent(
                    self.settings,
                    market,
                    book,
                    outcome,
                    OrderSide.BUY,
                    quote.target_shares,
                    leg.worst_price,
                    client_intent_id=f"{pair_id}:{outcome}",
                    pair_id=pair_id,
                )
                for book, outcome, leg in zip(
                    books, OutcomeSide, (quote.yes_quote, quote.no_quote), strict=True
                )
            ]
            await self._submit(market, orders, books, gas_reserve_usd)
            return orders[0], orders[1]

    @abstractmethod
    async def _submit(
        self,
        market: MarketCandidate,
        orders: list[OrderRecord],
        books: list[OrderBookSnapshot],
        gas_reserve_usd: Number = 0,
    ) -> None: ...

    @abstractmethod
    async def get_balances(self) -> WalletBalances: ...

    @abstractmethod
    async def reconcile(self) -> None: ...

    @abstractmethod
    async def cancel_order(self, order_id: str) -> bool: ...

    @abstractmethod
    async def cancel_owned_orders(
        self, *, order_ids: set[str] | None = None
    ) -> dict[str, list[str]]: ...

    async def stop(self) -> dict[str, list[str]]:
        self._assert_mode()
        await self.db.set_engine_state("stopped", reason="Operator stop")
        return await self.cancel_owned_orders()

    async def close(self) -> dict[str, list[str]]:
        self._closing = True
        await self._stop_streams()
        report = {"cancelled": [], "not_cancelled": []}
        try:
            if self.settings.cancel_open_orders_on_shutdown:
                report = await self.cancel_owned_orders()
        finally:
            if self._owns_public:
                await self.public.close()
        return report
