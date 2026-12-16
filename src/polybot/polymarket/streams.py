"""SDK subscription lifetimes and best-first books. REST is authoritative on gaps."""

import asyncio
from collections.abc import Sequence

from polymarket import AsyncPublicClient, AsyncSecureClient
from polymarket.streams import MarketEvent, MarketSpec, OrderBookSequence, UserSpec

from polybot.models import MarketCandidate, OrderBookLevel, OrderBookSnapshot
from polybot.polymarket.book import (
    MarketBook,
    condition_key,
    decimal,
    is_fresh,
    monotonic_ms,
    normalize_book,
    timestamp_ms,
    validate_book,
)


class BookCache:
    def __init__(self, public_client: AsyncPublicClient, max_age_ms: int):
        self.public = public_client
        self.max_age_ms = max_age_ms
        self._books: dict[str, MarketBook] = {}
        self._sequence: dict[str, OrderBookSequence | None] = {}
        self._markets: dict[str, MarketCandidate] = {}
        self._assets: tuple[str, ...] = ()
        self._changed = asyncio.Event()

    def update_watch_set(self, asset_ids: Sequence[str]) -> None:
        assets = tuple(dict.fromkeys(asset_ids))
        if set(assets) != set(self._assets):
            self._assets = assets
            self._changed.set()
            for token in self._books.keys() - set(assets):
                self._discard(token)

    def _discard(self, token: str) -> None:
        self._books.pop(token, None)
        self._sequence.pop(token, None)

    def disconnect(self) -> None:
        self._books.clear()
        self._sequence.clear()

    async def get_order_book(self, token_id: str, *, fresh: bool = False) -> OrderBookSnapshot:
        cached = self._books.get(token_id)
        if not fresh and cached is not None and is_fresh(cached, self.max_age_ms):
            return cached.model_copy(deep=True)
        raw = await self.public.get_order_book(asset_id=token_id)
        book = raw if isinstance(raw, OrderBookSnapshot) else normalize_book(raw)
        if book.received_monotonic_ms is None:
            book = book.model_copy(update={"received_monotonic_ms": monotonic_ms()})
        if book.token_id != token_id:
            raise ValueError("wrong_order_book_asset")
        validate_book(book)
        return book

    def update(self, event: MarketEvent) -> bool:
        """Return False to request a fresh subscription after missing an update."""
        data = event.payload
        if event.type == "book":
            last, seq = self._sequence.get(data.asset_id), data.sequence
            if last and seq and seq.epoch == last.epoch and seq.value <= last.value:
                return True
            market = self._markets.get(data.asset_id)
            if market:
                data = data.model_copy(
                    update={
                        key: getattr(market, key)
                        for key in ("tick_size", "min_order_size", "neg_risk")
                        if getattr(data, key) is None
                    }
                )
            if data.min_order_size is None or data.tick_size is None or data.neg_risk is None:
                self._discard(data.asset_id)
                return True
            try:
                book = normalize_book(data)
                validate_book(book, market)
            except ValueError:
                self._discard(data.asset_id)
                return False
            self._books[data.asset_id] = book
            self._sequence[data.asset_id] = data.sequence
        elif event.type in ("tick_size_change", "market_resolved"):
            for token, book in list(self._books.items()):
                if condition_key(book.condition_id) == condition_key(data.condition_id):
                    self._discard(token)
                    self._markets.pop(token, None)
            return False
        elif event.type == "price_change":
            # SDK 0.24 normalizes empty legacy hashes to None. NEX uses the per-asset cursor.
            valid = True
            changed = set()
            for change in data.price_changes:
                token = change.asset_id
                book = self._books.get(token)
                if book is None:
                    continue
                last, seq = self._sequence[token], change.sequence
                if condition_key(data.condition_id) != condition_key(book.condition_id) or (
                    last and (not seq or seq.epoch != last.epoch or seq.value > last.value + 1)
                ):
                    self._discard(token)
                    valid = False
                    continue
                if last and seq.value <= last.value:
                    continue
                if (
                    not change.size.is_finite()
                    or change.size < 0
                    or not change.price.is_finite()
                    or not 0 < change.price < 1
                    or change.price % decimal(book.tick_size)
                ):
                    self._discard(token)
                    valid = False
                    continue
                levels = book.bids if change.side == "BUY" else book.asks
                levels[:] = [item for item in levels if item.price_dec != change.price]
                if change.size:
                    levels.append(OrderBookLevel(price=change.price, size=change.size))
                    levels.sort(key=lambda item: item.price_dec, reverse=change.side == "BUY")
                book.server_timestamp_ms = timestamp_ms(data.timestamp)
                book.received_monotonic_ms = monotonic_ms()
                self._sequence[token] = seq
                changed.add(token)
            for token in changed.intersection(self._books):
                try:
                    validate_book(self._books[token])
                except ValueError:
                    self._discard(token)
                    valid = False
            return valid
        return True

    async def _consume(self) -> None:
        spec = MarketSpec(asset_ids=self._assets, custom_feature_enabled=True)
        async with await self.public.subscribe(spec) as handle:
            async for event in handle:
                if getattr(handle, "dropped", 0) or not self.update(event):
                    return

    async def watch(self, markets: Sequence[MarketCandidate] = ()) -> None:
        if markets:
            self.set_markets(markets)
        while True:
            self._changed.clear()
            if not self._assets:
                await self._changed.wait()
                continue
            # The SDK handle is immutable. Interrupt a quiet stream as soon as discovery changes.
            stream = asyncio.create_task(self._consume())
            refresh = asyncio.create_task(self._changed.wait())
            try:
                await asyncio.wait((stream, refresh), return_when=asyncio.FIRST_COMPLETED)
            finally:
                stream.cancel()
                refresh.cancel()
                await asyncio.gather(stream, refresh, return_exceptions=True)
                self.disconnect()
            if not self._changed.is_set():
                await asyncio.sleep(1)

    def set_markets(self, markets: Sequence[MarketCandidate], extra: Sequence[str] = ()) -> None:
        self._markets = {token: m for m in markets for token in (m.yes_token_id, m.no_token_id)}
        self.update_watch_set((*self._markets, *extra))
        for token in self._books.keys() & self._markets.keys():
            try:
                validate_book(self._books[token], self._markets[token])
            except ValueError:
                self._discard(token)
                self._changed.set()


async def watch_user(
    client: AsyncSecureClient, condition_ids: Sequence[str], dirty: asyncio.Event
) -> None:
    """Coalesce stream events into reconciliations. Never book an unconfirmed stream fill."""
    spec = UserSpec(markets=condition_ids)
    while True:
        try:
            async with await client.subscribe(spec) as handle:
                dirty.set()
                async for _ in handle:
                    dirty.set()
        except Exception:
            pass
        finally:
            dirty.set()
        await asyncio.sleep(2)
