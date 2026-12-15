"""SDK subscription lifetimes and best-first books. REST is authoritative on gaps."""

import asyncio
from collections.abc import Sequence

from polymarket import AsyncPublicClient, AsyncSecureClient
from polymarket.streams import MarketEvent, MarketSpec, OrderBookSequence, UserSpec

from polybot.models import MarketCandidate, OrderBookLevel, OrderBookSnapshot
from polybot.polymarket.book import (
    MarketBook,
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
                self._books.pop(data.asset_id, None)
                return True
            book = normalize_book(data)
            validate_book(book, market)
            self._books[data.asset_id] = book
            self._sequence[data.asset_id] = data.sequence
        elif event.type in ("tick_size_change", "market_resolved"):
            self._markets = {
                k: m for k, m in self._markets.items() if m.condition_id != data.condition_id
            }
            self.disconnect()
            return False
        elif event.type == "price_change":
            for change in data.price_changes:
                token = change.asset_id
                book = self._books.get(token)
                if book is None:
                    continue
                last, seq = self._sequence[token], change.sequence
                if (
                    data.condition_id != book.condition_id
                    or seq is None
                    or last
                    and (seq.epoch != last.epoch or seq.value != last.value + 1)
                ):
                    self.disconnect()
                    return False
                levels = book.bids if change.side == "BUY" else book.asks
                levels[:] = [item for item in levels if item.price_dec != change.price]
                if change.size:
                    levels.append(OrderBookLevel(price=change.price, size=change.size))
                    levels.sort(key=lambda item: item.price_dec, reverse=change.side == "BUY")
                book.server_timestamp_ms = timestamp_ms(data.timestamp)
                book.received_monotonic_ms = monotonic_ms()
                self._sequence[token] = seq
                validate_book(book)
        return True

    async def watch(self, markets: Sequence[MarketCandidate]) -> None:
        self._markets = {token: m for m in markets for token in (m.yes_token_id, m.no_token_id)}
        spec = MarketSpec(asset_ids=tuple(self._markets), custom_feature_enabled=True)
        while True:
            try:
                async with await self.public.subscribe(spec) as handle:
                    async for event in handle:
                        if getattr(handle, "dropped", 0) or not self.update(event):
                            break
            except Exception:
                # REST remains available while the websocket is disconnected.
                pass
            finally:
                self.disconnect()
            await asyncio.sleep(1)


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
