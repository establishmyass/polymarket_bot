"""Authoritative dirty-slice SSE Hub shared by BotEngine, InboxService, and FastAPI."""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable, Mapping
from typing import Any

import orjson

log = logging.getLogger(__name__)

# Canonical 11 data slices + always-present "clock" slice = 12 total slices
DATA_SLICE_NAMES: tuple[str, ...] = (
    "engine",
    "account",
    "inbox",
    "positions",
    "orders",
    "exposure",
    "scan",
    "decisions",
    "wallet",
    "health",
    "log",
)

ALL_SLICE_NAMES: tuple[str, ...] = ("clock", *DATA_SLICE_NAMES)

SliceReader = Callable[[], Awaitable[Any]]


class Client:
    """Per-connection dirty-slice tracker storing slice names (never stale payloads)."""

    def __init__(self, names: Iterable[str]) -> None:
        self.dirty: set[str] = set(names)
        self.wake: asyncio.Event = asyncio.Event()


class Hub:
    """Wakes each open dashboard with the names of slices that changed. Data is read when sent.

    The queue holds names, not data, so it can't overflow or deliver stale figures.
    """

    def __init__(
        self,
        slices: Mapping[str, SliceReader],
        *,
        build: str = "dev",
        refresh: Iterable[str] = (),
        ping: float | None = None,
        heartbeat_seconds: float = 15.0,
        batch_delay_seconds: float = 0.25,
    ) -> None:
        self.slices: dict[str, SliceReader] = dict(slices)
        self.clients: set[Client] = set()
        self.build = build
        self.refresh: set[str] = set(refresh)
        effective_ping = heartbeat_seconds if ping is None else ping
        self.ping = max(0.05, float(effective_ping))
        self.heartbeat_seconds = self.ping
        self.batch_delay_seconds = max(0.0, float(batch_delay_seconds))
        self.closed = False
        self.snapshot_lock = asyncio.Lock()

    def changed(self, *names: str) -> None:
        """Mark named slices dirty across all connected SSE clients.

        With no names, wakes streams without marking slices dirty so they re-check
        session validity or shutdown state immediately.
        """
        if names:
            valid = [n for n in names if n in self.slices]
            if not valid:
                return
        else:
            valid = []
        for client in list(self.clients):
            if valid:
                client.dirty.update(valid)
            client.wake.set()

    def close(self) -> None:
        """End every stream immediately on shutdown instead of waiting for the next ping."""
        self.closed = True
        self.changed()

    def clock(self, failed: list[str]) -> dict[str, Any]:
        return {"now": time.time(), "build": self.build, "failed": failed}

    async def snapshot(
        self,
        names: Iterable[str] | None = None,
    ) -> tuple[dict[str, Any], list[str]]:
        """Read slices; one failing query must not blank the page."""
        out: dict[str, Any] = {}
        failed: list[str] = []
        targets = self.slices if names is None else names
        async with self.snapshot_lock:
            for name in targets:
                reader = self.slices.get(name)
                if reader is None:
                    continue
                try:
                    out[name] = await reader()
                except Exception:
                    log.exception("Dashboard slice %s failed", name)
                    failed.append(name)
        return out, failed

    async def stream(
        self,
        signed_in: Callable[[], bool],
    ) -> AsyncIterator[dict[str, Any]]:
        """Yield slice dictionaries: full snapshot first, then batched deltas + clock heartbeat."""
        client = Client(self.slices)  # everything is dirty at first -> message 1 is full snapshot
        self.clients.add(client)
        try:
            while signed_in() and not self.closed:
                names, client.dirty = client.dirty, set()
                client.wake.clear()  # clear before reading so concurrent mutations trigger next pass
                out, failed = await self.snapshot(sorted(names))
                if not signed_in() or self.closed:
                    break
                if failed:
                    client.dirty.update(failed)  # retry on next pass without killing stream
                yield out | {"clock": self.clock(failed)}
                if not signed_in() or self.closed:
                    break
                try:
                    await asyncio.wait_for(client.wake.wait(), self.ping)
                    if not self.closed and self.batch_delay_seconds > 0:
                        await asyncio.sleep(self.batch_delay_seconds)  # batch burst of changes
                except TimeoutError:
                    client.dirty.update(self.refresh)
        finally:
            self.clients.discard(client)


def format_sse_frame(payload: dict[str, Any], *, event: str = "message") -> bytes:
    """Serialize a slice payload into a valid UTF-8 Server-Sent Events frame."""
    encoded = orjson.dumps(payload, default=str)
    if event and event != "message":
        return b"event: " + event.encode("ascii") + b"\ndata: " + encoded + b"\n\n"
    return b"data: " + encoded + b"\n\n"
