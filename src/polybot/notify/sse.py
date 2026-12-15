"""Dirty-slice SSE Hub matching UI-SPEC.md Appendix (full snapshot, 250ms batch, 15s clock)."""

from __future__ import annotations

import asyncio
import logging
import time
from collections.abc import AsyncIterator, Awaitable, Callable, Mapping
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

    def __init__(self, names: Any) -> None:
        self.dirty: set[str] = set(names)
        self.wake: asyncio.Event = asyncio.Event()


class Hub:
    """Wakes each open dashboard with the names of slices that changed. Data is read when sent."""

    def __init__(
        self,
        slices: Mapping[str, SliceReader],
        *,
        build: str = "dev",
        heartbeat_seconds: float = 15.0,
        batch_delay_seconds: float = 0.25,
    ) -> None:
        self.slices: dict[str, SliceReader] = dict(slices)
        self.clients: set[Client] = set()
        self.build = build
        self.heartbeat_seconds = max(0.05, float(heartbeat_seconds))
        self.batch_delay_seconds = max(0.0, float(batch_delay_seconds))

    def changed(self, *names: str) -> None:
        """Mark named slices dirty across all connected SSE clients."""
        valid = [n for n in names if n in self.slices]
        if not valid:
            return
        for client in list(self.clients):
            client.dirty.update(valid)
            client.wake.set()

    async def stream(
        self,
        signed_in: Callable[[], bool],
    ) -> AsyncIterator[dict[str, Any]]:
        """Yield slice dictionaries: full snapshot first, then batched deltas + clock heartbeat."""
        client = Client(self.slices)  # everything is dirty at first -> message 1 is full snapshot
        self.clients.add(client)
        try:
            while signed_in():
                names, client.dirty = client.dirty, set()
                client.wake.clear()  # clear before reading so concurrent mutations trigger next pass
                out: dict[str, Any] = {}
                failed: list[str] = []
                for name in sorted(names):
                    reader = self.slices.get(name)
                    if reader is None:
                        continue
                    try:
                        out[name] = await reader()
                    except Exception:
                        log.exception("slice %s failed", name)
                        failed.append(name)
                if failed:
                    client.dirty.update(failed)  # retry on next pass without killing stream
                yield out | {
                    "clock": {
                        "now": time.time(),
                        "build": self.build,
                        "failed": failed,
                    }
                }
                if not signed_in():
                    break
                try:
                    await asyncio.wait_for(client.wake.wait(), self.heartbeat_seconds)
                    if self.batch_delay_seconds > 0:
                        await asyncio.sleep(self.batch_delay_seconds)  # batch burst of changes
                except TimeoutError:
                    pass
        finally:
            self.clients.discard(client)


def format_sse_frame(payload: dict[str, Any], *, event: str = "message") -> bytes:
    """Serialize a slice payload into a valid UTF-8 Server-Sent Events frame."""
    encoded = orjson.dumps(payload, default=str)
    if event and event != "message":
        return b"event: " + event.encode("ascii") + b"\ndata: " + encoded + b"\n\n"
    return b"data: " + encoded + b"\n\n"
