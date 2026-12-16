"""Web console server, CLI and deployment files.

Everything runs in-process on a temporary data directory. Nothing here signs, broadcasts
or opens a trading client: the live-mode tests use ``FakeTrader``.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import re
import shutil
import stat
import subprocess
import sys
import threading
import time
from collections.abc import AsyncIterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import httpx
import pytest
from eth_utils import to_checksum_address

from polybot import cli
from polybot.config import Settings
from polybot.security import hash_password, verify_password
from polybot.web.api import USDC_E
from polybot.web.app import CSP, create_app, load_assets

ROOT = Path(__file__).resolve().parents[1]
PASSWORD = "correct horse battery"
VERIFIER = hash_password(PASSWORD)
FUNDER = to_checksum_address("0x" + "5a" * 20)
FRIEND = to_checksum_address("0x" + "3c" * 20)
WRONG_CASE = next(FRIEND[:i] + FRIEND[i].swapcase() + FRIEND[i + 1:] for i in range(2, 42) if FRIEND[i].isalpha())
SLICES = {"clock", "engine", "account", "inbox", "positions", "orders", "exposure", "scan", "decisions", "wallet", "health", "log"}
PEER = ("203.0.113.7", 50000)


def make_settings(tmp_path: Path, **overrides: Any) -> Settings:
    values: dict[str, Any] = {
        "data_dir": str(tmp_path / "data"),
        "dashboard_username": "admin",
        "dashboard_password_hash": VERIFIER,
        "caddy_mode": "local",
        "public_origin": "http://127.0.0.1:8090",
        "forwarded_allow_ips": "10.0.0.2",
        "polymarket_funder_address": FUNDER,
    } | overrides
    if values.get("trading_mode") in {"live", "canary"}:
        values.setdefault("connection_mode", "allowlisted_eoa")
    return Settings(_env_file=None, **values)


class FakeTrader:
    """The trading side as the console sees it, recording what it was asked to do."""

    def __init__(self, rt: Any) -> None:
        self.rt = rt
        self.sent = 0
        self.cancelled: list[str] = []
        self.states: list[dict[str, Any]] = []
        self.ready = True

    async def start(self) -> None: ...
    async def stop(self) -> None: ...

    async def telemetry(self) -> dict[str, Any]:
        return {"heartbeats": {"scan": time.time()}, "next_scan_at": time.time() + 60, "scan_running": False}

    async def health(self) -> list[dict[str, Any]]:
        return [{"id": "engine", "name": "Trading engine", "state": "ok", "detail": "", "ms": None, "at": None, "testable": False}]

    async def test_connection(self, name: str) -> dict[str, Any]:
        raise KeyError(name)

    async def go_live_checks(self) -> list[dict[str, Any]]:
        return [{"id": "wallet", "label": "Wallet loaded", "ok": self.ready, "detail": ""}]

    async def inspect_account_readiness(self) -> dict[str, Any] | None:
        if self.rt.settings.connection_mode == "allowlisted_eoa":
            return {"connection_mode": "allowlisted_eoa", "geoblock_mode": "unrestricted", "country_code": "CH", "holder_address": FUNDER,
                    "can_buy": True, "can_sell": True, "can_withdraw": True}
        return None

    async def wallet(self) -> dict[str, Any]:
        return {"address": FUNDER, "signer": FUNDER, "wallet_type": "eoa", "pusd": 100.0, "usdce": 5.0, "usdc": 0.0, "pol": 2.0, "updated_at": time.time(), "eligibility_verified": True}

    async def check_destination(self, address: str) -> list[dict[str, Any]]:
        return [{"ok": True, "text": "Not a contract"}]

    async def request_scan(self) -> bool:
        return True

    async def cancel_orders(self, orders: list[dict[str, Any]]) -> list[dict[str, Any]]:
        self.cancelled += [o["id"] for o in orders]
        return []

    async def quote_close(self, position: dict[str, Any]) -> dict[str, Any]:
        return {"shares": position["shares"], "price": 0.6, "min_price": 0.58, "fee": 0.05, "proceeds": 5.95, "profit": 1.0}

    async def close_position(self, position: dict[str, Any], min_price: float) -> dict[str, Any]:
        return {"shares": position["shares"], "price": 0.6, "proceeds": 6.0}

    async def merge_pair(self, legs: list[dict[str, Any]]) -> dict[str, Any]:
        return {"pairs": 10, "proceeds": 10.0}

    async def send_withdrawal(self, withdrawal: dict[str, Any]) -> dict[str, Any]:
        self.sent += 1
        await asyncio.sleep(0.05)  # widen the window a double send would need
        return {"status": "sent", "tx_hash": "0x" + "ab" * 32}

    async def engine_state_changed(self, state: dict[str, Any]) -> None:
        self.states.append(state)

    async def settings_changed(self, changes: dict[str, Any]) -> None: ...
    async def switch_mode(self, mode: str, *, actor: str) -> int:
        return await self.rt.db.close_open_requests_for_mode_switch(
            self.rt.mode, actor=actor, new_mode=mode
        )


@contextlib.asynccontextmanager
async def running(settings: Settings, *, trader: bool = False, peer: tuple[str, int] = PEER) -> AsyncIterator[tuple[Any, httpx.AsyncClient]]:
    app = create_app(settings, trader_factory=FakeTrader if trader else None)
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app, client=peer)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            yield app, client


async def sign_in(client: httpx.AsyncClient) -> dict[str, str]:
    r = await client.post("/api/auth/login", json={"username": "admin", "password": PASSWORD})
    assert r.status_code == 200, r.text
    return {"X-CSRF-Token": r.json()["csrf_token"]}


async def first_event(app: Any, cookie: str) -> tuple[dict[bytes, bytes], dict[str, Any]]:
    """Open /api/events on the raw ASGI app, read the first message, then disconnect."""
    scope = {
        "type": "http", "asgi": {"version": "3.0"}, "http_version": "1.1", "method": "GET", "scheme": "http",
        "path": "/api/events", "raw_path": b"/api/events", "query_string": b"", "root_path": "",
        "headers": [(b"host", b"testserver"), (b"cookie", f"polybot_session={cookie}".encode())],
        "client": PEER, "server": ("testserver", 80),
    }
    sent: asyncio.Queue[dict[str, Any]] = asyncio.Queue()
    gone = asyncio.Event()

    async def receive() -> dict[str, Any]:
        await gone.wait()
        return {"type": "http.disconnect"}

    task = asyncio.create_task(app(scope, receive, sent.put))
    try:
        start = await asyncio.wait_for(sent.get(), 5)
        assert start["status"] == 200
        body = b""
        while b"data:" not in body or b"\n\n" not in body.split(b"data:", 1)[1]:
            body += (await asyncio.wait_for(sent.get(), 5)).get("body", b"")
    finally:
        gone.set()
        try:
            await asyncio.wait_for(task, 5)
        except TimeoutError:
            task.cancel()
    data = next(line[5:].strip() for line in body.decode().splitlines() if line.startswith("data:"))
    return dict(start["headers"]), json.loads(data)


async def seed_order(app: Any, oid: str = "o1") -> None:
    rt = app.state.rt
    await rt.db.create_order({
        "id": oid, "client_intent_id": f"intent-{oid}", "mode": rt.mode, "market_id": "m1", "token_id": "t1",
        "side": "BUY", "outcome": "YES", "price": 0.55, "requested_size": 10, "status": "open",
    })


async def seed_position(app: Any, pid: str = "p1", **extra: Any) -> None:
    rt = app.state.rt
    await rt.db.upsert_position({
        "id": pid, "mode": rt.mode, "market_id": "m1", "condition_id": "c1", "market_slug": "fed-cut",
        "question": "Will the Fed cut in January?", "outcome": "YES", "token_id": "t1", "shares": 10,
        "avg_entry_price": 0.5, "current_bid": 0.6, "cost_basis_usd": 5.0, **extra,
    })


# --- Public routes and headers ----------------------------------------------------------


async def test_public_shell_and_static_assets(tmp_path: Path) -> None:
    _, build = load_assets()
    async with running(make_settings(tmp_path)) as (_, client):
        r = await client.get("/")
        assert r.status_code == 200 and r.headers["cache-control"] == "no-cache"
        assert r.headers["content-security-policy"] == CSP and "require-trusted-types-for 'script'" in CSP
        assert r.headers["x-content-type-options"] == "nosniff" and r.headers["referrer-policy"] == "no-referrer"
        assert f'/static/{build}/js/app.js' in r.text and f'href="/static/{build}/icon.svg"' in r.text
        assert "{{BUILD}}" not in r.text and "csrf" not in r.text.lower() and "pbkdf2" not in r.text
        assert (await client.get("/healthz")).json()["ok"] is True

        for path, mime in {
            "js/app.js": "text/javascript; charset=utf-8", "css/app.css": "text/css; charset=utf-8",
            "fonts/B612-Regular.woff2": "font/woff2", "icon.svg": "image/svg+xml",
        }.items():
            r = await client.get(f"/static/{build}/{path}")
            assert r.status_code == 200 and r.headers["content-type"] == mime, path
            assert r.headers["cache-control"] == "public, max-age=31536000, immutable"
        assert (await client.get("/static/oldbuild/js/app.js")).headers["cache-control"] == "no-cache"
        for missing in (f"/static/{build}/nope.js", f"/static/{build}/index.html", "/docs", "/redoc", "/openapi.json"):
            assert (await client.get(missing)).status_code == 404, missing


PRIVATE = [
    ("POST", "/api/engine/resume"), ("POST", "/api/promotion/arm-canary"), ("GET", "/api/promotion/status"),
    ("GET", "/api/account"), ("POST", "/api/account/session-signer"), ("POST", "/api/account/verify"),
    ("POST", "/api/account/authorize-session"), ("POST", "/api/account/provision"),
    ("GET", "/api/account/bridge/assets"), ("POST", "/api/account/bridge/deposit"),
    ("POST", "/api/wallet/withdraw"), ("POST", "/api/wallet/init"), ("POST", "/api/ai/test"),
    ("GET", "/api/auth/me"), ("POST", "/api/auth/logout"), ("GET", "/api/events"), ("GET", "/api/overview"),
    ("POST", "/api/control/pause"), ("POST", "/api/control/resume"), ("POST", "/api/control/halt"), ("POST", "/api/control/scan"),
    ("GET", "/api/positions/p1/close-quote"), ("POST", "/api/positions/p1/close"), ("POST", "/api/positions/p1/merge"),
    ("DELETE", "/api/orders/o1"), ("GET", "/api/decisions"), ("GET", "/api/decisions/1"), ("GET", "/api/equity"),
    ("POST", "/api/actions/a1/resolve"), ("POST", "/api/withdrawals"), ("POST", "/api/withdrawals/w1/confirm"),
    ("POST", "/api/withdrawals/w1/reject"), ("GET", "/api/wallet/qr.svg"), ("GET", "/api/wallet/transactions"),
    ("GET", "/api/settings"), ("PUT", "/api/settings"), ("POST", "/api/mode"), ("POST", "/api/health/test"), ("GET", "/api/log"),
]


async def test_one_runtime_owns_the_data_directory(tmp_path: Path) -> None:
    async with running(make_settings(tmp_path)):
        with pytest.raises(RuntimeError, match="already in use"):
            async with running(make_settings(tmp_path)):
                pass
    async with running(make_settings(tmp_path)):
        pass


async def test_every_private_route_needs_a_session(tmp_path: Path) -> None:
    async with running(make_settings(tmp_path)) as (_, client):
        for method, path in PRIVATE:
            r = await client.request(method, path, json={})
            assert r.status_code == 401, (method, path, r.status_code)
            assert r.headers["cache-control"] == "no-store"


async def test_all_mutations_require_current_session_csrf_after_rotation(tmp_path: Path) -> None:
    async with running(make_settings(tmp_path)) as (app, client):
        old = await sign_in(client)
        cookie = client.cookies.get(app.state.rt.sessions.cookie_name)
        current = await sign_in(client)
        assert old != current and app.state.rt.sessions.verify_session_cookie(cookie) is None
        for method, path in PRIVATE:
            if method != "GET":
                response = await client.request(method, path, json={}, headers=old)
                assert response.status_code == 403, path


# --- Sign-in, CSRF and live data -------------------------------------------------------


async def test_login_csrf_and_overview(tmp_path: Path) -> None:
    async with running(make_settings(tmp_path)) as (_, client):
        assert (await client.get("/api/auth/session")).json() == {"signed_in": False}
        assert (await client.post("/api/auth/login", json={"username": "admin", "password": "nope"})).status_code == 401
        r = await client.post("/api/auth/login", json={"username": "admin", "password": PASSWORD})
        cookie = r.headers["set-cookie"].lower()
        assert "httponly" in cookie and "samesite=strict" in cookie and "path=/" in cookie and "secure" not in cookie
        csrf = {"X-CSRF-Token": r.json()["csrf_token"]}
        assert (await client.get("/api/auth/me")).json()["username"] == "admin"
        assert (await client.get("/api/auth/session")).json() == {"signed_in": True}

        overview = (await client.get("/api/overview")).json()
        assert set(overview) == SLICES
        assert overview["engine"]["mode"] == "paper" and overview["account"]["equity"] == pytest.approx(1000.0)
        assert overview["clock"]["failed"] == []

        assert (await client.post("/api/control/pause")).status_code == 403
        assert (await client.post("/api/control/pause", headers={"X-CSRF-Token": "forged"})).status_code == 403
        assert (await client.post("/api/control/pause", headers=csrf)).json()["state"] == "paused"

        assert (await client.post("/api/auth/logout", headers=csrf)).status_code == 200
        assert (await client.get("/api/auth/session")).json() == {"signed_in": False}
        assert (await client.get("/api/overview")).status_code == 401


async def test_cookie_is_secure_behind_https(tmp_path: Path) -> None:
    settings = make_settings(tmp_path, caddy_mode="host", public_origin="https://bot.test")
    async with running(settings) as (_, client):
        r = await client.post("/api/auth/login", json={"username": "admin", "password": PASSWORD})
        assert "secure" in r.headers["set-cookie"].lower()


async def test_events_send_every_slice_then_survive_a_failing_one(tmp_path: Path) -> None:
    async with running(make_settings(tmp_path)) as (app, client):
        await sign_in(client)
        cookie = client.cookies["polybot_session"]
        headers, message = await first_event(app, cookie)
        assert headers[b"content-type"].startswith(b"text/event-stream")
        assert headers[b"x-accel-buffering"] == b"no" and headers[b"cache-control"] == b"no-store"
        assert set(message) == SLICES and message["clock"]["failed"] == []

        async def boom() -> Any:
            raise RuntimeError("database is locked")

        app.state.rt.hub.slices["positions"] = boom
        _, message = await first_event(app, cookie)
        assert set(message) == SLICES - {"positions"} and message["clock"]["failed"] == ["positions"]
        overview = (await client.get("/api/overview")).json()
        assert "positions" not in overview and overview["clock"]["failed"] == ["positions"]


async def test_invalid_login_never_reflects_the_password_or_uses_a_weak_hash(tmp_path: Path) -> None:
    weak = VERIFIER.replace("$600000$", "$1000$")
    async with running(make_settings(tmp_path, dashboard_password_hash=weak)) as (_, client):
        login = await client.post("/api/auth/login", json={"password": PASSWORD})
        assert login.status_code == 503
        invalid = await client.post("/api/auth/login", json={"password": ["private-input"]})
        assert invalid.status_code == 422 and "private-input" not in invalid.text
        malformed = await client.post("/api/control/halt", content="{", headers={"Content-Type": "application/json"})
        assert malformed.status_code == 401


async def test_queued_login_attempts_cannot_bypass_the_ip_limit(tmp_path: Path, monkeypatch) -> None:
    async def wrong(*_):
        await asyncio.sleep(0.01)
        return False

    monkeypatch.setattr("polybot.web.api.verify_password_async", wrong)
    async with running(make_settings(tmp_path)) as (_, client):
        attempts = await asyncio.gather(*(
            client.post("/api/auth/login", json={"password": "wrong"}) for _ in range(16)
        ))
        assert [r.status_code for r in attempts].count(401) == 8
        assert [r.status_code for r in attempts].count(429) == 8


async def test_spoofed_forwarded_for_is_ignored_from_an_untrusted_peer(tmp_path: Path) -> None:
    async with running(make_settings(tmp_path)) as (app, client):
        for i in range(8):
            r = await client.post("/api/auth/login", json={"username": "admin", "password": "wrong"}, headers={"X-Forwarded-For": f"198.51.100.{i}"})
            assert r.status_code == 401
        r = await client.post("/api/auth/login", json={"username": "admin", "password": PASSWORD}, headers={"X-Forwarded-For": "198.51.100.99"})
        assert r.status_code == 429 and int(r.headers["retry-after"]) > 0

        # The trusted proxy's clients are told apart by X-Forwarded-For, so they are not locked out.
        proxy = httpx.AsyncClient(transport=httpx.ASGITransport(app=app, client=("10.0.0.2", 443)), base_url="http://testserver")
        async with proxy:
            r = await proxy.post("/api/auth/login", json={"username": "admin", "password": PASSWORD}, headers={"X-Forwarded-For": "192.0.2.50"})
            assert r.status_code == 200


# --- Engine control ----------------------------------------------------------------------


async def test_stop_cancels_orders_and_survives_a_restart(tmp_path: Path) -> None:
    settings = make_settings(tmp_path)
    async with running(settings) as (app, client):
        csrf = await sign_in(client)
        await seed_order(app)
        r = (await client.post("/api/control/halt", headers=csrf)).json()
        assert r == {"state": "stopped", "cancelled": 1, "not_cancelled": []}
        assert (await client.get("/api/overview")).json()["orders"] == []
    async with running(make_settings(tmp_path)) as (_, client):
        csrf = await sign_in(client)
        engine = (await client.get("/api/overview")).json()["engine"]
        assert engine["state"] == "stopped" and engine["reason"] == "You stopped trading"
        assert (await client.post("/api/control/resume", headers=csrf)).json()["state"] == "running"  # paper: no password


async def test_live_stop_goes_through_the_trader_and_resume_needs_the_password(tmp_path: Path) -> None:
    async with running(make_settings(tmp_path, trading_mode="live"), trader=True) as (app, client):
        csrf = await sign_in(client)
        await seed_order(app)
        r = (await client.post("/api/control/halt", headers=csrf)).json()
        assert r["cancelled"] == 1 and app.state.rt.trader.cancelled == ["o1"]
        assert app.state.rt.trader.states[-1]["state"] == "stopped"
        assert (await client.post("/api/control/pause", headers=csrf)).status_code == 409
        assert (await app.state.rt.db.get_engine_state())["state"] == "stopped"
        assert (await client.post("/api/control/resume", headers=csrf, json={"password": "nope"})).status_code == 403
        assert (await client.post("/api/control/resume", headers=csrf, json={"password": PASSWORD})).status_code == 409
        assert (await app.state.rt.db.get_engine_state())["state"] == "stopped"
        app.state.rt.settings.enforce_shadow_promotion_gate = False
        assert (await client.post("/api/control/resume", headers=csrf, json={"password": PASSWORD})).json()["state"] == "running"
        assert (await client.post("/api/control/scan", headers=csrf)).json() == {"ok": True}


async def test_live_stop_without_an_engine_reports_what_is_still_open(tmp_path: Path) -> None:
    async with running(make_settings(tmp_path, trading_mode="live")) as (app, client):
        csrf = await sign_in(client)
        await seed_order(app)
        r = (await client.post("/api/control/halt", headers=csrf)).json()
        assert r["state"] == "stopped" and r["cancelled"] == 0 and r["not_cancelled"][0]["id"] == "o1"
        assert (await client.post("/api/control/scan", headers=csrf)).status_code == 503

    with pytest.raises(RuntimeError, match="Open live orders remain"):
        async with running(make_settings(tmp_path)):
            pass
    async with running(make_settings(tmp_path, trading_mode="live")) as (app, _client):
        assert (await app.state.rt.db.get_engine_state())["state"] == "stopped"
        assert (await app.state.rt.open_orders())[0]["id"] == "o1"


# --- Withdrawals -------------------------------------------------------------------------


async def test_three_simultaneous_confirms_send_once(tmp_path: Path) -> None:
    async with running(make_settings(tmp_path, trading_mode="live"), trader=True) as (app, client):
        csrf = await sign_in(client)
        w = (await client.post("/api/withdrawals", headers=csrf, json={"to": FRIEND, "amount": "12.5"})).json()
        assert w["status"] == "pending" and w["token"] == "USDC.e" and w["to"] == FRIEND
        results = await asyncio.gather(*(
            client.post(f"/api/withdrawals/{w['id']}/confirm", headers=csrf, json={"password": PASSWORD}) for _ in range(3)
        ))
        assert sorted(r.status_code for r in results) == [200, 409, 409]
        assert app.state.rt.trader.sent == 1
        done = next(r.json() for r in results if r.status_code == 200)
        assert done["status"] == "sent" and done["tx"] == "0x" + "ab" * 32
        account = (await client.get("/api/overview")).json()["account"]
        # A submission acknowledgement is not a finalized token transfer.
        assert account["withdrawn"] == 0


async def test_stop_is_not_queued_behind_a_claimed_withdrawal(tmp_path: Path) -> None:
    async with running(make_settings(tmp_path, trading_mode="live"), trader=True) as (app, client):
        csrf = await sign_in(client)
        pending = await client.post("/api/withdrawals", headers=csrf, json={"to": FRIEND, "amount": 1})
        started, release = asyncio.Event(), asyncio.Event()

        async def blocked(_row):
            started.set()
            await release.wait()
            return {"status": "sent", "tx_hash": "fixture"}

        app.state.rt.trader.send_withdrawal = blocked
        confirm = asyncio.create_task(client.post(
            f"/api/withdrawals/{pending.json()['id']}/confirm", headers=csrf, json={"password": PASSWORD}
        ))
        try:
            await asyncio.wait_for(started.wait(), timeout=3)
            stop = await asyncio.wait_for(client.post("/api/control/halt", headers=csrf), timeout=2)
            assert stop.json()["state"] == "stopped"
        finally:
            release.set()
            await confirm


async def test_two_distinct_previews_cannot_overdraw_the_paper_account(tmp_path: Path) -> None:
    async with running(make_settings(tmp_path)) as (app, client):
        csrf = await sign_in(client)
        drafts = [
            (await client.post("/api/withdrawals", headers=csrf, json={"to": FRIEND, "amount": "750"})).json()
            for _ in range(2)
        ]
        await asyncio.gather(*(
            client.post(f"/api/withdrawals/{w['id']}/confirm", headers=csrf) for w in drafts
        ))
        account = await app.state.rt.db.get_account("paper")
        assert account["cash_usd"] == 250 and account["total_withdrawn_usd"] == 750
        rows = await app.state.rt.db.list_withdrawals("paper")
        assert sorted(row["status"] for row in rows) == ["confirmed", "failed"]


async def test_two_previews_of_one_profit_card_share_one_confirmation(tmp_path: Path) -> None:
    async with running(make_settings(tmp_path)) as (app, client):
        csrf = await sign_in(client)
        db = app.state.rt.db
        await db.update_account_balances("paper", cash_usd=1020.0)
        await db.create_action_request({
            "id": "profit", "mode": "paper", "kind": "PROFIT_AVAILABLE",
            "title": "Profit available", "amount_usd": 20,
        })
        draft = {"to": FRIEND, "amount": "20", "action_id": "profit"}
        oversized = await client.post("/api/withdrawals", headers=csrf, json=draft | {"amount": "21"})
        assert oversized.status_code == 422
        ids = [
            (await client.post("/api/withdrawals", headers=csrf, json=draft)).json()["id"]
            for _ in range(2)
        ]
        results = await asyncio.gather(*(
            client.post(f"/api/withdrawals/{wid}/confirm", headers=csrf) for wid in ids
        ))
        assert sorted(r.status_code for r in results) == [200, 409]
        assert (await db.get_account("paper"))["total_withdrawn_usd"] == 20
        assert not await db.list_open_action_requests("paper")


async def test_paper_confirm_moves_simulated_money_once(tmp_path: Path) -> None:
    async with running(make_settings(tmp_path)) as (_, client):
        csrf = await sign_in(client)
        w = (await client.post("/api/withdrawals", headers=csrf, json={"to": FRIEND.lower(), "amount": "100"})).json()
        assert any("without a checksum" in c["text"] for c in w["checks"])
        results = await asyncio.gather(*(client.post(f"/api/withdrawals/{w['id']}/confirm", headers=csrf) for _ in range(3)))
        assert sorted(r.status_code for r in results) == [200, 409, 409]
        account = (await client.get("/api/overview")).json()["account"]
        assert account["cash"] == pytest.approx(900.0) and account["invested"] == pytest.approx(900.0)


@pytest.mark.parametrize(("to", "amount", "words"), [
    ("0x1234", "1", "not a Polygon address"),
    (WRONG_CASE, "1", "characters in that address are wrong"),
    ("0x" + "0" * 40, "1", "zero address"),
    (FUNDER, "1", "own address"),
    (USDC_E, "1", "contract"),
    (FRIEND, "5000", "more than"),
    (FRIEND, "-1", ""),
])
async def test_withdrawal_drafts_refuse_bad_destinations(tmp_path: Path, to: str, amount: str, words: str) -> None:
    async with running(make_settings(tmp_path)) as (_, client):
        csrf = await sign_in(client)
        r = await client.post("/api/withdrawals", headers=csrf, json={"to": to, "amount": amount})
        assert r.status_code == 422, r.text
        assert words in json.dumps(r.json())


async def test_expired_and_cross_mode_withdrawals_are_refused(tmp_path: Path) -> None:
    async with running(make_settings(tmp_path, trading_mode="live"), trader=True) as (app, client):
        csrf = await sign_in(client)
        late = (await client.post("/api/withdrawals", headers=csrf, json={"to": FRIEND, "amount": "1"})).json()
        await app.state.rt.execute("UPDATE withdrawals SET expires_at = '2000-01-01T00:00:00+00:00' WHERE id = ?", late["id"])
        r = await client.post(f"/api/withdrawals/{late['id']}/confirm", headers=csrf, json={"password": PASSWORD})
        assert r.status_code == 410
        assert (await app.state.rt.db.get_withdrawal(late["id"]))["status"] == "expired"

        live = (await client.post("/api/withdrawals", headers=csrf, json={"to": FRIEND, "amount": "1"})).json()
        assert (await client.post("/api/mode", headers=csrf, json={"mode": "paper", "password": PASSWORD})).json()["mode"] == "paper"
        r = await client.post(f"/api/withdrawals/{live['id']}/confirm", headers=csrf)
        assert r.status_code == 409 and "live mode" in r.json()["detail"]
        assert app.state.rt.trader.sent == 0
        assert (await app.state.rt.db.get_withdrawal(live["id"]))["status"] == "expired"


async def test_qr_requires_a_verified_live_holder_and_has_a_white_background(tmp_path: Path) -> None:
    async with running(make_settings(tmp_path)) as (_, client):
        await sign_in(client)
        assert (await client.get("/api/wallet/qr.svg")).status_code == 409
        assert (await client.get("/api/overview")).json()["wallet"]["address"] is None
    async with running(make_settings(tmp_path / "live", trading_mode="live"), trader=True) as (_, client):
        await sign_in(client)
        r = await client.get("/api/wallet/qr.svg")
        assert r.status_code == 200 and r.headers["content-type"].startswith("image/svg+xml")
        assert "#fff" in r.text


# --- Inbox, settings, mode ---------------------------------------------------------------


async def test_profit_request_can_be_compounded_once(tmp_path: Path) -> None:
    async with running(make_settings(tmp_path)) as (app, client):
        csrf = await sign_in(client)
        rt = app.state.rt
        for aid, mode in (("a1", "paper"), ("a2", "live")):
            await rt.db.create_action_request({"id": aid, "mode": mode, "kind": "PROFIT_AVAILABLE", "title": "Profit ready", "amount_usd": 60.0})
        inbox = (await client.get("/api/overview")).json()["inbox"]
        assert [i["id"] for i in inbox] == ["a1"]
        assert (await client.post("/api/actions/a1/resolve", headers=csrf, json={"action": "compound"})).json()["status"] == "compounded"
        assert (await client.post("/api/actions/a1/resolve", headers=csrf, json={"action": "dismiss"})).status_code == 409
        assert (await client.post("/api/actions/a2/resolve", headers=csrf, json={"action": "dismiss"})).status_code == 409
        baseline = (await rt.rows("SELECT profit_baseline_usd AS b FROM accounts WHERE mode = 'paper'"))[0]["b"]
        assert baseline >= 60.0


async def test_settings_are_masked_diffed_and_kept(tmp_path: Path) -> None:
    credential = "dummy model credential"
    async with running(make_settings(tmp_path, llm_primary_api_key=credential)) as (_, client):
        csrf = await sign_in(client)
        s = (await client.get("/api/settings")).json()
        assert credential not in json.dumps(s) and s["mutable"]["max_trade_usd"] == 25.0
        r = (await client.put("/api/settings", headers=csrf, json={"changes": {"max_trade_usd": 30}})).json()
        assert r["changed"] == [{"key": "max_trade_usd", "old": 25.0, "new": 30.0}]
        assert (await client.put("/api/settings", headers=csrf, json={"changes": {"polygon_rpc_url": "https://evil.test"}})).status_code == 422
        assert (await client.put("/api/settings", headers=csrf, json={"changes": {"max_trade_usd": -1}})).status_code == 422
    async with running(make_settings(tmp_path)) as (_, client):
        await sign_in(client)
        assert (await client.get("/api/settings")).json()["mutable"]["max_trade_usd"] == 30.0


async def test_loosening_a_live_limit_needs_the_password(tmp_path: Path) -> None:
    async with running(make_settings(tmp_path, trading_mode="live"), trader=True) as (_, client):
        csrf = await sign_in(client)
        assert (await client.put("/api/settings", headers=csrf, json={"changes": {"max_trade_usd": 50}})).status_code == 403
        assert (await client.put("/api/settings", headers=csrf, json={"changes": {"max_trade_usd": 10}})).status_code == 200
        r = await client.put("/api/settings", headers=csrf, json={"changes": {"max_trade_usd": 50}, "password": PASSWORD})
        assert r.json()["changed"][0]["new"] == 50.0


async def test_going_live_needs_password_checklist_and_closes_paper_requests(tmp_path: Path) -> None:
    async with running(make_settings(tmp_path)) as (_, client):
        csrf = await sign_in(client)
        assert (await client.post("/api/mode", headers=csrf, json={"mode": "live", "password": PASSWORD})).status_code == 409  # no engine
    # The shadow promotion gate has its own tests in test_v030_web_cli.py; this one covers the v0.2 checklist.
    async with running(make_settings(tmp_path, enforce_shadow_promotion_gate=False, connection_mode="allowlisted_eoa"), trader=True) as (app, client):
        csrf = await sign_in(client)
        await app.state.rt.db.create_action_request({"id": "a1", "mode": "paper", "kind": "ADD_GAS", "title": "Add POL"})
        assert (await client.post("/api/mode", headers=csrf, json={"mode": "live", "password": "nope"})).status_code == 403
        app.state.rt.trader.ready = False
        assert (await client.post("/api/mode", headers=csrf, json={"mode": "live", "password": PASSWORD})).status_code == 409
        app.state.rt.trader.ready = True
        await app.state.rt.db.log_event("INFO", "withdrawals", "paper-only withdrawal")
        r = (await client.post("/api/mode", headers=csrf, json={"mode": "live", "password": PASSWORD})).json()
        assert r == {"mode": "live", "closed_requests": 1}
        overview = (await client.get("/api/overview")).json()
        assert overview["engine"]["mode"] == "live" and overview["inbox"] == []
        assert "paper-only withdrawal" not in str(overview["log"])
        assert "paper-only withdrawal" not in (await client.get("/api/log")).text
    # TRADING_MODE=paper in .env wins over the saved switch: a restart never goes live by itself.
    async with running(make_settings(tmp_path)) as (_, client):
        await sign_in(client)
        assert (await client.get("/api/overview")).json()["engine"]["mode"] == "paper"


# --- Positions, orders, decisions, equity, log -------------------------------------------


async def test_close_blocks_reentry_and_merge_and_cancel(tmp_path: Path) -> None:
    async with running(make_settings(tmp_path), trader=True) as (app, client):
        csrf = await sign_in(client)
        rt = app.state.rt
        await seed_position(app)
        quote = (await client.get("/api/positions/p1/close-quote")).json()
        assert quote["min_price"] == 0.58
        r = await client.post("/api/positions/p1/close", headers=csrf, json={"min_price": quote["min_price"], "block_reentry": True})
        assert r.json()["proceeds"] == 6.0 and await rt.db.is_market_blocked("m1", "paper")
        assert (await client.post("/api/positions/nope/close", headers=csrf, json={"min_price": 0.5})).status_code == 404

        await seed_position(app, "p2", pair_id="pair1", strategy="arb")
        await seed_position(app, "p3", pair_id="pair1", strategy="arb", outcome="NO", token_id="t2")
        rows = (await client.get("/api/overview")).json()["positions"]
        assert [p["kind"] for p in rows if p["id"] == "pair1"] == ["pair"]
        assert (await client.post("/api/positions/p2/merge", headers=csrf)).json()["pairs"] == 10

        await seed_order(app, "o9")
        assert (await client.delete("/api/orders/o9", headers=csrf)).json() == {"ok": True, "id": "o9"}
        assert rt.trader.cancelled == ["o9"]


async def test_decisions_use_the_side_bought_and_equity_separates_flows(tmp_path: Path) -> None:
    async with running(make_settings(tmp_path)) as (app, client):
        await sign_in(client)
        db = app.state.rt.db
        trace = {"side": "NO", "book": {"bid": 0.70, "ask": 0.715}, "prob": {"raw": 0.80, "used": 0.78}, "costs": {"fee": 0.01, "slippage": 0.004},
                 "kelly": {"full": 0.2, "fraction": 0.25, "bankroll": 1000, "uncapped": 50, "stake": 25, "capped_by": "MAX_TRADE_USD"},
                 "checks": [{"id": "spread", "value": 0.015, "limit": 0.06, "ok": True}], "min_edge": 0.04}
        did = await db.insert_ai_decision({
            "mode": "paper", "market_id": "m1", "question": "Will it rain?", "market_price_yes": 0.29, "raw_ai_prob_yes": 0.2,
            "calibrated_ai_prob_yes": 0.22, "net_edge": 0.051, "kelly_stake_usd": 25, "recommended_action": "BUY_NO",
            "trace": trace, "rationale": {"why_bullets": [{"text": "Dry front", "sources": [1, 7]}]},
            "sources": [{"id": 1, "title": "Forecast", "url": "https://weather.test/a", "source": "Met"}],
        })
        await db.insert_ai_decision({"mode": "paper", "market_id": "m2", "question": "Skip me", "market_price_yes": 0.5, "skip_code": "wide_spread"})
        listed = (await client.get("/api/decisions")).json()
        assert [d["q"] for d in listed] == ["Skip me", "Will it rain?"]
        assert listed[0]["why"] == "Spread too wide." and listed[0]["traded"] is False
        assert not listed[1]["traded"] and "Bought" not in listed[1]["action"]
        await db.create_order({
            "id": "resting", "client_intent_id": "resting", "decision_id": did, "mode": "paper",
            "market_id": "m1", "token_id": "42", "side": "BUY", "outcome": "NO", "price": 0.70,
            "requested_size": 10, "status": "open",
        })
        assert (await client.get("/api/decisions?outcome=traded")).json() == []
        assert (await client.get(f"/api/decisions/{did}")).json()["action"] == "Resting NO"
        await db.update_order_status("resting", "filled", filled_size=10)
        assert [d["id"] for d in (await client.get("/api/decisions?outcome=traded")).json()] == [did]
        d = (await client.get(f"/api/decisions/{did}")).json()
        assert (d["side"], d["action"], d["ask"], d["ai"], d["raw"]) == ("NO", "Bought NO", 0.715, 0.78, 0.80)
        assert d["kelly"]["capped_by"] == "MAX_TRADE_USD" and d["sources"][0]["id"] == 1
        assert (await client.get("/api/decisions/99999")).status_code == 404

        for i, (equity, flows) in enumerate(((1000, 0), (1010, 0), (1060, 50))):
            await db.record_equity_snapshot("paper", cash_usd=equity, positions_usd=0, total_equity_usd=equity, net_flows_usd=flows,
                                            created_at=f"2026-12-15T0{i}:00:00+00:00")
        eq = (await client.get("/api/equity?range=all")).json()
        assert [p["invested"] for p in eq["points"]] == [1000, 1000, 1050] and len(eq["points"]) <= 300
        assert (await client.get("/api/equity?range=1y")).status_code == 422

        log = (await client.get("/api/log?limit=5")).json()
        assert log and log[0]["message"] == "Signed in" and log[0]["actor"] == "admin"


async def test_connection_test_is_named_not_a_url(tmp_path: Path) -> None:
    async with running(make_settings(tmp_path)) as (_, client):
        csrf = await sign_in(client)
        r = (await client.post("/api/health/test", headers=csrf, json={"name": "database"})).json()
        assert r["state"] == "ok" and "wal" in r["detail"]
        assert (await client.post("/api/health/test", headers=csrf, json={"name": "https://evil.test"})).status_code == 404


# --- CLI ---------------------------------------------------------------------------------


def run_cli(*args: str, cwd: Path, env: dict[str, str] | None = None, stdin: str | None = None) -> subprocess.CompletedProcess[str]:
    base = {k: v for k, v in os.environ.items() if k.lower() not in Settings.model_fields}
    return subprocess.run([sys.executable, "-m", "polybot.cli", *args], cwd=cwd, env=base | (env or {}),
                          input=stdin, capture_output=True, text=True, timeout=120)


def test_doctor_exits_zero_in_paper_mode_offline(tmp_path: Path) -> None:
    run = run_cli("doctor", "--offline", cwd=tmp_path, env={"DATA_DIR": str(tmp_path / "data")})
    assert run.returncode == 0, run.stdout + run.stderr
    assert "Web console files" in run.stdout and "[ off] Live trading keys" in run.stdout
    assert not (tmp_path / "data").exists()  # doctor changes nothing


def test_doctor_network_failures_are_warnings_in_paper_and_fatal_in_live(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    async def down(name: str, settings: Settings, db: Any = None, **_: Any) -> dict[str, Any]:
        return {"id": name, "name": name, "state": "fail", "detail": "ConnectError", "ms": 1, "at": time.time(), "testable": True}

    monkeypatch.setattr("polybot.web.api.probe", down)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("DATA_DIR", str(tmp_path / "data"))
    monkeypatch.setenv("DASHBOARD_PASSWORD_HASH", hash_password(PASSWORD))
    assert cli.main(["doctor"]) == 0
    monkeypatch.setenv("TRADING_MODE", "live")
    capsys.readouterr()
    assert cli.main(["doctor", "--json"]) == 1
    status = {c["name"]: c["status"] for c in json.loads(capsys.readouterr().out)["components"]}
    assert status["polygon_rpc"] == "fail" and status["Live trading keys"] == "fail"


def test_doctor_json_names_fatal_problems(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("DATA_DIR", str(tmp_path / "data"))
    monkeypatch.setenv("TRADING_MODE", "live")
    monkeypatch.setenv("DASHBOARD_PASSWORD_HASH", "not-a-hash")
    assert cli.main(["doctor", "--offline", "--json"]) == 1
    report = json.loads(capsys.readouterr().out)
    status = {c["name"]: c["status"] for c in report["components"]}
    assert report["ok"] is False and status["Dashboard password"] == "fail" and status["Live trading keys"] == "fail"


def test_access_log_lines_survive_redaction(capsys: pytest.CaptureFixture[str]) -> None:
    import logging.config

    from polybot.config import install_log_redaction
    from polybot.main import log_config

    logging.config.dictConfig(log_config())
    install_log_redaction(Settings(_env_file=None, dashboard_password="hunter2-secret"), ["uvicorn.access"])
    logging.getLogger("uvicorn.access").info('%s - "%s %s HTTP/%s" %d', "192.0.2.1:5000", "GET", "/api/log?x=hunter2-secret", "1.1", 200)
    out, err = capsys.readouterr()
    assert '"GET /api/log' in out and "hunter2-secret" not in out
    assert "Logging error" not in err


def test_hash_password_from_stdin(tmp_path: Path) -> None:
    run = run_cli("hash-password", "--password-stdin", cwd=tmp_path, stdin=f"{PASSWORD}\n")
    verifier = run.stdout.strip()
    assert run.returncode == 0 and verifier.startswith("pbkdf2_sha256$600000$")
    assert verify_password(PASSWORD, verifier) and PASSWORD not in run.stdout + run.stderr
    assert run_cli("hash-password", "--password-stdin", cwd=tmp_path, stdin="short\n").returncode == 1


def test_init_wallet_refuses_a_symlinked_parent_without_chmod(tmp_path: Path) -> None:
    parent = tmp_path / "shared"
    parent.mkdir()
    parent.chmod(0o755)
    link = tmp_path / "link"
    link.symlink_to(parent)
    result = run_cli("init-wallet", "--keystore", str(link / "wallet.json"), cwd=tmp_path)
    assert result.returncode != 0
    assert stat.S_IMODE(parent.stat().st_mode) == 0o755
    assert not list(parent.iterdir())


def test_init_wallet_writes_private_files_and_never_overwrites(tmp_path: Path) -> None:
    keystore = tmp_path / "keys" / "wallet.json"
    run = run_cli("init-wallet", "--keystore", str(keystore), cwd=tmp_path, env={"DATA_DIR": str(tmp_path / "data")})
    assert run.returncode == 0, run.stderr
    password = keystore.with_name("wallet.password")
    assert stat.S_IMODE(keystore.parent.stat().st_mode) == 0o700
    assert stat.S_IMODE(keystore.stat().st_mode) == 0o600 and stat.S_IMODE(password.stat().st_mode) == 0o600
    address = json.loads(keystore.read_text())["address"]
    assert to_checksum_address("0x" + address.removeprefix("0x")) in run.stdout and "Private key" not in run.stdout
    again = run_cli("init-wallet", "--keystore", str(keystore), cwd=tmp_path, env={"DATA_DIR": str(tmp_path / "data")})
    assert again.returncode == 1 and json.loads(keystore.read_text())["address"] == address


# --- Deployment --------------------------------------------------------------------------


@pytest.mark.parametrize("script", ["setup.sh", "install.sh"])
def test_deployment_script(script: str) -> None:
    subprocess.run(["bash", "-n", ROOT / script], check=True)
    assert os.access(ROOT / script, os.X_OK)


def test_private_notes_absent() -> None:
    notes = [name for name in (ROOT / ".gitignore").read_text().splitlines() if name.endswith(".md")]
    assert len(notes) >= 3
    assert all(not os.path.lexists(ROOT / name) for name in notes)


@pytest.fixture
def installer(tmp_path: Path) -> dict[str, str]:
    """Expose only safe local commands, even when tests run as root on a real server."""
    tools = tmp_path / "bin"
    tools.mkdir()
    for name in (
        "awk", "bash", "cat", "chmod", "cp", "dirname", "env", "find", "head", "ls", "mkdir",
        "install", "mktemp", "mv", "od", "python3", "readlink", "realpath", "rm", "sed", "sort",
        "stat", "tail", "tee", "test", "tr",
    ):
        (tools / name).symlink_to(shutil.which(name))

    def stub(name: str, body: str) -> None:
        path = tools / name
        path.write_text("#!/bin/bash\nset -eu\n" + body + "\n")
        path.chmod(0o700)

    stub("grep", '[[ $* == *"/etc/os-release" ]] || exec /usr/bin/grep "$@"')
    stub("dpkg-query", "echo installed")
    stub("id", "echo 1000")
    stub("getent", "echo /usr/sbin/nologin")
    stub("chown", "exit 0")
    stub("curl", '[[ $* == *"http://127.0.0.1:"*"/healthz" ]]; echo "${HEALTH_STATUS:-200}"')
    stub("sudo", '[[ $1 == -n ]]; shift; exec "$@"')
    stub("sleep", "exit 0")
    stub("systemctl", 'echo "$*" >>"$HOME/services.log"')
    stub("git", """
        echo "$*" >>"$HOME/git.log"
        case "$1" in
            clone)
                [[ $* == "clone --branch master -- https://github.com/establishmyass/polymarket_bot.git $INSTALL_DIR" ]]
                mkdir -p "$INSTALL_DIR/.git"
                cp -r "$SOURCE"/{setup.sh,.env.example,deploy} "$INSTALL_DIR/"
                sed -i "s|/etc/caddy|$HOME/etc/caddy|g" "$INSTALL_DIR/setup.sh" ;;
            remote) echo https://github.com/establishmyass/polymarket_bot.git ;;
            fetch|ls-files|ls-tree|show-ref|checkout|reset) ;;
            *) exit 2 ;;
        esac
    """)
    stub("docker", """
        echo "$*" >>"$HOME/docker.log"
        case "$1" in
            build|compose) ;;
            run) if [[ $2 == -d ]]; then echo peer; else exec "$PYTHON" -m polybot.cli hash-password --password-stdin; fi ;;
            port) echo "127.0.0.1:$PEER_PORT" ;;
            rm) ;;
            *) exit 2 ;;
        esac
    """)
    return {
        "HOME": str(tmp_path), "PATH": str(tools), "INSTALL_DIR": str(tmp_path / "bot"),
        "SOURCE": str(ROOT), "PYTHON": sys.executable, "PYTHONPATH": str(ROOT / "src"),
    }


def test_piped_install_and_direct_update(installer: dict[str, str], tmp_path: Path) -> None:
    secret = "dummy-key-for-installer"
    first = subprocess.run(
        ["bash", "-c", 'cat "$SOURCE/install.sh" | bash -s -- --non-interactive'],
        cwd=tmp_path, capture_output=True, text=True, timeout=30,
        env=installer | {"DASHBOARD_PASSWORD": PASSWORD, "HOST_PORT": "9800",
                         "LLM_PROVIDER": "gemini", "GEMINI_API_KEY": secret},
    )
    assert first.returncode == 0, first.stderr
    assert "http://127.0.0.1:9800" in first.stdout and "health check passed" in first.stdout
    root = Path(installer["INSTALL_DIR"])
    env = root / ".env"
    settings = cli.read_env(env)
    assert stat.S_IMODE(env.stat().st_mode) == 0o600
    assert settings["CADDY_MODE"] == "local" and settings["TRADING_MODE"] == "paper"
    assert not settings["GEMINI_API_KEY"] and settings["LLM_PROVIDER"] == "openai_compat"
    assert verify_password(PASSWORD, settings["DASHBOARD_PASSWORD_HASH"])
    assert PASSWORD not in env.read_text()
    for value in (PASSWORD, secret):
        assert value not in first.stdout + first.stderr + (tmp_path / "docker.log").read_text()
    ledger = root / "data" / "ledger"
    ledger.write_text("keep")
    with env.open("a") as f:
        f.write("OPERATOR_SETTING=keep\n")
    before = env.read_bytes()
    subprocess.run(
        [ROOT / "install.sh"], cwd=tmp_path, check=True, timeout=30,
        env=installer | {"NONINTERACTIVE": "1"}, stdin=subprocess.DEVNULL,
    )
    commands = (tmp_path / "git.log").read_text()
    assert all(c in commands for c in ("fetch origin master", "checkout -f master", "reset --hard origin/master"))
    assert env.read_bytes() == before and ledger.read_text() == "keep"
    failed = subprocess.run(
        [ROOT / "install.sh", "--non-interactive", "--reconfigure"], cwd=tmp_path, timeout=30,
        env=installer | {"DASHBOARD_PASSWORD": "short", "HOST_PORT": "9123"},
        capture_output=True, text=True,
    )
    assert failed.returncode and "at least 8 characters" in failed.stderr
    assert env.read_bytes() == before and ledger.read_text() == "keep"
    assert list(root.glob(".env.*")) == [root / ".env.example"]


@pytest.mark.parametrize(("key", "value"), [
    ("INSTALL_DIR", "../other"), ("INSTALL_DIR", "/tmp/../invalid"), ("INSTALL_DIR", "/"),
    ("CADDY_DOMAIN", "bad..example.com"), ("CADDY_DOMAIN", "https://bad.example"),
    ("CADDY_DOMAIN", "bad-.example"), ("CADDY_DOMAIN", "a" * 64 + ".example"),
    ("HOST_PORT", "0"), ("HOST_PORT", "65536"), ("HOST_PORT", "80;echo"),
])
def test_install_rejects_bad_input(installer: dict[str, str], key: str, value: str) -> None:
    result = subprocess.run(
        ["bash", "-s", "--", "--non-interactive"], input=(ROOT / "install.sh").read_text(),
        cwd=installer["HOME"], env=installer | {key: value}, capture_output=True, text=True, timeout=10,
    )
    assert result.returncode and key in result.stderr
    assert not (Path(installer["HOME"]) / "docker.log").exists()
    assert not (Path(installer["INSTALL_DIR"]) / ".env").exists()


@pytest.mark.parametrize("mode", [{}, {"CADDY_MODE": "container"}])
def test_install_container_https(installer: dict[str, str], tmp_path: Path, mode: dict[str, str]) -> None:
    env = installer | mode | {
        "CADDY_DOMAIN": "bot.example.com", "DASHBOARD_PASSWORD_HASH": VERIFIER,
        "LLM_PROVIDER": "anthropic", "ANTHROPIC_MODEL": "test-model", "DEFAULT_WITHDRAW_ADDRESS": FRIEND,
        "TELEGRAM_BOT_TOKEN": "123:example", "TELEGRAM_CHAT_ID": "123", "TELEGRAM_USER_ID": "123",
    }
    subprocess.run([ROOT / "install.sh", "--non-interactive"], env=env, cwd=tmp_path, check=True, timeout=15)
    root = Path(installer["INSTALL_DIR"])
    settings = cli.read_env(root / ".env")
    assert settings["PUBLIC_ORIGIN"] == "https://bot.example.com"
    assert settings["FORWARDED_ALLOW_IPS"] == "10.89.77.2"
    assert settings["ANTHROPIC_MODEL"] != "test-model" and not settings["TELEGRAM_USER_ID"]
    assert "compose.caddy.yaml" in (tmp_path / "docker.log").read_text()
    assert "reverse_proxy 10.89.77.10:8080" in (root / "deploy/rendered/Caddyfile").read_text()


def test_two_tty_prompts_only_and_generated_password(installer: dict[str, str], tmp_path: Path) -> None:
    prompts = [
        "HTTPS domain (e.g. bot.example.com, or leave blank for local SSH-only): ",
        "Web panel admin password (leave blank to auto-generate a strong password): ",
    ]
    for script in ("install.sh", "setup.sh"):
        for line in (ROOT / script).read_text().splitlines():
            if re.search(r"\bread\b.*-p ", line):
                assert any(text in line for text in prompts)
    run = subprocess.run(
        [shutil.which("script"), "-qec", 'cat "$SOURCE/install.sh" | bash', "/dev/null"],
        env=installer | {"SHELL": "/bin/bash"}, cwd=tmp_path, input="\n\n", text=True,
        capture_output=True, timeout=20,
    )
    assert run.returncode == 0, run.stdout + run.stderr
    assert all(run.stdout.count(text) == 1 for text in prompts)
    assert run.stdout.index(prompts[0]) < run.stdout.index(prompts[1])
    password = re.search(r"Password: ([A-Za-z0-9]{20})\n", run.stdout)[1]
    assert run.stdout.count(password) == 1 and "Username: admin" in run.stdout
    assert "Next step: Sign in to the web panel -> System -> AI Providers" in run.stdout
    env = Path(installer["INSTALL_DIR"]) / ".env"
    assert password not in env.read_text()
    verifier = cli.read_env(env)["DASHBOARD_PASSWORD_HASH"]
    assert verifier.startswith("pbkdf2_sha256$600000$") and verify_password(password, verifier)


def test_interrupted_upgrade_with_real_git_and_quadlet(installer: dict[str, str], tmp_path: Path) -> None:
    repo = tmp_path / "upstream"
    root = Path(installer["INSTALL_DIR"])
    tools = Path(installer["PATH"])
    git = shutil.which("git")
    assert git is not None
    repo.mkdir()

    def command(*args: str, cwd: Path = repo) -> str:
        return subprocess.check_output([git, *args], cwd=cwd, text=True, timeout=10).strip()

    command("init", "-q", "-b", "master")
    script = (ROOT / "setup.sh").read_text()
    for directory in ("/etc/caddy", "/etc/containers/systemd", "/etc/systemd/system"):
        script = script.replace(directory, str(tmp_path / directory.lstrip("/")))
    # Use a local generator stand-in even on machines without Quadlet.
    script = script.replace("/usr/libexec/podman/quadlet", str(tools / "quadlet"))
    (repo / "setup.sh").write_text(script)
    (repo / "setup.sh").chmod(0o700)
    shutil.copytree(ROOT / "deploy", repo / "deploy", ignore=shutil.ignore_patterns("rendered"))
    shutil.copy(ROOT / ".env.example", repo / ".env.example")
    command("add", ".")
    command("-c", "user.name=Fixture", "-c", "user.email=test@example.org", "commit", "-qm", "old")
    command("clone", "-q", str(repo), str(root))
    (repo / "release").write_text("new")
    command("add", "release")
    command("-c", "user.name=Fixture", "-c", "user.email=test@example.org", "commit", "-qm", "new")
    (root / "release").write_text("untracked partial file")
    (root / "setup.sh").write_text("exit 99")
    (root / "data").mkdir()
    (root / "data/ledger").write_text("preserve me")
    env = root / ".env"
    env.write_text(
        "DASHBOARD_USERNAME=admin\nDASHBOARD_PASSWORD_HASH='" + VERIFIER + "'\n"
        "CADDY_MODE=local\nPUBLIC_ORIGIN=http://127.0.0.1:8090\nHOST_PORT=8090\n"
        "SESSION_SECRET=" + "a" * 64 + "\nTRADING_MODE=paper\nLLM_API_KEY=keep-me\n"
    )
    before = env.read_bytes()
    stubs = {
        "git": f'if [[ $1 == remote ]]; then echo https://github.com/establishmyass/polymarket_bot.git; else exec {git} "$@"; fi',
        "podman": 'if [[ $1 == --version ]]; then echo "podman version 5.7.0"; else [[ $1 == build ]]; fi',
        "quadlet": 'echo "polymarket-bot.service ExecStart="',
        "loginctl": "exit 0",
    }
    for name, body in stubs.items():
        path = tools / name
        path.write_text("#!/bin/bash\nset -eu\n" + body + "\n")
        path.chmod(0o700)
    run = subprocess.run(
        [ROOT / "install.sh", "--non-interactive"], cwd=tmp_path, env=installer,
        capture_output=True, text=True, timeout=20,
    )
    assert run.returncode == 0, run.stderr
    assert "Podman 5.7.0: Quadlet unit" in run.stdout
    assert "Password: (your password)" in run.stdout
    assert command("rev-parse", "HEAD", cwd=root) == command("rev-parse", "HEAD")
    assert (root / "release").read_text() == "new"
    assert env.read_bytes() == before and (root / "data/ledger").read_text() == "preserve me"
    calls = (tmp_path / "services.log").read_text()
    assert calls.index("daemon-reload") < calls.index("restart polymarket-bot.service")


def test_partial_install_recovers_and_checks_200(installer: dict[str, str], tmp_path: Path) -> None:
    def run(**more: str) -> subprocess.CompletedProcess:
        return subprocess.run(
            [ROOT / "install.sh", "--non-interactive"], env=installer | more, cwd=tmp_path,
            capture_output=True, text=True, timeout=20,
        )
    assert run(DASHBOARD_PASSWORD_HASH=VERIFIER).returncode == 0
    root = Path(installer["INSTALL_DIR"])
    env = root / ".env"
    env.write_text("DASHBOARD_PASSWORD_HASH=invalid\nLLM_API_KEY=keep\n")
    (root / "data" / "session.secret").write_text("9" * 64)
    (root / "untracked.txt").write_text("untouched")
    result = run()
    assert result.returncode == 0, result.stderr
    password = re.search(r"Password: ([A-Za-z0-9]{20})\n", result.stdout)[1]
    values = cli.read_env(env)
    assert verify_password(password, values["DASHBOARD_PASSWORD_HASH"])
    assert values["LLM_API_KEY"] == "keep" and not values.get("SESSION_SECRET")
    assert (root / "untracked.txt").read_text() == "untouched"
    assert run(HEALTH_STATUS="302").returncode != 0


def test_automatic_host_caddy_and_rollback(installer: dict[str, str], tmp_path: Path) -> None:
    class Peer(BaseHTTPRequestHandler):
        def do_GET(self) -> None:
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b"10.0.1.2")

    def stub(name: str, body: str) -> None:
        target = tmp_path / "bin" / name
        target.write_text('#!/bin/bash\nset -eu\necho "$0 $*" >>"$HOME/caddy.log"\n' + body + "\n")
        target.chmod(0o700)

    stub("apt-get", 'if [[ $1 == install ]]; then mv "$HOME/bin/caddy.pending" "$HOME/bin/caddy"; fi')
    stub("caddy.pending", '[[ ${INVALID:-} != yes ]]')
    stub("ufw", 'if [[ $1 == status ]]; then echo "Status: active"; printf "%262144s\\n" rules; fi')
    caddy = tmp_path / "etc" / "caddy"
    caddy.mkdir(parents=True)
    original = "another.example.org {\n\trespond 200\n}\n"
    config = caddy / "Caddyfile"
    config.write_text(original)
    site = caddy / "conf.d" / "polymarket_bot.caddy"

    with ThreadingHTTPServer(("127.0.0.1", 0), Peer) as server:
        threading.Thread(target=server.serve_forever, daemon=True).start()
        try:
            def run(domain: str, **extra: str) -> subprocess.CompletedProcess:
                return subprocess.run(
                    [ROOT / "install.sh", "--non-interactive"], cwd=tmp_path,
                    env=installer | dict(PEER_PORT=str(server.server_port), CADDY_DOMAIN=domain,
                                         DASHBOARD_PASSWORD_HASH=VERIFIER) | extra,
                    capture_output=True, text=True, timeout=20,
                )
            assert run("a.example.com", INVALID="yes").returncode != 0
            assert config.read_text() == original and not site.exists()
            for prefix in ("a", "b"):
                result = run(f"{prefix}.example.com")
                assert result.returncode == 0, result.stderr
                assert f"{prefix}.example.com {{" in site.read_text()
                assert "reverse_proxy 127.0.0.1:8090" in site.read_text()
                assert config.read_text().startswith(original)
                assert config.read_text().count(f"import {caddy}/conf.d/*.caddy") == 1
            assert any(p.read_text() == original for p in caddy.glob("Caddyfile.bak.*"))
            commands = (tmp_path / "caddy.log").read_text()
            assert "apt-get update" in commands and "apt-get install -y caddy" in commands
            assert f"caddy validate --config {config} --adapter caddyfile" in commands
            assert "ufw allow 80/tcp" in commands and "ufw allow 443/tcp" in commands
            assert "enable --now caddy\nreload caddy" in (tmp_path / "services.log").read_text()
            assert run("c.example.com", INVALID="yes").returncode != 0
            assert "b.example.com {" in site.read_text()
            assert run("").returncode == 0 and not site.exists()
            site.write_text("unmanaged")
            assert run("c.example.com").returncode != 0 and site.read_text() == "unmanaged"
        finally:
            server.shutdown()


def test_render_deploy_matches_setup_sh(tmp_path: Path) -> None:
    env = tmp_path / "bot.env"
    env.write_text((ROOT / ".env.example").read_text() + "\nCADDY_DOMAIN=bot.example.net\nHOST_PORT=9123\nCADDY_MODE=container\n")
    py = run_cli("render-deploy", "--env-file", str(env), "--templates", str(ROOT / "deploy"), "--out", str(tmp_path / "py"), cwd=tmp_path)
    assert py.returncode == 0, py.stderr
    sh = subprocess.run([str(ROOT / "setup.sh"), "--render-only"], env=os.environ | {"ENV_FILE": str(env), "RENDER_DIR": str(tmp_path / "sh")},
                        capture_output=True, text=True, timeout=60)
    assert sh.returncode == 0, sh.stderr
    for name in ("Caddyfile", "polymarket-bot.container", "polymarket-bot.service"):
        text = (tmp_path / "py" / name).read_text()
        assert text == (tmp_path / "sh" / name).read_text(), name
        assert not re.search(r"__[A-Z]", text), name
        assert stat.S_IMODE((tmp_path / "py" / name).stat().st_mode) == 0o644
    caddy = (tmp_path / "py" / "Caddyfile").read_text()
    assert caddy.startswith("#") and "bot.example.net {" in caddy and "reverse_proxy 10.89.77.10:8080" in caddy
    unit = (tmp_path / "py" / "polymarket-bot.container").read_text()
    assert "PublishPort=127.0.0.1:9123:8080" in unit and f"Volume={tmp_path}/data:/app/data:Z" in unit
    assert (tmp_path / "py" / ".gitignore").read_text() == "*\n"


@pytest.mark.parametrize(("line", "why"), [
    ("CADDY_DOMAIN=evil.test {\n", "CADDY_DOMAIN"), ("CADDY_DOMAIN=bad..test\n", "CADDY_DOMAIN"),
    ("HOST_PORT=80; rm\n", "HOST_PORT"), ("HOST_PORT=08090\n", "HOST_PORT"),
    ("CADDY_MODE=unknown\n", "CADDY_MODE"),
])
def test_render_refuses_values_that_would_inject(tmp_path: Path, line: str, why: str) -> None:
    env = tmp_path / ".env"
    env.write_text(line)
    py = run_cli("render-deploy", "--env-file", str(env), "--templates", str(ROOT / "deploy"), "--out", str(tmp_path / "py"), cwd=tmp_path)
    sh = subprocess.run([str(ROOT / "setup.sh"), "--render-only"], env=os.environ | {"ENV_FILE": str(env), "RENDER_DIR": str(tmp_path / "sh")},
                        capture_output=True, text=True, timeout=60)
    assert py.returncode == 1 and why in py.stderr
    assert sh.returncode == 1 and why in sh.stderr


def test_render_cannot_overwrite_a_linked_file(tmp_path: Path) -> None:
    env = tmp_path / ".env"
    env.write_text("CADDY_MODE=local\nHOST_PORT=8090\n")
    out = tmp_path / "rendered"
    out.mkdir()
    (out / "Caddyfile").symlink_to(env)
    with pytest.raises(ValueError):
        cli.render_deploy(env, ROOT / "deploy", out)
    run = subprocess.run(
        [str(ROOT / "setup.sh"), "--render-only"],
        env=os.environ | {"ENV_FILE": str(env), "RENDER_DIR": str(out)}, capture_output=True,
    )
    assert run.returncode == 1
    assert env.read_text() == "CADDY_MODE=local\nHOST_PORT=8090\n"


def test_deploy_files_keep_the_invariants() -> None:
    compose = (ROOT / "compose.yaml").read_text()
    assert '"127.0.0.1:${HOST_PORT:-8090}:8080"' in compose and compose.count("8080") == 1
    assert "./data}:/app/data:Z" in compose
    assert "./.env}:/app/.env:ro,Z" in compose and "env_file:" not in compose
    assert "keep-id:uid=1000,gid=1000" in compose
    quadlet = (ROOT / "deploy" / "polymarket-bot.container.template").read_text()
    for line in ("DefaultDependencies=false", "UserNS=keep-id", "Restart=always", "TimeoutStopSec=30", "PodmanArgs=--stop-timeout=20",
                 "PublishPort=127.0.0.1:__HOST_PORT__:8080", "/app/data:Z"):
        assert line in quadlet, line
    service = (ROOT / "deploy" / "polymarket-bot.service.template").read_text()
    assert "DefaultDependencies=false" in service and "Restart=always" in service and "127.0.0.1:__HOST_PORT__:8080" in service
    caddy = (ROOT / "deploy" / "Caddyfile.template").read_text()
    assert caddy.count("lb_try_duration 15s") == 2 and "flush_interval -1" in caddy and "not path /api/events" in caddy
    containerfile = (ROOT / "Containerfile").read_text()
    for line in ("python:3.12-slim", "uv sync --frozen --no-dev", "USER 1000", 'VOLUME ["/app/data"]', "EXPOSE 8080",
                 "STOPSIGNAL SIGTERM", "http://127.0.0.1:8080/healthz", 'CMD ["polybot", "run"]'):
        assert line in containerfile, line
    assert "TRADING_MODE" not in containerfile.replace("TRADING_MODE is deliberately not set", "")
    caddy_compose = (ROOT / "compose.caddy.yaml").read_text()
    assert "internal: true" in caddy_compose and "FORWARDED_ALLOW_IPS: 10.89.77.2" in caddy_compose
    assert all(cli.DEFAULT_IMAGE in text for text in (compose, containerfile, (ROOT / "setup.sh").read_text()))
    assert "ContainerName=polymarket-bot" in quadlet and "--name polymarket-bot" in service
    assert "container_name: polymarket-bot" in compose and "  polymarket-bot:" in caddy_compose
