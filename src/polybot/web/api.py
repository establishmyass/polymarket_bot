"""Authenticated dashboard API, and the runtime facade every route acts through.

``Runtime`` works on the database alone, so the dashboard runs standalone (and in tests):
Stop, Pause, paper withdrawals and paper order cancels need nothing else. Actions that
need the exchange go to an attached ``Trader`` (``BotEngine`` + ``PolymarketAdapter``,
wired in ``main.py``) and answer 503 without one.
"""

from __future__ import annotations

import hmac
import io
import logging
import math
import re
import time
import uuid
from dataclasses import dataclass, field
from datetime import datetime
from decimal import Decimal
from typing import Annotated, Any, Literal, Protocol
from urllib.parse import urlsplit

import httpx
import segno
from eth_utils import is_checksum_address, to_checksum_address
from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response
from fastapi.responses import JSONResponse
from fastapi.sse import EventSourceResponse
from pydantic import BaseModel, Field, SecretStr, ValidationError

from polybot.config import Settings, sanitize_url
from polybot.db import Database
from polybot.models import TradingMode, WithdrawalRecord, WithdrawalStatus
from polybot.security import (
    LoginRateLimiter,
    SessionManager,
    SessionRecord,
    load_or_create_session_secret,
    resolve_password_verifier,
    verify_password_async,
)
from polybot.web.stream import (
    OPEN_ORDER_STATUSES,
    Board,
    Hub,
    decision_summary,
    iso_now,
    loads,
    log_view,
    ts,
    withdrawal_view,
)

log = logging.getLogger(__name__)

NO_ENGINE = "The trading engine is not running, so the bot can't reach the exchange right now."
USDC_E = "0x2791Bca1f2de4661ED88A30C99A7a9449Aa84174"
# Sending to any of these loses the money: Polymarket exchanges, adapters and token contracts.
KNOWN_CONTRACTS = frozenset(a.lower() for a in (
    "0xC011a7E12a19f7B1f670d46F03B03f3342E82DFB",  # pUSD
    "0x93070a847efEf7F70739046A929D47a521F5B8ee",  # CollateralOnramp
    "0x2957922Eb93258b93368531d39fAcCA3B4dC5854",  # CollateralOfframp
    "0xE111180000d2663C0091e4f400237545B87B996B",  # CTF Exchange V2
    "0x4D97DCd97eC945f40cF65F87097ACe5EA0476045",  # Conditional Tokens
    "0x3c499c542cEF5E3811e1192ce70d8cC03d5c3359",  # native USDC
    USDC_E,
    "0x4bFb41d5B3570DeFd03C39a9A4D8dE6Bd8B8982E",  # CTF Exchange (v1)
    "0xC5d563A36AE78145C45a50134d48A1215220f80a",  # Neg Risk CTF Exchange
    "0xd91E80cF2E7be2e162c6513ceD06f1dD0dA35296",  # Neg Risk Adapter
))
ADDRESS_RE = re.compile(r"^0x[0-9a-fA-F]{40}$")
WITHDRAWAL_TTL_MINUTES = 10
# Changing these in the loose direction takes more risk, so live mode asks for the password.
LOOSER_IF_HIGHER = frozenset({
    "max_trade_usd", "max_market_exposure_usd", "max_event_exposure_usd",
    "max_category_exposure_pct", "max_total_exposure_pct", "max_daily_loss_usd", "kelly_fraction",
    "stop_loss_pct", "max_spread", "max_days_to_resolution", "max_markets_per_scan",
    "max_llm_calls_per_day", "max_daily_llm_budget_usd", "enable_live_arb",
})
LOOSER_IF_LOWER = frozenset({
    "min_edge", "min_confidence", "min_market_liquidity_usd", "min_market_volume_24h_usd",
    "min_hours_to_resolution", "annual_capital_hurdle_rate", "min_net_arb_edge_per_share",
    "llm_prior_shrinkage",
})
PROBES = {"database": "Database", "polygon_rpc": "Polygon RPC", "polymarket": "Polymarket", "geoblock": "Region check"}
CLOB_URL = "https://clob.polymarket.com/"
GEOBLOCK_URL = "https://polymarket.com/api/geoblock"


class TradeRefused(Exception):
    """A refusal the page shows as it is (409). Raise it from a ``Trader`` with plain words."""


class NotSent(TradeRefused):
    """The withdrawal was certainly not broadcast, so it may be marked failed."""


class Trader(Protocol):
    """The trading side (``BotEngine`` + ``PolymarketAdapter``) as the dashboard sees it.

    Rows passed in are ``positions`` / ``orders`` / ``withdrawals`` rows as dicts, always of
    the current mode. Methods that change something update their own rows; the dashboard then
    re-reads them.
    """

    async def start(self) -> None: ...

    async def stop(self) -> None: ...

    async def telemetry(self) -> dict[str, Any]:
        """``{"next_scan_at": epoch, "scan_running": bool, "heartbeats": {"scan"|"guardian"|"wallet": epoch}}``."""
        ...

    async def health(self) -> list[dict[str, Any]]:
        """``[{"id", "name", "state": ok|warn|fail|off|unknown, "detail", "ms", "at", "testable"}]``."""
        ...

    async def test_connection(self, name: str) -> dict[str, Any]:
        """Re-test one connection from ``health()`` by its id; same shape as one health row."""
        ...

    async def go_live_checks(self) -> list[dict[str, Any]]:
        """``[{"id", "label", "ok", "detail"}]``. Every one must be ok to switch to live."""
        ...

    async def wallet(self) -> dict[str, Any]:
        """``{"address", "signer", "wallet_type", "pusd", "usdce", "usdc", "pol", "updated_at"}``."""
        ...

    async def check_destination(self, address: str) -> list[dict[str, Any]]:
        """Extra withdrawal checks, such as whether ``address`` is a contract: ``[{"ok", "text"}]``."""
        ...

    async def request_scan(self) -> bool:
        """Start a scan now. False if one is already running."""
        ...

    async def cancel_orders(self, orders: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """Cancel owned orders; return the ones that were not cancelled: ``[{"id", "reason"}]``."""
        ...

    async def quote_close(self, position: dict[str, Any]) -> dict[str, Any]:
        """``{"shares", "price", "min_price", "fee", "proceeds", "profit"}`` from the live book."""
        ...

    async def close_position(self, position: dict[str, Any], min_price: float) -> dict[str, Any]:
        """Sell the whole position at no less than ``min_price``: ``{"shares", "price", "proceeds"}``."""
        ...

    async def merge_pair(self, legs: list[dict[str, Any]]) -> dict[str, Any]:
        """Merge a YES + NO pair back into collateral: ``{"pairs", "proceeds"}``."""
        ...

    async def send_withdrawal(self, withdrawal: dict[str, Any]) -> dict[str, Any]:
        """Send a claimed (``sending``) withdrawal: ``{"status": "sent"|"confirmed", "tx_hash"}``.

        Raise ``NotSent`` only when nothing can have been broadcast. Leave ``accounts`` alone:
        the dashboard records the outflow.
        """
        ...

    async def engine_state_changed(self, state: dict[str, Any]) -> None: ...

    async def settings_changed(self, changes: dict[str, Any]) -> None: ...

    async def switch_mode(self, mode: str) -> None: ...


async def probe(name: str, settings: Settings, db: Database | None = None, *, timeout: float = 5.0) -> dict[str, Any]:
    """One read-only connection check. Signs nothing and only calls configured URLs."""
    if name not in PROBES:
        raise KeyError(name)
    t0 = time.monotonic()
    state, detail = "fail", ""
    try:
        if name == "database":
            assert db is not None
            async with db.conn.execute("PRAGMA journal_mode") as cur:
                journal = (await cur.fetchone())[0]
            state, detail = ("ok" if journal == "wal" else "warn"), f"SQLite, {journal} journal"
        else:
            async with httpx.AsyncClient(timeout=timeout) as client:
                if name == "polygon_rpc":
                    detail = "No RPC URL is set"
                    for url in settings.rpc_urls:
                        host = urlsplit(url).hostname or "?"
                        try:
                            r = await client.post(url, json={"jsonrpc": "2.0", "id": 1, "method": "eth_blockNumber", "params": []})
                            block = int(r.json()["result"], 16)
                        except Exception as exc:
                            detail = f"{host}: {type(exc).__name__}"
                            continue
                        state, detail = "ok", f"{host}, block {block:,}"
                        break
                elif name == "polymarket":
                    r = await client.get(CLOB_URL)
                    state = "ok" if r.status_code < 500 else "fail"
                    detail = f"Order book API answered ({r.status_code})"
                else:
                    data = (await client.get(GEOBLOCK_URL)).json()
                    blocked = bool(data.get("blocked"))
                    where = f" ({data['country']})" if data.get("country") else ""
                    state, detail = ("fail" if blocked else "ok"), f"{'Blocked' if blocked else 'Allowed'} region{where}"
    except Exception as exc:
        detail = type(exc).__name__  # never the message: httpx puts whole URLs, keys included, in it
    return {
        "id": name, "name": PROBES[name], "state": state, "detail": detail,
        "ms": round((time.monotonic() - t0) * 1000), "at": time.time(), "testable": True,
    }


def has(secret: SecretStr | None) -> bool:
    return bool(secret and secret.get_secret_value().strip())


def apply_setting(settings: Settings, key: str, value: Any) -> None:
    """Validate one mutable setting with the field's own constraints, then set it."""
    Settings.__pydantic_validator__.validate_assignment(settings, key, value)


@dataclass(eq=False)
class Runtime:
    """What every route and slice reads through: settings, database, sessions, trader."""

    settings: Settings
    db: Database
    sessions: SessionManager
    verifier: str | None
    env_mode: str
    build: str
    ip_limiter: LoginRateLimiter
    user_limiter: LoginRateLimiter
    trader: Trader | None = None
    probes: dict[str, dict[str, Any]] = field(default_factory=dict)
    hub: Hub = field(init=False)

    def __post_init__(self) -> None:
        self.hub = Hub(Board(self).readers(), build=self.build, refresh=("engine", "inbox"))

    @classmethod
    async def open(cls, settings: Settings, db: Database, *, build: str) -> Runtime:
        """Settle everything that must be known before any loop starts."""
        env_mode = settings.trading_mode.value
        saved = await db.get_runtime_setting("trading_mode")
        mode = "paper" if "paper" in (env_mode, saved) else "live"  # a restart never turns paper into live
        if saved and saved != mode:
            await db.close_open_requests_for_mode_switch(saved, actor="restart")
        if saved != mode:
            await db.set_runtime_setting("trading_mode", mode)
        settings.trading_mode = TradingMode(mode)
        mutable = settings.to_public_dict()["mutable"]
        for key, value in (await db.get_runtime_setting("settings_overrides", {}) or {}).items():
            try:
                if key in mutable:
                    apply_setting(settings, key, value)
            except ValidationError:
                log.warning("Ignoring saved setting %s: no longer valid", key)
        try:
            verifier = resolve_password_verifier(settings.dashboard_password_hash, settings.dashboard_password)
        except ValueError as exc:
            log.error("Dashboard sign-in is off: %s", exc)
            verifier = None
        secret = load_or_create_session_secret(settings.session_secret_path, settings.session_secret)
        trusted = settings.trusted_proxies
        return cls(
            settings=settings,
            db=db,
            sessions=SessionManager(
                secret,
                idle_ttl_seconds=settings.session_idle_ttl_seconds,
                absolute_ttl_seconds=settings.session_absolute_ttl_seconds,
                secure_cookie=settings.is_secure_cookie,
            ),
            verifier=verifier,
            env_mode=env_mode,
            build=build,
            ip_limiter=LoginRateLimiter(trusted_proxies=trusted),
            # Higher, so strangers guessing from many addresses can't easily lock you out of Stop.
            user_limiter=LoginRateLimiter(trusted_proxies=trusted, max_failures=30),
        )

    @property
    def mode(self) -> str:
        return self.settings.trading_mode.value

    def changed(self, *names: str) -> None:
        self.hub.changed(*names)

    async def rows(self, sql: str, *params: Any) -> list[dict[str, Any]]:
        async with self.db.conn.execute(sql, params) as cur:
            return [dict(r) for r in await cur.fetchall()]

    async def execute(self, sql: str, *params: Any) -> int:
        """One write in its own transaction; returns the number of rows changed."""
        async with self.db.write_tx() as conn:
            cur = await conn.execute(sql, params)
            return cur.rowcount

    async def log(self, message: str, *, actor: str, level: str = "info", **data: Any) -> None:
        await self.db.log_event(level, "dashboard", message, actor=actor, data=data or None)
        self.changed("log")

    def client_ip(self, request: Request) -> str:
        host = request.client.host if request.client else None
        return self.ip_limiter.resolve_ip(host, request.headers.get("x-forwarded-for"))

    async def require_password(
        self,
        request: Request,
        username: str,
        password: str,
        *,
        wrong: str = "That password is not right.",
        status: int = 403,
    ) -> None:
        """Sign-in and every password re-entry share one limiter, so neither can be brute-forced."""
        ip = self.client_ip(request)
        keys = ((self.ip_limiter, f"ip:{ip}"), (self.user_limiter, f"user:{username}"))
        for limiter, key in keys:
            allowed, wait = limiter.check_allowed(key)
            if not allowed:
                raise HTTPException(
                    429,
                    f"Too many wrong passwords. Try again in {math.ceil(wait / 60)} minutes.",
                    headers={"Retry-After": str(math.ceil(wait))},
                )
        if self.verifier is None:
            raise HTTPException(503, "No dashboard password is set up. Run `polybot hash-password` and put it in .env.")
        async with self.ip_limiter.guard():
            name_ok = hmac.compare_digest(username.encode(), self.settings.dashboard_username.encode())
            good = await verify_password_async(password, self.verifier) and name_ok
        if not good:
            for limiter, key in keys:
                limiter.record_failure(key)
            await self.db.log_event("warning", "auth", "Wrong password", actor=username, data={"ip": ip})
            self.changed("log")
            raise HTTPException(status, wrong)
        for limiter, key in keys:
            limiter.record_success(key)

    def need_trader(self) -> Trader:
        if self.trader is None:
            raise HTTPException(503, NO_ENGINE)
        return self.trader

    async def open_orders(self, order_id: str | None = None) -> list[dict[str, Any]]:
        marks = ",".join("?" * len(OPEN_ORDER_STATUSES))
        sql = f"SELECT * FROM orders WHERE mode = ? AND status IN ({marks})"
        params: list[Any] = [self.mode, *OPEN_ORDER_STATUSES]
        if order_id is not None:
            sql += " AND id = ?"
            params.append(order_id)
        return await self.rows(sql, *params)

    async def cancel_orders(self, orders: list[dict[str, Any]]) -> list[dict[str, Any]]:
        """Cancel through the trader; without one, paper orders are only rows and can be cancelled here."""
        if not orders:
            return []
        if self.trader is not None:
            try:
                return await self.trader.cancel_orders(orders)
            except Exception as exc:
                log.exception("Cancelling orders failed")
                return [{"id": o["id"], "reason": f"the exchange did not answer ({type(exc).__name__})"} for o in orders]
        if self.mode == "live":
            return [{"id": o["id"], "reason": "not connected to the exchange, so it is still open there"} for o in orders]
        for o in orders:
            await self.db.update_order_status(o["id"], "cancelled", reason="cancelled from the dashboard")
        return []

    async def golive(self) -> list[dict[str, Any]]:
        items = [{"id": "engine", "label": "Trading engine is running", "ok": self.trader is not None, "detail": "" if self.trader else NO_ENGINE}]
        if self.trader is not None:
            items += await self.trader.go_live_checks()
        return items

    def builtin_checks(self) -> list[dict[str, Any]]:
        """Connections as far as the configuration tells, plus the last test of each."""
        s = self.settings

        def row(id_: str, name: str, state: str, detail: str, testable: bool = False) -> dict[str, Any]:
            base = {"id": id_, "name": name, "state": state, "detail": detail, "ms": None, "at": None, "testable": testable}
            return self.probes.get(id_, base)

        key = {"anthropic": s.anthropic_api_key, "gemini": s.gemini_api_key}.get(s.llm_provider.value, s.llm_primary_api_key)
        ai_on = has(key) or not s.llm_base_url.startswith("https://api.")  # local models need no key
        news = [name for name, on in (
            ("Google News", s.enable_rss_news), ("SearXNG", bool(s.searxng_base_url.strip())),
            ("Tavily", has(s.tavily_api_key)), ("Exa", has(s.exa_api_key)), ("Brave", has(s.brave_api_key)),
        ) if on]
        telegram = has(s.telegram_bot_token) and bool(s.telegram_chat_id.strip())
        rpc_hosts = ", ".join(urlsplit(u).hostname or "?" for u in s.rpc_urls) or "No RPC URL is set"
        return [
            {"id": "engine", "name": "Trading engine", "state": "off", "detail": "Not running in this process, so figures are the last saved ones.", "ms": None, "at": None, "testable": False},
            row("database", "Database", "unknown", "Not checked yet", True),
            row("polygon_rpc", "Polygon RPC", "unknown", f"{rpc_hosts}. Not checked yet", True),
            row("polymarket", "Polymarket", "unknown", "Not checked yet", True),
            row("geoblock", "Region check", "unknown", "Not checked yet", True),
            row("ai", "Main AI", "unknown" if ai_on else "off", f"{s.llm_provider.value}, {s.llm_model}" if ai_on else "Not set up"),
            row("news", "News", "unknown" if news else "off", ", ".join(news) or "No news source is on, so the AI would forecast blind"),
            row("telegram", "Telegram", "unknown" if telegram else "off", "Set up" if telegram else "Not set up"),
        ]


async def runtime(request: Request) -> Runtime:
    return request.app.state.rt


RT = Annotated[Runtime, Depends(runtime)]
SAFE_METHODS = frozenset({"GET", "HEAD", "OPTIONS"})


async def guard(request: Request, rt: RT) -> SessionRecord:
    """Every /api route but sign-in: a live session, plus the CSRF token on anything that changes state."""
    rec = rt.sessions.verify_session_cookie(request.cookies.get(rt.sessions.cookie_name))
    if rec is None:
        raise HTTPException(401, "Sign in to continue.")
    token = request.headers.get("x-csrf-token")
    if request.method not in SAFE_METHODS and not rt.sessions.verify_csrf_token(rec.session_id, token):
        raise HTTPException(403, "This page is out of date. Reload it and try again.")
    return rec


User = Annotated[SessionRecord, Depends(guard)]


async def refused(_request: Request, exc: Exception) -> JSONResponse:
    return JSONResponse({"detail": str(exc)}, status_code=409)


router = APIRouter(prefix="/api")
private = APIRouter(dependencies=[Depends(guard)])


# --- Sign-in -----------------------------------------------------------------------------


class LoginBody(BaseModel):
    username: str = Field("", max_length=200)
    password: str = Field(min_length=1, max_length=1024)


@router.post("/auth/login")
async def login(body: LoginBody, request: Request, response: Response, rt: RT) -> dict[str, Any]:
    user = body.username.strip() or rt.settings.dashboard_username
    await rt.require_password(request, user, body.password, wrong="That username or password is not right.", status=401)
    old = rt.sessions.verify_session_cookie(request.cookies.get(rt.sessions.cookie_name), touch=False)
    rec, cookie = rt.sessions.create_session(user, previous_session_id=old.session_id if old else None)
    response.set_cookie(rt.sessions.cookie_name, cookie, **rt.sessions.cookie_kwargs(secure=rt.sessions.secure_cookie or request.url.scheme == "https"))
    await rt.log("Signed in", actor=user, ip=rt.client_ip(request))
    return {"ok": True, "username": user, "csrf_token": rt.sessions.generate_csrf_token(rec.session_id), "mode": rt.mode}


@private.get("/auth/me")
async def me(user: User, rt: RT) -> dict[str, Any]:
    return {"ok": True, "username": user.username, "csrf_token": rt.sessions.generate_csrf_token(user.session_id), "mode": rt.mode}


@private.post("/auth/logout")
async def logout(request: Request, response: Response, user: User, rt: RT) -> dict[str, Any]:
    rt.sessions.revoke_session(user.session_id)
    response.delete_cookie(rt.sessions.cookie_name, path="/", secure=rt.sessions.secure_cookie or request.url.scheme == "https", httponly=True, samesite="strict")
    rt.changed()  # open streams re-check their session and end
    await rt.log("Signed out", actor=user.username)
    return {"ok": True}


# --- Live data ---------------------------------------------------------------------------


@private.get("/events", response_class=EventSourceResponse)
async def events(user: User, rt: RT):
    sid = user.session_id
    async for message in rt.hub.stream(lambda: rt.sessions.is_session_active(sid)):
        yield message


@private.get("/overview")
async def overview(rt: RT) -> dict[str, Any]:
    out, failed = await rt.hub.snapshot()
    return out | {"clock": rt.hub.clock(failed)}


@private.get("/equity")
async def equity(rt: RT, range_: Literal["24h", "7d", "30d", "all"] = Query("24h", alias="range")) -> dict[str, Any]:
    acc = await rt.db.get_account(rt.mode)
    rows = await rt.db.get_equity_curve(rt.mode, range_key=range_, max_points=300)
    points = [
        {"t": ts(r["created_at"]), "equity": r["total_equity_usd"], "invested": acc["initial_balance_usd"] + r["net_flows_usd"]}
        for r in rows
    ]
    spacing = (points[-1]["t"] - points[0]["t"]) / (len(points) - 1) if len(points) > 1 else 0
    # Downtime is a hole in the line: a gap much wider than the usual spacing.
    gap = 3 * max(rt.settings.wallet_sync_interval_seconds, spacing)
    return {"range": range_, "points": points, "gap_after": gap}


@private.get("/log")
async def event_log(
    rt: RT,
    level: Literal["debug", "info", "warning", "error", "critical"] | None = None,
    before: int | None = None,
    limit: int = Query(50, ge=1, le=200),
) -> list[dict[str, Any]]:
    return [log_view(r) for r in await rt.db.list_events(level=level, before_id=before, limit=limit)]


# --- Engine control ----------------------------------------------------------------------


async def set_state(
    rt: RT, state: str, reason: str, actor: str, expected: dict[str, Any] | None = None
) -> dict[str, Any]:
    saved = await rt.db.set_engine_state(state, reason=reason, expected=expected)
    if saved["state"] != state:
        raise HTTPException(409, "Trading state changed. Check the current state before resuming.")
    if rt.trader is not None:
        await rt.trader.engine_state_changed(saved)
    rt.changed("engine")
    await rt.log({"running": "Resumed trading", "paused": "Paused new trades"}[state], actor=actor)
    return {"state": state, "reason": reason}


@private.post("/control/pause")
async def pause(user: User, rt: RT) -> dict[str, Any]:
    return await set_state(rt, "paused", "You paused new trades", user.username)


class PasswordBody(BaseModel):
    password: str = Field("", max_length=1024)


@private.post("/control/resume")
async def resume(request: Request, user: User, rt: RT, body: PasswordBody | None = None) -> dict[str, Any]:
    current = await rt.db.get_engine_state()
    if rt.mode == "live" and current["state"] == "stopped":
        await rt.require_password(request, user.username, body.password if body else "", wrong="That password is not right. Trading is still stopped.")
    return await set_state(rt, "running", "", user.username, expected=current)


@private.post("/control/halt")
async def halt(user: User, rt: RT) -> dict[str, Any]:
    # Saved before cancelling, so a crash mid-way still restarts stopped.
    saved = await rt.db.set_engine_state("stopped", reason="You stopped trading")
    rt.changed("engine")
    if rt.trader is not None:
        try:
            await rt.trader.engine_state_changed(saved)
        except Exception:
            log.exception("Trader did not take the stop")
    orders = await rt.open_orders()
    left = await rt.cancel_orders(orders)
    cancelled = len(orders) - len(left)
    await rt.log(
        f"Stopped trading: {cancelled} open order(s) cancelled, {len(left)} not",
        actor=user.username, level="warning" if left else "info", not_cancelled=left,
    )
    rt.changed("engine", "orders")
    return {"state": "stopped", "cancelled": cancelled, "not_cancelled": left}


@private.post("/control/scan")
async def scan(user: User, rt: RT) -> dict[str, Any]:
    if not await rt.need_trader().request_scan():
        raise HTTPException(409, "A scan is already running.")
    await rt.log("Asked for a scan now", actor=user.username)
    rt.changed("engine", "scan")
    return {"ok": True}


# --- Positions and orders ----------------------------------------------------------------


async def open_position(rt: Runtime, pid: str) -> dict[str, Any]:
    p = await rt.db.get_position(pid)
    if p is None or p["mode"] != rt.mode or p["status"] != "open":
        raise HTTPException(404, "That position is not open.")
    return p


@private.get("/positions/{pid}/close-quote")
async def close_quote(pid: str, rt: RT) -> dict[str, Any]:
    return await rt.need_trader().quote_close(await open_position(rt, pid))


class CloseBody(BaseModel):
    min_price: float = Field(ge=0.0, le=1.0)
    block_reentry: bool = True


@private.post("/positions/{pid}/close")
async def close_position(pid: str, body: CloseBody, user: User, rt: RT) -> dict[str, Any]:
    p = await open_position(rt, pid)
    trader = rt.need_trader()
    if body.block_reentry:  # first, so the bot can't buy it back between the sale and the block
        end = ts(p["end_date"]) or 0
        until = p["end_date"] if end > time.time() else iso_now(days=30)
        await rt.db.block_market(p["market_id"], rt.mode, blocked_until=until, reason="You closed it from the dashboard")
    result = await trader.close_position(p, body.min_price)
    await rt.log(f"Closed position: {p['question']}", actor=user.username, position=pid, min_price=body.min_price, block_reentry=body.block_reentry)
    rt.changed("positions", "orders", "account", "exposure", "wallet")
    return result


@private.post("/positions/{pid}/merge")
async def merge_pair(pid: str, user: User, rt: RT) -> dict[str, Any]:
    p = await open_position(rt, pid)
    legs = [r for r in await rt.db.list_positions(rt.mode, status="open") if p["pair_id"] and r["pair_id"] == p["pair_id"]]
    if len(legs) != 2 or {leg["outcome"] for leg in legs} != {"YES", "NO"}:
        raise HTTPException(409, "Merging needs both YES and NO of the same market.")
    result = await rt.need_trader().merge_pair(legs)
    await rt.log(f"Merged pair: {p['question']}", actor=user.username, pair=p["pair_id"])
    rt.changed("positions", "account", "exposure", "wallet")
    return result


@private.delete("/orders/{oid}")
async def cancel_order(oid: str, user: User, rt: RT) -> dict[str, Any]:
    orders = await rt.open_orders(oid)
    if not orders:
        raise HTTPException(404, "That order is not open.")
    left = await rt.cancel_orders(orders)
    if left:
        raise HTTPException(409, f"Not cancelled: {left[0]['reason']}.")
    await rt.log("Cancelled an order", actor=user.username, order=oid)
    rt.changed("orders", "engine")
    return {"ok": True, "id": oid}


# --- Decisions ---------------------------------------------------------------------------


@private.get("/decisions")
async def decisions(
    rt: RT,
    outcome: Literal["traded", "skipped"] | None = None,
    skip: str | None = Query(None, max_length=64),
    before: int | None = None,
    limit: int = Query(20, ge=1, le=100),
) -> list[dict[str, Any]]:
    clauses, params = ["mode = ?"], [rt.mode]
    if outcome == "traded":
        clauses.append("recommended_action != 'SKIP' AND skip_code IS NULL")
    elif outcome == "skipped":
        clauses.append("(recommended_action = 'SKIP' OR skip_code IS NOT NULL)")
    if skip:
        clauses.append("skip_code = ?")
        params.append(skip)
    if before is not None:
        clauses.append("id < ?")
        params.append(before)
    rows = await rt.rows(f"SELECT * FROM ai_decisions WHERE {' AND '.join(clauses)} ORDER BY id DESC LIMIT ?", *params, limit)
    return [decision_summary(r) for r in rows]


@private.get("/decisions/{did}")
async def decision(did: int, rt: RT) -> dict[str, Any]:
    row = await rt.db.get_ai_decision(did)
    if row is None or row["mode"] != rt.mode:
        raise HTTPException(404, "No such decision in this mode.")
    trace = loads(row["trace_json"], {})
    rationale = loads(row["rationale_json"], {})
    orders = await rt.rows(
        "SELECT id, side, outcome, price, requested_size AS size, filled_size AS filled, status, created_at "
        "FROM orders WHERE decision_id = ? AND mode = ? ORDER BY created_at", did, rt.mode,
    )
    positions = await rt.rows(
        "SELECT id, outcome, shares, avg_entry_price AS entry, status, realized_pnl_usd AS realized, opened_at, closed_at "
        "FROM positions WHERE decision_id = ? AND mode = ? ORDER BY opened_at", did, rt.mode,
    )
    return decision_summary(row) | {
        "rationale": rationale if isinstance(rationale, dict) else {},
        "sources": loads(row["sources_json"], []),
        "kelly": trace.get("kelly") or {},
        "checks": trace.get("checks") or [],
        "model": {
            "provider": row["provider_name"], "name": row["model_name"],
            "tokens_in": row["prompt_tokens"], "tokens_out": row["completion_tokens"],
            "cost": row["estimated_cost_usd"],
        } | (trace.get("model") or {}),
        "orders": [o | {"at": ts(o.pop("created_at"))} for o in orders],
        "positions": [p | {"at": ts(p.pop("opened_at")), "closed": ts(p.pop("closed_at"))} for p in positions],
    }


# --- Inbox -------------------------------------------------------------------------------


class ResolveBody(BaseModel):
    action: Literal["compound", "dismiss", "snooze"]
    hours: int = Field(24, ge=1, le=24 * 14)


@private.post("/actions/{aid}/resolve")
async def resolve_action(aid: str, body: ResolveBody, user: User, rt: RT) -> dict[str, Any]:
    found = await rt.rows("SELECT * FROM action_requests WHERE id = ?", aid)
    if not found:
        raise HTTPException(404, "No such request.")
    req = found[0]
    if req["mode"] != rt.mode:
        raise HTTPException(409, f"That request was made in {req['mode']} mode. Nothing was changed.")
    if body.action == "compound" and req["kind"] != "PROFIT_AVAILABLE":
        raise HTTPException(422, "Only profit can be left in to compound.")
    status = {"compound": "compounded", "dismiss": "dismissed", "snooze": "snoozed"}[body.action]
    until = iso_now(hours=body.hours) if body.action == "snooze" else None
    if not await rt.db.resolve_action_request(aid, rt.mode, status, decided_by=user.username, snooze_until=until):
        raise HTTPException(409, "That request was already handled.")
    if body.action == "compound" and req["amount_usd"]:
        # The baseline is what profit is measured from, so the same profit is not offered again.
        await rt.execute(
            "UPDATE accounts SET profit_baseline_usd = profit_baseline_usd + ?, updated_at = ? WHERE mode = ?",
            req["amount_usd"], iso_now(), rt.mode,
        )
    await rt.log(f"Request {status}: {req['title']}", actor=user.username, request=aid)
    rt.changed("inbox", "account")
    return {"ok": True, "status": status}


# --- Withdrawals -------------------------------------------------------------------------


class DraftBody(BaseModel):
    to: str = Field(max_length=100)
    amount: Decimal = Field(gt=0, max_digits=18, decimal_places=6)
    action_id: str | None = Field(None, max_length=100)


@private.post("/withdrawals")
async def draft_withdrawal(body: DraftBody, user: User, rt: RT) -> dict[str, Any]:
    """Check the address and amount, and save exactly what would be sent, for review."""
    to = body.to.strip()
    if not ADDRESS_RE.match(to):
        raise HTTPException(422, "That is not a Polygon address. It starts with 0x and has 40 more letters and digits.")
    digits = to[2:]
    has_checksum = digits not in (digits.lower(), digits.upper())
    if has_checksum and not is_checksum_address(to):
        raise HTTPException(422, "One or more characters in that address are wrong. Copy it again from your wallet.")
    to = to_checksum_address(to)
    if int(digits, 16) == 0:
        raise HTTPException(422, "That is the zero address. Anything sent there is lost for good.")
    live = await rt.trader.wallet() if rt.trader else None
    if rt.mode == "live" and live is None:
        raise HTTPException(503, NO_ENGINE)
    own = {a.lower() for a in (rt.settings.polymarket_funder_address, (live or {}).get("address"), (live or {}).get("signer")) if a}
    if to.lower() in own:
        raise HTTPException(422, "That is the bot's own address.")
    if to.lower() in KNOWN_CONTRACTS:
        raise HTTPException(422, "That is a Polymarket or token contract, not a wallet. Anything sent there is lost.")
    if rt.mode == "paper":
        available = Decimal(str((await rt.db.get_account("paper"))["cash_usd"]))
    else:
        available = Decimal(str(live.get("pusd") or 0)) + Decimal(str(live.get("usdce") or 0))
    if body.amount > available:
        raise HTTPException(422, f"That is more than the {available:.2f} available.")
    if body.action_id:
        req = await rt.rows("SELECT mode, status FROM action_requests WHERE id = ?", body.action_id)
        if not req or req[0]["mode"] != rt.mode or req[0]["status"] not in ("open", "snoozed"):
            raise HTTPException(409, "That request is no longer open.")

    checks = [
        {"ok": True, "text": "Address checksum is valid"} if has_checksum
        else {"ok": False, "text": "Pasted without a checksum, so a typo would not be caught"},
        {"ok": True, "text": "You have sent to this address before"} if await rt.db.has_confirmed_destination(rt.mode, to)
        else {"ok": False, "text": "First time sending to this address"},
        {"ok": True, "text": f"Balance covers it: {available:.2f} available"},
    ]
    if rt.mode == "live":
        pol = float(live.get("pol") or 0)
        checks.append({"ok": pol >= rt.settings.min_pol_gas, "text": f"Gas: {pol:.2f} POL" + ("" if pol >= rt.settings.min_pol_gas else f", below the {rt.settings.min_pol_gas} you set")})
        checks += await rt.trader.check_destination(to)
    else:
        checks.append({"ok": True, "text": "Paper mode: nothing leaves a real wallet"})
    record = WithdrawalRecord(
        id=uuid.uuid4().hex,
        action_request_id=body.action_id,
        mode=TradingMode(rt.mode),
        token_symbol="USDC.e",  # pUSD is unwrapped first: exchanges don't list pUSD
        token_address=USDC_E,
        amount_usd=float(body.amount),
        amount_raw=str(int(body.amount * 10**6)),
        destination_address=to,
        checks={"items": checks},
        actor=user.username,
        expires_at=datetime.fromisoformat(iso_now(minutes=WITHDRAWAL_TTL_MINUTES)),
    )
    await rt.db.create_withdrawal(record)
    await rt.log(f"Drafted a withdrawal of {body.amount} USDC.e to {to}", actor=user.username, withdrawal=record.id)
    rt.changed("wallet")
    return withdrawal_view(await rt.db.get_withdrawal(record.id))


async def own_withdrawal(rt: Runtime, wid: str) -> dict[str, Any]:
    w = await rt.db.get_withdrawal(wid)
    if w is None:
        raise HTTPException(404, "No such withdrawal.")
    if w["mode"] != rt.mode:
        raise HTTPException(409, f"This was drafted in {w['mode']} mode and the bot is now in {rt.mode} mode. Nothing was sent.")
    return w


@private.post("/withdrawals/{wid}/confirm")
async def confirm_withdrawal(wid: str, request: Request, user: User, rt: RT, body: PasswordBody | None = None) -> dict[str, Any]:
    w = await own_withdrawal(rt, wid)
    live = rt.mode == "live"
    if live:
        await rt.require_password(request, user.username, body.password if body else "", wrong="That password is not right. Nothing was sent.")
        rt.need_trader()
    # One conditional UPDATE: of any number of simultaneous confirms, exactly one wins.
    if not await rt.db.claim_pending_withdrawal(wid, rt.mode):
        w = await rt.db.get_withdrawal(wid)
        if w["status"] == "pending":
            await rt.execute(
                "UPDATE withdrawals SET status = 'expired', completed_at = ? WHERE id = ? AND status = 'pending'",
                iso_now(), wid,
            )
            rt.changed("wallet")
            raise HTTPException(410, "This request expired. Nothing was sent. Start again.")
        raise HTTPException(409, f"This withdrawal is already {w['status']}. Nothing more was sent.")

    status, tx, error = WithdrawalStatus.CONFIRMED.value, None, None
    if live:
        try:
            sent = await rt.trader.send_withdrawal(await rt.db.get_withdrawal(wid))
            status, tx = sent.get("status", "sent"), sent.get("tx_hash")
        except NotSent as exc:
            status, error = "failed", str(exc)
        except Exception as exc:
            log.exception("Withdrawal %s: unknown outcome", wid)
            status, error = "sending", f"Unclear whether it was sent ({type(exc).__name__}). Check the transaction log before trying again."
    async with rt.db.write_tx() as conn:
        await conn.execute(
            "UPDATE withdrawals SET status = ?, tx_hash = COALESCE(?, tx_hash), error = ?, completed_at = ? WHERE id = ?",
            (status, tx, error, iso_now() if status != "sending" else None, wid),
        )
        if status in ("sent", "confirmed"):
            # A payout is a flow, not a loss: it moves the invested line, not profit.
            await conn.execute(
                "UPDATE accounts SET cash_usd = cash_usd - ?, net_flows_usd = net_flows_usd - ?, "
                "total_withdrawn_usd = total_withdrawn_usd + ?, updated_at = ? WHERE mode = ?",
                (0.0 if live else w["amount_usd"], w["amount_usd"], w["amount_usd"], iso_now(), rt.mode),
            )
    if status in ("sent", "confirmed") and w["action_request_id"]:
        await rt.db.resolve_action_request(w["action_request_id"], rt.mode, "withdrawn", decided_by=user.username)
    await rt.log(
        f"Withdrawal {status}: {w['amount_usd']:.2f} {w['token_symbol']} to {w['destination_address']}",
        actor=user.username, level="info" if status in ("sent", "confirmed") else "error", withdrawal=wid, tx=tx,
    )
    rt.changed("wallet", "inbox", "account")
    return withdrawal_view(await rt.db.get_withdrawal(wid))


@private.post("/withdrawals/{wid}/reject")
async def reject_withdrawal(wid: str, user: User, rt: RT) -> dict[str, Any]:
    await own_withdrawal(rt, wid)
    changed = await rt.execute(
        "UPDATE withdrawals SET status = 'rejected', completed_at = ? WHERE id = ? AND mode = ? AND status = 'pending'",
        iso_now(), wid, rt.mode,
    )
    if changed != 1:
        raise HTTPException(409, "Only a withdrawal still waiting for review can be cancelled.")
    await rt.log("Withdrawal rejected", actor=user.username, withdrawal=wid)
    rt.changed("wallet")
    return withdrawal_view(await rt.db.get_withdrawal(wid))


# --- Wallet ------------------------------------------------------------------------------


@private.get("/wallet/qr.svg")
async def wallet_qr(rt: RT) -> Response:
    live = await rt.trader.wallet() if rt.trader else None
    address = (live or {}).get("address") or rt.settings.polymarket_funder_address
    if not address:
        raise HTTPException(404, "No wallet address is set up yet.")
    out = io.BytesIO()
    # light="#fff": segno's default transparent background vanishes on a dark page.
    segno.make(address, error="m").save(out, kind="svg", light="#fff", dark="#000", border=4, scale=4, xmldecl=False)
    return Response(out.getvalue(), media_type="image/svg+xml")


@private.get("/wallet/transactions")
async def wallet_transactions(rt: RT, limit: int = Query(50, ge=1, le=200)) -> dict[str, Any]:
    chain = await rt.rows(
        "SELECT id, kind, nonce, tx_hash, status, created_at, updated_at FROM chain_tx_journal "
        "WHERE mode = ? ORDER BY created_at DESC LIMIT ?", rt.mode, limit,
    )
    return {
        "withdrawals": [withdrawal_view(r) for r in await rt.db.list_withdrawals(rt.mode, limit=limit)],
        "chain": [c | {"created_at": ts(c["created_at"]), "updated_at": ts(c["updated_at"])} for c in chain],
    }


# --- Settings, mode and connections ------------------------------------------------------


@private.get("/settings")
async def get_settings(rt: RT) -> dict[str, Any]:
    return rt.settings.to_public_dict()


class SettingsBody(BaseModel):
    changes: dict[str, Any] = Field(max_length=64)
    password: str = Field("", max_length=1024)


@private.put("/settings")
async def put_settings(body: SettingsBody, request: Request, user: User, rt: RT) -> dict[str, Any]:
    current = rt.settings.to_public_dict()["mutable"]
    locked = sorted(set(body.changes) - set(current))
    if locked:
        raise HTTPException(422, f"{', '.join(locked)} can't be changed here. Keys, addresses and URLs are read-only: edit .env and restart.")
    trial = rt.settings.model_copy()
    for key, value in body.changes.items():
        try:
            apply_setting(trial, key, value)
        except ValidationError as exc:
            raise HTTPException(422, f"{key}: {exc.errors()[0]['msg']}") from None
    diff = [{"key": k, "old": current[k], "new": getattr(trial, k)} for k in body.changes if getattr(trial, k) != current[k]]
    looser = [
        d for d in diff
        if (d["key"] in LOOSER_IF_HIGHER and d["new"] > d["old"]) or (d["key"] in LOOSER_IF_LOWER and d["new"] < d["old"])
    ]
    if looser and rt.mode == "live":
        await rt.require_password(request, user.username, body.password, wrong="Loosening a risk limit in live mode needs your password. Nothing was changed.")
    if diff:
        for d in diff:
            setattr(rt.settings, d["key"], d["new"])
        saved = await rt.db.get_runtime_setting("settings_overrides", {}) or {}
        await rt.db.set_runtime_setting("settings_overrides", saved | {d["key"]: d["new"] for d in diff})
        if rt.trader is not None:
            await rt.trader.settings_changed({d["key"]: d["new"] for d in diff})
        await rt.log("Changed settings: " + ", ".join(f"{d['key']} {d['old']} → {d['new']}" for d in diff), actor=user.username)
        rt.changed("account", "exposure", "engine", "health")
    return {"changed": diff, "settings": rt.settings.to_public_dict()}


class ModeBody(BaseModel):
    mode: TradingMode
    password: str = Field("", max_length=1024)


@private.post("/mode")
async def switch_mode(body: ModeBody, request: Request, user: User, rt: RT) -> dict[str, Any]:
    new, old = body.mode.value, rt.mode
    if new == old:
        return {"mode": new, "closed_requests": 0}
    await rt.require_password(request, user.username, body.password, wrong="That password is not right. The mode did not change.")
    if new == "live":
        failed = [c["label"] for c in await rt.golive() if not c.get("ok")]
        if failed:
            raise HTTPException(409, "Not ready for live trading: " + "; ".join(failed) + ".")
    if rt.trader is not None:
        await rt.trader.switch_mode(new)
    closed = await rt.db.close_open_requests_for_mode_switch(old, actor=user.username)
    rt.settings.trading_mode = TradingMode(new)
    await rt.db.set_runtime_setting("trading_mode", new)
    await rt.log(f"Switched from {old} to {new}; closed {closed} open request(s)", actor=user.username, level="warning")
    rt.changed(*rt.hub.slices)
    return {"mode": new, "closed_requests": closed}


class TestBody(BaseModel):
    name: str = Field(max_length=64)


@private.post("/health/test")
async def test_connection(body: TestBody, user: User, rt: RT) -> dict[str, Any]:
    if body.name in PROBES:
        result = rt.probes[body.name] = await probe(body.name, rt.settings, rt.db)
    elif rt.trader is not None:
        result = await rt.trader.test_connection(body.name)
    else:
        raise HTTPException(404, "There is no connection by that name.")
    await rt.log(f"Tested {result['name']}: {result['state']}", actor=user.username, detail=sanitize_url(str(result.get("detail", ""))))
    rt.changed("health")
    return result


router.include_router(private)
