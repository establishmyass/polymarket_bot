"""Authenticated dashboard API, and the runtime facade every route acts through.

``Runtime`` works on the database alone, so the dashboard runs standalone (and in tests):
Stop, Pause, paper withdrawals and paper order cancels need nothing else. Actions that
need the exchange go to an attached ``Trader`` (``BotEngine`` + ``PolymarketAdapter``,
wired in ``main.py``) and answer 503 without one.
"""

from __future__ import annotations

import asyncio
import hmac
import io
import logging
import math
import re
import time
from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Annotated, Any, Literal, Protocol
from urllib.parse import urlsplit

import httpx
import segno
from eth_utils import is_address, is_checksum_address, to_checksum_address
from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response
from fastapi.responses import JSONResponse
from fastapi.sse import EventSourceResponse
from pydantic import AwareDatetime, BaseModel, Field, SecretStr, ValidationError

from polybot.config import ACCOUNT_SECRETS, SECRET_FIELDS, SLOTS, Settings
from polybot.db import Database
from polybot.llm.base import LLMError, LLMQuotaExceededError
from polybot.llm.oauth_manager import CLIS, OAuthError, OAuthManager
from polybot.llm.router import FallbackLLMRouter, build_llm_client
from polybot.models import (
    AccountReadiness,
    BridgeAssetInfo,
    BridgeDepositInstructions,
    ConnectionMode,
    MarketCandidate,
    PromotionGateReport,
    ResearchBundle,
    SessionGrantEvidence,
    TradingMode,
    utc_now,
)
from polybot.notify.inbox import (
    KNOWN_BLOCKED_CONTRACTS,
    InboxService,
    WithdrawalClaimError,
    WithdrawalValidationError,
)
from polybot.polymarket.wallet_chain import USDCE, initialize_wallet, request_withdrawal
from polybot.runtime_settings import RuntimeStore, changes_for
from polybot.security import (
    LoginRateLimiter,
    SessionManager,
    SessionRecord,
    load_or_create_session_secret,
    resolve_password_verifier,
    verify_password_async,
)
from polybot.strategy.engine import WithdrawalExecutionResult
from polybot.strategy.health import HealthDiagnostics
from polybot.strategy.promotion import may_increase_risk, persist_promotion_gate_run
from polybot.web.account import (
    DIRECT,
    REGION_WORDS,
    SPONSORED,
    V2,
    direct_deposit,
    fallback_readiness,
    has,
    new_session_key,
    record_grant,
    signer_address,
    stored_grant,
    verified_holder,
)
from polybot.web.stream import (
    DECISION_SQL,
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
USDC_E = USDCE
ADDRESS_RE = re.compile(r"^0x[0-9a-fA-F]{40}$")
WITHDRAWAL_TTL_MINUTES = 10
# Changing these in the loose direction takes more risk, so live mode asks for the password.
LOOSER_IF_HIGHER = frozenset({
    "max_trade_usd", "max_market_exposure_usd", "max_event_exposure_usd",
    "max_category_exposure_pct", "max_total_exposure_pct", "max_daily_loss_usd", "kelly_fraction",
    "stop_loss_pct", "max_spread", "max_days_to_resolution", "max_markets_per_scan",
    "max_llm_calls_per_day", "max_daily_llm_budget_usd", "enable_live_arb",
    "resting_order_ttl_seconds", "auto_wrap_collateral", "auto_redeem_positions",
    "max_position_usd", "max_daily_loss_pct", "max_book_age_ms", "max_pair_skew_ms",
    "max_unhedged_ms", "max_unwind_loss_usd", "max_tx_gas_pol", "max_priority_fee_gwei",
    "max_fee_per_gas_gwei", "guardian_interval_seconds", "wallet_sync_interval_seconds",
})
LOOSER_IF_LOWER = frozenset({
    "min_edge", "min_confidence", "min_market_liquidity_usd", "min_market_volume_24h_usd",
    "min_hours_to_resolution", "annual_capital_hurdle_rate", "min_net_arb_edge_per_share",
    "llm_prior_shrinkage", "min_pol_gas", "prefer_maker_post_only", "cancel_open_orders_on_shutdown",
    "llm_price_move_trigger", "scan_interval_seconds",
})
PROBES = {"database": "Database", "polygon_rpc": "Polygon RPC", "polymarket": "Polymarket", "geoblock": "Region check"}
REAL = frozenset({"canary", "live"})  # modes that trade real money
RISK = {"paper": 0, "shadow": 0, "canary": 1, "live": 2}


def startup_mode(env_mode: str, saved: str | None) -> str:
    """A restart keeps the saved switch unless it risks more real money than .env allows."""
    if saved is None:
        return env_mode
    return saved if RISK.get(saved, 9) <= RISK[env_mode] else "paper"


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

        Raise ``NotSent`` only when nothing can have been broadcast. Only the finalized
        transaction receipt books the live outflow.
        """
        ...

    async def engine_state_changed(self, state: dict[str, Any]) -> None: ...

    async def settings_changed(self, changes: dict[str, Any]) -> None: ...

    async def switch_mode(self, mode: str, *, actor: str) -> int: ...

    # Optional (v0.3). The dashboard calls each only when the trader defines it, and falls back
    # to the database and saved settings when it is missing or returns None. None of them may
    # return a private key or credential.

    async def inspect_account_readiness(self) -> AccountReadiness | dict[str, Any] | None:
        """Verified per-operation readiness: session grant, approvals, closed-only flag, region."""

    async def generate_session_signer(self) -> dict[str, Any] | None:
        """Create the session signer once, or return it: ``{"address", "created"}``."""

    async def verify_session_grant(self, holder: str, signer: str, owner: str) -> SessionGrantEvidence | dict[str, Any] | None:
        """Read the owner's grant for ``signer`` on ``holder`` from the session registry."""

    async def authorize_session(
        self, *, owner_credential: SecretStr, holder: str, signer: str, verify_only: bool,
    ) -> SessionGrantEvidence | dict[str, Any] | None:
        """Sign the CLOB-only grant with temporary owner credentials, and keep nothing of them."""

    async def provision_v2_account(self) -> dict[str, Any] | None:
        """Builder flow: create the dedicated bot Deposit Wallet: ``{"holder_address", "evidence"}``."""

    async def get_bridge_assets(self) -> list[BridgeAssetInfo | dict[str, Any]] | None:
        """Source chains and tokens the Universal Bridge accepts."""

    async def get_bridge_deposit_instructions(
        self, holder: str, chain_id: str, token_address: str,
    ) -> BridgeDepositInstructions | dict[str, Any] | None:
        """Bridge deposit addresses that deliver to ``holder``, and only to it."""

    async def arm_canary(self, report: PromotionGateReport, *, actor: str) -> int | None:
        """Enter canary with its hard ceilings. Like ``switch_mode`` it persists the mode and returns closed requests."""


async def probe(name: str, settings: Settings, db: Database | None = None, *, timeout: float = 5.0) -> dict[str, Any]:
    """One read-only connection check. Signs nothing and only calls configured URLs."""
    if name not in PROBES:
        raise KeyError(name)
    t0 = time.monotonic()
    async with httpx.AsyncClient(timeout=timeout, follow_redirects=False) as client:
        result = await HealthDiagnostics(settings, db=db, http_client=client).test_connection(name)
    state, detail = ("ok" if result.ok else "fail"), result.detail
    return {
        "id": name, "name": PROBES[name], "state": state, "detail": detail,
        "ms": round((time.monotonic() - t0) * 1000), "at": time.time(), "testable": True,
    } | {k: v for k, v in result.metadata.items() if k in ("blocked", "country", "region", "geoblock_mode")}


@dataclass(eq=False)
class Runtime:
    """What every route and slice reads through: settings, database, sessions, trader."""

    settings: Settings
    db: Database
    sessions: SessionManager
    store: RuntimeStore
    verifier: str | None
    env_mode: str
    build: str
    ip_limiter: LoginRateLimiter
    user_limiter: LoginRateLimiter
    trader: Trader | None = None
    probes: dict[str, dict[str, Any]] = field(default_factory=dict)
    oauth: OAuthManager = field(init=False)
    hub: Hub = field(init=False)
    inbox: InboxService = field(init=False)
    ai_test_lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    action_lock: asyncio.Lock = field(default_factory=asyncio.Lock)

    def __post_init__(self) -> None:
        self.hub = Hub(Board(self).readers(), build=self.build, refresh=("engine", "inbox", "orders", "exposure"))
        self.inbox = InboxService(db=self.db, settings=self.settings, hub=self.hub)
        self.oauth = OAuthManager(self.settings, self.store, self.oauth_changed)

    async def oauth_changed(self) -> None:
        if self.trader is not None:
            await self.trader.settings_changed({"oauth": True})
        self.changed("health", "engine", "inbox")

    @classmethod
    async def open(cls, settings: Settings, db: Database, *, build: str) -> Runtime:
        """Settle everything that must be known before any loop starts."""
        secret = load_or_create_session_secret(settings.session_secret_path, settings.session_secret)
        store = RuntimeStore(settings, db, secret)
        await store.load()
        env_mode = settings.trading_mode.value
        saved = await db.get_runtime_setting("trading_mode")
        mode = startup_mode(env_mode, saved)  # a restart never turns paper into real money
        if saved and saved != mode:
            if saved in REAL and await db.list_orders(saved, statuses=OPEN_ORDER_STATUSES, limit=1):
                # A paper boot may not unlock the trading key to cancel a real quote.
                await db.set_engine_state("stopped", reason="Live orders need reconciliation")
                raise RuntimeError(
                    f"Open {saved} orders remain. Restart stopped with TRADING_MODE={saved} "
                    "to cancel and reconcile them before returning to simulation."
                )
            await db.close_open_requests_for_mode_switch(saved, actor="restart", new_mode=mode)
        elif saved != mode:
            await db.set_runtime_setting("trading_mode", mode)
        settings.trading_mode = TradingMode(mode)
        try:
            verifier = await asyncio.to_thread(
                resolve_password_verifier, settings.dashboard_password_hash, settings.dashboard_password
            )
        except ValueError as exc:
            log.error("Dashboard sign-in is off: %s", exc)
            verifier = None
        trusted = settings.trusted_proxies
        rt = cls(
            settings=settings,
            db=db,
            store=store,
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

        active = {settings.ai_provider(slot).provider for slot in SLOTS if settings.ai_provider(slot).enabled}
        await asyncio.gather(*(rt.oauth.status(name) for name in active if name in CLIS))
        return rt

    @property
    def mode(self) -> str:
        return self.settings.trading_mode.value

    def funding_address(self, wallet: dict[str, Any] | None) -> str | None:
        if self.mode not in REAL or not wallet or not wallet.get("eligibility_verified"):
            return None
        address = wallet.get("address") or ""
        if not is_checksum_address(address) or not int(address, 16):
            return None
        return address if address.lower() == self.settings.polymarket_funder_address.lower() else None

    async def deposit_address(self, wallet: dict[str, Any] | None) -> str | None:
        """Where to send money. A V2 holder shows in every mode once the engine verified it."""
        s = self.settings
        if s.connection_mode not in V2:
            return self.funding_address(wallet)
        holder = s.holder_address
        if not holder or holder.lower() == signer_address(s).lower():  # never the signer
            return None
        return holder if await verified_holder(self.db, s) else None

    async def ask(self, name: str, *args: Any, **kwargs: Any) -> Any:
        """Call an optional ``Trader`` method; None without an engine or when it predates it."""
        fn = getattr(self.trader, name, None)
        return await fn(*args, **kwargs) if fn else None

    async def readiness(self) -> tuple[AccountReadiness, bool]:
        """The engine's verified readiness, else what configuration and recorded evidence show."""
        found = await self.ask("inspect_account_readiness")
        if found:
            return AccountReadiness.model_validate(found), True
        s = self.settings
        grant = await stored_grant(self.db, s.holder_address, signer_address(s))
        return fallback_readiness(s, grant=grant, probe=self.probes.get("geoblock")), False

    async def promotion_report(self, *, target_mode: str | None = None) -> PromotionGateReport:
        readiness, verified = await self.readiness()
        _, _, report = await may_increase_risk(
            self.db, self.settings, mode=target_mode or TradingMode.CANARY,
            account_readiness=readiness if verified else None, check_engine_state=False,
        )
        return report

    async def withdraw_refusal(self) -> str | None:
        if block := self.settings.withdrawal_block:
            return block
        if self.mode in REAL:
            found = await self.ask("inspect_account_readiness")
            if found and not AccountReadiness.model_validate(found).can_withdraw:
                return "The engine reports that this account cannot withdraw."
        return None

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
        keys = (
            (self.ip_limiter, f"ip:{ip}"),
            (self.user_limiter, f"user:{self.settings.dashboard_username}"),
        )
        if self.verifier is None:
            raise HTTPException(503, "No valid dashboard password. Run polybot hash-password.")
        async with self.ip_limiter.guard():
            for limiter, key in keys:
                allowed, wait = limiter.check_allowed(key)
                if not allowed:
                    raise HTTPException(
                        429,
                        f"Too many wrong passwords. Try again in {math.ceil(wait / 60)} minutes.",
                        headers={"Retry-After": str(math.ceil(wait))},
                    )
            # Count in-flight attempts before yielding to the password worker.
            for limiter, key in keys:
                limiter.record_failure(key)
            name_ok = hmac.compare_digest(username.encode(), self.settings.dashboard_username.encode())
            good = await verify_password_async(password, self.verifier) and name_ok
            if good:
                for limiter, key in keys:
                    limiter.record_success(key)
                return
        await self.db.log_event("warning", "auth", "Wrong password", actor="anonymous", data={"ip": ip})
        self.changed("log")
        raise HTTPException(status, wrong)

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
        if self.mode in REAL:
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

        provider = s.ai_provider("primary")
        ai_on = s.ai_configured()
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
            row("ai", "Main AI", "unknown" if ai_on else "off", f"{provider.provider.value}, {provider.model}" if ai_on else "Not set up"),
            row("news", "News", "unknown" if news else "off", ", ".join(news) or "No news source is on, so the AI would forecast blind"),
            row("telegram", "Telegram", "unknown" if telegram else "off", "Set up" if telegram else "Not set up"),
        ]


async def runtime(request: Request) -> Runtime:
    return request.app.state.rt


RT = Annotated[Runtime, Depends(runtime)]
SAFE_METHODS = frozenset({"GET", "HEAD", "OPTIONS"})


async def guard(request: Request, rt: RT) -> SessionRecord:
    """Every /api route but sign-in: a live session, plus the CSRF token on anything that changes state."""
    existing = getattr(request.state, "session", None)
    if existing is not None and rt.sessions.is_session_active(existing.session_id):
        return existing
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


async def action_scope(request: Request, rt: RT, user: User) -> AsyncIterator[None]:
    # Mode changes and money actions must not overlap. Stop must never wait for either.
    if request.method in SAFE_METHODS or request.url.path in ("/api/control/halt", "/api/auth/logout"):
        yield
        return
    mode = rt.mode
    async with rt.action_lock:
        if mode != rt.mode:
            raise HTTPException(409, "Trading mode changed. Review the action again.")
        if not rt.sessions.is_session_active(user.session_id):
            raise HTTPException(401, "Sign in to continue.")
        yield


private = APIRouter(dependencies=[Depends(action_scope)])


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
    rt.changed()  # A rotated cookie may still have an active SSE connection.
    await rt.log("Signed in", actor=user, ip=rt.client_ip(request))
    return {"ok": True, "username": user, "csrf_token": rt.sessions.generate_csrf_token(rec.session_id), "mode": rt.mode}


@private.get("/auth/me")
async def me(user: User, rt: RT) -> dict[str, Any]:
    return {"ok": True, "username": user.username, "csrf_token": rt.sessions.generate_csrf_token(user.session_id), "mode": rt.mode}


@router.get("/auth/session")
async def session_status(request: Request, rt: RT) -> dict[str, bool]:
    session = rt.sessions.verify_session_cookie(request.cookies.get(rt.sessions.cookie_name), touch=False)
    return {"signed_in": session is not None}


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
        yield rt.db.redactor.scrub_public(message)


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
    return [log_view(r) for r in await rt.db.list_events(mode=rt.mode, level=level, before_id=before, limit=limit)]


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
@private.post("/engine/resume")
async def resume(request: Request, user: User, rt: RT, body: PasswordBody | None = None) -> dict[str, Any]:
    current = await rt.db.get_engine_state()
    if rt.mode in REAL and current["state"] == "stopped":
        await rt.require_password(request, user.username, body.password if body else "", wrong="That password is not right. Trading is still stopped.")
    if rt.mode in REAL:
        readiness, verified = await rt.readiness()
        allowed, reasons, _ = await may_increase_risk(
            rt.db, rt.settings, account_readiness=readiness if verified else None,
            check_engine_state=False, persist_gate=True,
        )
        if not allowed:
            raise HTTPException(409, "Resume blocked by promotion gate. " + ", ".join(reasons))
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
    rt.changed("engine", "orders", "exposure", "decisions")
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
    rt.changed("orders", "engine", "exposure", "decisions")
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
    if outcome:
        clauses.append("traded = ?")
        params.append(int(outcome == "traded"))
    if skip:
        clauses.append("skip_code = ?")
        params.append(skip)
    if before is not None:
        clauses.append("id < ?")
        params.append(before)
    rows = await rt.rows(f"{DECISION_SQL} WHERE {' AND '.join(clauses)} ORDER BY id DESC LIMIT ?", *params, limit)
    return [decision_summary(r) for r in rows]


@private.get("/decisions/{did}")
async def decision(did: int, rt: RT) -> dict[str, Any]:
    rows = await rt.rows(DECISION_SQL + " WHERE d.id=? AND d.mode=?", did, rt.mode)
    if not rows:
        raise HTTPException(404, "No such decision in this mode.")
    row = rows[0]
    trace = loads(row["trace_json"], {})
    rationale = loads(row["rationale_json"], {})
    summary = decision_summary(row)
    ensemble = loads(row["ensemble_json"], {})
    votes = ensemble.get("role_votes") or []
    rules = await rt.rows(
        "SELECT oracle_kind, dispute_hazard FROM market_rule_versions WHERE market_id = ? AND rules_hash = ?",
        row["market_id"], row["rules_hash"],
    )
    rules = rules[0] if rules else trace.get("rules") or {}
    scoring = await rt.rows(
        "SELECT COALESCE(o.is_scoring,k.is_scoring) AS is_scoring FROM orders o LEFT JOIN order_markouts k ON o.id=k.order_id "
        "WHERE o.decision_id = ? AND o.mode = ? AND COALESCE(o.is_scoring,k.is_scoring) IS NOT NULL "
        "ORDER BY o.created_at DESC, k.recorded_at DESC LIMIT 1",
        did, rt.mode,
    )

    def own(p_yes: float | None) -> float | None:
        return None if p_yes is None else (1 - p_yes if summary["side"] == "NO" else p_yes)
    orders = await rt.rows(
        "SELECT id, side, outcome, price, requested_size AS size, filled_size AS filled, status, created_at "
        "FROM orders WHERE decision_id = ? AND mode = ? ORDER BY created_at", did, rt.mode,
    )
    positions = await rt.rows(
        "SELECT id, outcome, shares, avg_entry_price AS entry, status, realized_pnl_usd AS realized, opened_at, closed_at "
        "FROM positions WHERE decision_id = ? AND mode = ? ORDER BY opened_at", did, rt.mode,
    )
    mid = ensemble.get("p_market_mid")
    return summary | {
        "rules": {
            "hash": row["rules_hash"] or rules.get("rules_hash", ""),
            "oracle_kind": rules.get("oracle_kind"), "dispute_hazard": rules.get("dispute_hazard"),
        },
        "votes": votes,
        "ensemble": {
            "disagreement": row["disagreement_std"], "uncertainty": ensemble.get("uncertainty_band"),
            "haircut": ensemble.get("dispute_haircut"),
        },
        # All for the side the bot would buy, like the rest of the inspector.
        "waterfall": {
            "mid": summary["mid"] if mid is None else own(mid), "extremized": own(row["p_extremized"]),
            "blended": own(row["p_blended"]), "quote": (trace.get("quote") or {}).get("price", summary["ask"]),
        },
        "llm_action": trace.get("llm_action") or (votes[0].get("recommended_action") if votes else None),
        "engine_action": row["recommended_action"],
        "maker_scoring": bool(scoring[0]["is_scoring"]) if scoring else None,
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
@private.post("/wallet/withdraw")
async def draft_withdrawal(body: DraftBody, user: User, rt: RT) -> dict[str, Any]:
    """Check the address and amount, and save exactly what would be sent, for review."""
    if refusal := await rt.withdraw_refusal():
        raise HTTPException(403, refusal)
    real = rt.mode in REAL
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
    if real and live is None:
        raise HTTPException(503, NO_ENGINE)
    own = {a.lower() for a in (rt.settings.polymarket_funder_address, rt.settings.holder_address, signer_address(rt.settings),
                               (live or {}).get("address"), (live or {}).get("signer")) if a}
    if to.lower() in own:
        raise HTTPException(422, "That is the bot's own address.")
    if to.lower() in KNOWN_BLOCKED_CONTRACTS:
        raise HTTPException(422, "That is a Polymarket or token contract, not a wallet. Anything sent there is lost.")
    if not real:
        available = Decimal(str((await rt.db.get_account(rt.mode))["cash_usd"]))
    else:
        available = Decimal(str(live.get("usdce") or 0))
        if live.get("wallet_type") == "eoa":  # Only EOAs can unwrap pUSD for a USDC.e transfer.
            available += Decimal(str(live.get("pusd") or 0))
    if body.amount > available:
        raise HTTPException(422, f"That is more than the {available:.2f} available.")
    if body.action_id:
        req = await rt.rows("SELECT mode, status, kind, amount_usd FROM action_requests WHERE id = ?", body.action_id)
        if not req or req[0]["mode"] != rt.mode or req[0]["status"] not in ("open", "snoozed"):
            raise HTTPException(409, "That request is no longer open.")
        if req[0]["kind"] != "PROFIT_AVAILABLE" or body.amount > Decimal(str(req[0]["amount_usd"] or 0)):
            raise HTTPException(422, "The amount must fit the reviewed profit request.")

    checks = [
        {"ok": True, "text": "Address checksum is valid"} if has_checksum
        else {"ok": False, "text": "Pasted without a checksum, so a typo would not be caught"},
        {"ok": True, "text": "You have sent to this address before"} if await rt.db.has_confirmed_destination(rt.mode, to)
        else {"ok": False, "text": "First time sending to this address"},
        {"ok": True, "text": f"Balance covers it: {available:.2f} available"},
    ]
    if real:
        pol = float(live.get("pol") or 0)
        if live.get("wallet_type") in SPONSORED:
            checks.append({"ok": True, "text": "Gas is sponsored for this wallet, so no POL is needed"})
        else:
            checks.append({"ok": pol >= rt.settings.min_pol_gas, "text": f"Gas: {pol:.2f} POL" + ("" if pol >= rt.settings.min_pol_gas else f", below the {rt.settings.min_pol_gas} you set")})
        checks += await rt.trader.check_destination(to)
    else:
        checks.append({"ok": True, "text": "Paper mode: nothing leaves a real wallet"})
    try:
        record = await request_withdrawal(
            rt.db, TradingMode(rt.mode), live["address"] if real else "paper",
            body.amount, to, actor=user.username, action_request_id=body.action_id,
            token_symbol="USDC.e" if real else "pUSD",
            checks={"items": checks, "channel": "dashboard"}, ttl_minutes=WITHDRAWAL_TTL_MINUTES,
        )
    except (ValueError, KeyError):
        raise HTTPException(422, "The amount or funding wallet could not be verified.") from None
    await rt.log(f"Drafted a withdrawal of {body.amount} {record.token_symbol} to {to}", actor=user.username, withdrawal=record.id)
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
    live = rt.mode in REAL
    async def reauthenticate() -> None:
        await rt.require_password(request, user.username, body.password if body else "", wrong="That password is not right. Nothing was sent.")
        if not rt.sessions.is_session_active(user.session_id):
            raise HTTPException(401, "Sign in to continue.")
        rt.need_trader()

    if refusal := await rt.withdraw_refusal():  # the connection may have changed since the draft
        raise HTTPException(403, refusal)

    async def execute(claimed: dict[str, Any]) -> WithdrawalExecutionResult:
        if not live:
            return WithdrawalExecutionResult(status="confirmed")
        try:
            sent = await rt.need_trader().send_withdrawal(claimed)
        except NotSent:
            return WithdrawalExecutionResult(status="failed", error="Withdrawal preflight failed.")
        return WithdrawalExecutionResult(status=sent["status"], tx_hash=sent.get("tx_hash"))

    try:
        updated = await rt.inbox.confirm_withdrawal(
            wid, w["mode"], actor=user.username, execute_fn=execute, reauthenticate=reauthenticate
        )
    except (WithdrawalClaimError, WithdrawalValidationError):
        current = await own_withdrawal(rt, wid)
        if current["status"] == "expired":
            rt.changed("wallet")
            raise HTTPException(410, "This request expired. Nothing was sent. Start again.") from None
        raise HTTPException(409, "This withdrawal is no longer available for confirmation.") from None
    return withdrawal_view(updated)


@private.post("/withdrawals/{wid}/reject")
async def reject_withdrawal(wid: str, user: User, rt: RT) -> dict[str, Any]:
    await own_withdrawal(rt, wid)
    if not await rt.inbox.reject_withdrawal(wid, rt.mode, actor=user.username):
        raise HTTPException(409, "Only a withdrawal still waiting for review can be cancelled.")
    return withdrawal_view(await rt.db.get_withdrawal(wid))


# --- Wallet ------------------------------------------------------------------------------


async def confirm_live(rt: Runtime, request: Request, user: SessionRecord, password: str) -> None:
    if rt.mode in REAL:
        await rt.require_password(request, user.username, password)
        if not rt.sessions.is_session_active(user.session_id):
            raise HTTPException(401, "Sign in to continue.")


@private.post("/wallet/init")
async def init_wallet(rt: RT, request: Request, user: User, body: PasswordBody | None = None) -> dict[str, str]:
    await confirm_live(rt, request, user, body.password if body else "")
    settings = rt.settings
    if settings.polymarket_private_key or settings.keystore_path.exists():
        raise HTTPException(409, "A wallet already exists. Nothing changed.")
    if rt.mode in REAL:
        raise HTTPException(409, "Switch to paper before creating a new wallet.")
    try:
        address = await asyncio.to_thread(initialize_wallet, settings)
    except (OSError, ValueError):
        raise HTTPException(409, "Could not create the wallet. Check private file paths and permissions.") from None
    updates = {"wallet_password_file": settings.wallet_password_file or str(settings.keystore_path.with_name("wallet.password"))}
    if settings.connection_mode in (ConnectionMode.BUILDER_BOT, ConnectionMode.RELAYER_ACCOUNT, ConnectionMode.LEGACY_SMART_WALLET):
        if not settings.owner_address:
            updates["owner_address"] = address
    elif settings.connection_mode != ConnectionMode.SESSION_KEY and not settings.polymarket_funder_address and settings.polymarket_wallet_type == "eoa":
        updates["polymarket_funder_address"] = address
    await rt.store.save(updates)
    await rt.log("Created an encrypted wallet", actor=user.username)
    rt.changed("wallet", "health", "engine", "inbox")
    return {"address": address}


@private.get("/wallet/qr.svg")
async def wallet_qr(rt: RT, expected: str | None = Query(None, alias="for")) -> Response:
    live = await rt.trader.wallet() if rt.trader else None
    address = await rt.deposit_address(live)
    if not address or expected and expected != address:
        raise HTTPException(409, "Verify the funding holder before requesting a deposit code.")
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
    changes = body.changes
    if "enable_telegram_withdraw_confirm" in changes:
        changes["enable_telegram_withdrawals"] = changes.pop("enable_telegram_withdraw_confirm")
    try:
        updates = changes_for(rt.settings, changes)
    except ValidationError:
        raise HTTPException(422, "Invalid setting. Check the model, reasoning effort and limits.") from None
    except ValueError as exc:
        raise HTTPException(422, str(exc)) from None

    diff = []
    confirm = False
    for key, new in updates.items():
        old = getattr(rt.settings, key)
        if key in SECRET_FIELDS or key in SLOTS or isinstance(new, str):
            diff.append({"key": key})
            confirm = True
            continue
        diff.append({"key": key, "old": old, "new": new})
        zero_disables = key in {"max_daily_llm_budget_usd", "max_daily_loss_pct", "max_position_usd"}
        if (key in LOOSER_IF_HIGHER and (new > old or zero_disables and new == 0)) or (
            key in LOOSER_IF_LOWER and new < old
        ) or key not in LOOSER_IF_HIGHER | LOOSER_IF_LOWER:
            confirm = True
    if confirm:
        await confirm_live(rt, request, user, body.password)
    if updates:
        try:
            await rt.store.save(updates)
        except ValueError as exc:
            raise HTTPException(409, str(exc)) from None
        if rt.trader is not None:
            await rt.trader.settings_changed(updates)
        await rt.log("Changed settings: " + ", ".join(updates), actor=user.username)
        rt.changed("account", "exposure", "engine", "health", "inbox", "wallet")
    return {"changed": diff, "settings": rt.settings.to_public_dict()}


@private.get("/oauth/status")
async def oauth_status(rt: RT) -> dict[str, Any]:
    statuses = await asyncio.gather(*(rt.oauth.status(provider) for provider in CLIS))
    return dict(zip(CLIS, statuses, strict=True))


class OAuthBody(PasswordBody, extra="forbid"):
    token: str = Field("", max_length=16384)
    code_or_url: str = Field("", max_length=16384)


@private.post("/oauth/{provider}/{action}")
async def oauth_action(
    provider: Literal["codex_oauth", "antigravity_oauth", "claude_oauth"],
    action: Literal["start", "complete", "logout"],
    rt: RT, request: Request, user: User, body: OAuthBody | None = None,
) -> dict[str, Any]:
    body = body or OAuthBody()
    await confirm_live(rt, request, user, body.password)
    try:
        if action == "start":
            result = await rt.oauth.start(provider)
        elif action == "logout":
            result = await rt.oauth.logout(provider)
        else:
            value = body.token if provider == "codex_oauth" else body.code_or_url
            result = await rt.oauth.complete(provider, value)
    except OAuthError as exc:
        raise HTTPException(422, str(exc)) from None
    await rt.log(f"{provider} sign-in action: {action}", actor=user.username)
    return result


class AITestBody(BaseModel):
    slot: Literal["primary", "fallback", "tertiary"] = "primary"


@router.post("/ai/test")
async def test_ai(body: AITestBody, user: User, rt: RT) -> dict[str, Any]:
    """A real, quota-counted forecast of a fixed question. Never creates a trade decision."""
    if rt.ai_test_lock.locked():
        raise HTTPException(409, "An AI test is running.")
    async with rt.ai_test_lock:
        slot = body.slot
        if not rt.settings.ai_configured(slot):
            raise HTTPException(409, "Save and connect this provider before testing.")
        mode = rt.mode
        live_router = getattr(rt.trader, "llm_router", None)
        router = live_router or FallbackLLMRouter.from_settings(rt.settings, db=rt.db)
        own = None
        client = getattr(router, slot, None)
        if client is None:  # a router may hold fewer slots than are saved: test this one alone
            config = rt.settings.ai_provider(slot)
            client = own = build_llm_client(
                config.provider, settings=rt.settings.model_copy(update={"fallback": config}), is_fallback=True,
            )
        market = MarketCandidate(
            market_id="test", condition_id="test", slug="test", question="Will a fair coin land heads?",
            yes_token_id="yes", no_token_id="no", yes_price=0.5, no_price=0.5,
        )
        start = time.monotonic()
        try:
            await router.check_quota()
            async with asyncio.timeout(rt.settings.llm_timeout_seconds):
                result = await client.forecast(market, ResearchBundle(query=market.question))
        except LLMQuotaExceededError as exc:
            raise HTTPException(429, str(exc)) from None
        except (LLMError, httpx.HTTPError, TimeoutError, ValueError, RuntimeError):
            raise HTTPException(502, "AI test failed. Check sign-in, model access, endpoint and timeout.") from None
        finally:
            if live_router is None:
                await router.aclose()
            if own is not None:
                await own.aclose()
        latency = round((time.monotonic() - start) * 1000)
        key = f"ai_tests:{mode}:{utc_now().date()}"
        spend, calls = await rt.db.get_runtime_setting(key, [0.0, 0])
        await rt.db.set_runtime_setting(key, [spend + result.estimated_cost_usd, calls + 1])
        await rt.log(f"Tested {slot} AI in {latency} ms", actor=user.username)
        rt.changed("health")
        return {
            "provider": result.provider_name, "model": result.model_name,
            "probability_yes": result.raw_probability_yes, "latency_ms": latency,
        }


class ModeBody(BaseModel):
    mode: TradingMode
    password: str = Field("", max_length=1024)


async def gate_real_money(rt: Runtime, new: str) -> PromotionGateReport:
    """Canary and live need the shadow evidence, unless you turned the gate off, and every go-live check."""
    report = await rt.promotion_report(target_mode=new)
    await persist_promotion_gate_run(rt.db, new, report)
    if not report.eligible_for_canary:
        raise HTTPException(409, "The shadow promotion gate is not met. " + " ".join(report.blocking_reasons))
    failed = [c["label"] for c in await rt.golive() if not c.get("ok")]
    if failed:
        raise HTTPException(409, f"Not ready for {new} trading: " + "; ".join(failed) + ".")
    return report


@private.post("/mode")
async def switch_mode(body: ModeBody, request: Request, user: User, rt: RT) -> dict[str, Any]:
    new, old = body.mode.value, rt.mode
    if new == old:
        return {"mode": new, "closed_requests": 0}
    await rt.require_password(request, user.username, body.password, wrong="That password is not right. The mode did not change.")
    report = await gate_real_money(rt, new) if new in REAL else None
    async with rt.hub.snapshot_lock:
        if not rt.sessions.is_session_active(user.session_id):
            raise HTTPException(401, "Sign in to continue.")
        closed = await rt.ask("arm_canary", report, actor=user.username) if new == "canary" else None
        if closed is None:
            closed = (
                await rt.trader.switch_mode(new, actor=user.username) if rt.trader is not None
                else await rt.db.close_open_requests_for_mode_switch(old, actor=user.username, new_mode=new)
            )
        rt.settings.trading_mode = TradingMode(new)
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
    await rt.log(f"Tested {result['name']}: {result['state']}", actor=user.username, detail=result.get("detail", ""))
    rt.changed("health")
    return result


# --- V2 account, session signer and Universal Bridge ---------------------------------------


async def account_view(rt: Runtime) -> dict[str, Any]:
    """Public addresses, which credentials are saved, and readiness. Never a key or secret."""
    s = rt.settings
    readiness, verified = await rt.readiness()
    probe = rt.probes.get("geoblock") or {}
    return {
        "mode": rt.mode,
        "connection_mode": s.connection_mode.value,
        "holder_address": s.holder_address,
        "owner_address": s.owner_address,
        "signer_address": readiness.signer_address or signer_address(s),
        "session_signer_address": signer_address(s),
        "relayer_api_key_address": s.relayer_api_key_address,
        "builder_code": s.builder_code,
        "configured": {name: has(getattr(s, name)) for name in sorted(ACCOUNT_SECRETS)},
        "readiness": readiness.model_dump(mode="json"),
        "verified": verified and (s.connection_mode not in V2 or await verified_holder(rt.db, s)),
        "deposit_address": await rt.deposit_address(await rt.trader.wallet() if rt.trader else None),
        "withdraw_blocked": await rt.withdraw_refusal(),
        "region": {
            "mode": readiness.geoblock_mode.value, "label": REGION_WORDS[readiness.geoblock_mode],
            "country": readiness.country_code, "checked_at": probe.get("at"),
        },
    }


def same(evidence: SessionGrantEvidence, holder: str, signer: str) -> SessionGrantEvidence:
    if evidence.holder_address.lower() != holder.lower() or evidence.signer_address.lower() != signer.lower():
        raise HTTPException(502, "The engine answered for a different holder or signer. Nothing was recorded.")
    return evidence


@private.get("/account")
async def account(rt: RT) -> dict[str, Any]:
    return await account_view(rt)


@private.post("/account/session-signer")
async def session_signer(user: User, rt: RT) -> dict[str, Any]:
    """Create the signer once, or show it. Only its public address ever leaves the server."""
    found = await rt.ask("generate_session_signer") or {}
    address, created = found.get("address") or signer_address(rt.settings), bool(found.get("created"))
    if not address:
        key, address = new_session_key()
        try:
            updates = changes_for(rt.settings, {"session_private_key": key})
        except ValueError as exc:
            raise HTTPException(409, str(exc)) from None
        await rt.store.save(updates)
        if rt.trader is not None:
            await rt.trader.settings_changed(updates)
        created = True
    if not is_address(address):
        raise HTTPException(502, "The engine returned no valid signer address.")
    if created:
        await rt.log("Created the session signer", actor=user.username, address=address)
        rt.changed("wallet", "health")
    return {"address": to_checksum_address(address), "created": created}


class VerifyBody(BaseModel, extra="forbid"):
    holder_address: str = Field(max_length=100)
    owner_address: str = Field("", max_length=100)
    valid_until: AwareDatetime | None = None


@private.post("/account/verify")
async def verify_account(body: VerifyBody, user: User, rt: RT) -> dict[str, Any]:
    """Save the Deposit Wallet and record its owner's grant. Only the engine can verify it on-chain."""
    s = rt.settings
    if s.connection_mode in {ConnectionMode.RELAYER_ACCOUNT, ConnectionMode.BUILDER_BOT}:
        if not await rt.ask("verify_deposit_holder", body.holder_address, body.owner_address):
            raise HTTPException(409, "Save the matching owner and Deposit Wallet before verifying.")
        await rt.log("Verified Deposit Wallet deployment", actor=user.username, holder=s.holder_address)
        rt.changed("wallet", "health")
        return await account_view(rt)
    signer = signer_address(s)
    if not signer:
        raise HTTPException(409, "Generate the session signer first.")
    try:
        updates = changes_for(s, {"holder_address": body.holder_address.strip(), "owner_address": body.owner_address.strip()})
    except ValidationError:
        raise HTTPException(422, "Enter Polygon addresses.") from None
    except ValueError as exc:
        raise HTTPException(422, str(exc)) from None
    holder, owner = updates.get("holder_address", s.holder_address), updates.get("owner_address", s.owner_address)
    if not holder:
        raise HTTPException(422, "Enter the Deposit Wallet holder address.")
    if holder.lower() == signer.lower():
        raise HTTPException(422, "That is the session signer. The holder is the Deposit Wallet that keeps the money.")
    if updates:
        await rt.store.save(updates)
        if rt.trader is not None:
            await rt.trader.settings_changed(updates)
    found = await rt.ask("verify_session_grant", holder, signer, owner)
    evidence = same(SessionGrantEvidence.model_validate(found), holder, signer) if found else SessionGrantEvidence(
        holder_address=holder, signer_address=signer, owner_address=owner, scopes=("clob",), valid_until=body.valid_until,
    )
    await record_grant(rt.db, s, evidence)
    verified = bool(evidence.verified_at and evidence.registry_active)
    await rt.log("Verified the session grant" if verified else "Recorded an unverified session grant", actor=user.username, holder=holder)
    rt.changed("wallet", "health")
    return await account_view(rt)


class AuthorizeBody(PasswordBody, extra="forbid"):
    owner_credential: SecretStr = Field(min_length=1, max_length=16384)
    verify_only: bool = False


@private.post("/account/authorize-session")
async def authorize_session(body: AuthorizeBody, request: Request, user: User, rt: RT) -> dict[str, Any]:
    """One-step owner grant: the engine signs with the temporary owner credentials and keeps nothing."""
    await rt.require_password(request, user.username, body.password, wrong="That password is not right. Nothing was signed.")
    s, signer = rt.settings, signer_address(rt.settings)
    if s.connection_mode != ConnectionMode.SESSION_KEY or not (s.holder_address and s.owner_address and signer):
        raise HTTPException(409, "Save the Deposit Wallet holder, owner and session signer first.")
    if getattr(rt.trader, "authorize_session", None) is None:
        raise HTTPException(503, NO_ENGINE)
    found = await rt.ask("authorize_session", owner_credential=body.owner_credential, holder=s.holder_address, signer=signer, verify_only=body.verify_only)
    if not found:
        raise HTTPException(502, "The engine did not return a grant. Nothing was recorded.")
    evidence = same(SessionGrantEvidence.model_validate(found), s.holder_address, signer)
    if evidence.owner_address.lower() != s.owner_address.lower():
        raise HTTPException(502, "The grant is for another owner.")
    await record_grant(rt.db, s, evidence)
    await rt.log("Verified the session signer for CLOB trading", actor=user.username, holder=s.holder_address, valid_until=str(evidence.valid_until))
    rt.changed("wallet", "health")
    return await account_view(rt)


@private.post("/account/provision")
async def provision_account(user: User, rt: RT) -> dict[str, Any]:
    """Builder flow: the engine creates the dedicated bot Deposit Wallet."""
    s = rt.settings
    if s.connection_mode != ConnectionMode.BUILDER_BOT:
        raise HTTPException(409, "Choose the Builder bot connection and save it first.")
    if not all(has(getattr(s, f"builder_api_{k}")) for k in ("key", "secret", "passphrase")):
        raise HTTPException(409, "Save the Builder API key, secret and passphrase first.")
    if rt.mode in REAL:
        raise HTTPException(409, "Switch to paper before changing wallet identity.")
    if getattr(rt.trader, "provision_v2_account", None) is None:
        raise HTTPException(503, NO_ENGINE)
    found = await rt.ask("provision_v2_account") or {}
    holder = found.get("holder_address") or ""
    if not is_address(holder) or holder.lower() == signer_address(s).lower():
        raise HTTPException(502, "The engine returned no usable Deposit Wallet address.")
    try:
        updates = changes_for(s, {"holder_address": holder, "owner_address": found.get("owner_address", s.owner_address)})
    except ValueError as exc:
        raise HTTPException(409, str(exc)) from None
    if updates:
        await rt.store.save(updates)
        await rt.trader.settings_changed(updates)
    if found.get("evidence"):
        evidence = SessionGrantEvidence.model_validate(found["evidence"])
        await record_grant(rt.db, s, same(evidence, s.holder_address, evidence.signer_address))
    await rt.log("Provisioned the bot Deposit Wallet", actor=user.username, holder=s.holder_address)
    rt.changed("wallet", "health")
    return await account_view(rt)


@private.get("/account/bridge/assets")
async def bridge_assets(rt: RT) -> dict[str, Any]:
    found = await rt.ask("get_bridge_assets")
    assets = [BridgeAssetInfo.model_validate(a) for a in found] if found else list(DIRECT)
    return {
        "assets": [a.model_dump(mode="json") for a in assets],
        "source": "bridge" if found else "built-in",
        "holder_address": await rt.deposit_address(await rt.trader.wallet() if rt.trader else None),
    }


class BridgeBody(BaseModel, extra="forbid"):
    chain_id: str = Field(max_length=32, pattern=r"^[0-9A-Za-z_-]+$")
    token_address: str = Field(max_length=100)


@private.post("/account/bridge/deposit")
async def bridge_deposit(body: BridgeBody, rt: RT) -> dict[str, Any]:
    """Where each source token goes so it arrives at the verified holder, and never the signer."""
    holder = await rt.deposit_address(await rt.trader.wallet() if rt.trader else None)
    if not holder:
        raise HTTPException(409, "Verify the Deposit Wallet holder before funding it.")
    if direct_deposit(body.chain_id, body.token_address):
        found = BridgeDepositInstructions(
            holder_address=holder, addresses={body.chain_id: holder},
            note="Polygon pUSD and USDC.e go straight to the holder. No bridge is needed.",
        )
    else:
        if getattr(rt.trader, "get_bridge_deposit_instructions", None) is None:
            raise HTTPException(503, "Cross-chain deposit addresses come from the Universal Bridge, which needs the trading engine running.")
        answer = await rt.ask("get_bridge_deposit_instructions", holder, body.chain_id, body.token_address)
        if not answer:
            raise HTTPException(502, "The bridge did not return a deposit address.")
        found = BridgeDepositInstructions.model_validate(answer)
    signer = signer_address(rt.settings).lower()
    if found.holder_address.lower() != holder.lower() or signer and signer in {a.lower() for a in found.addresses.values()}:
        raise HTTPException(502, "The bridge answered for a different address. Nothing is shown.")
    return found.model_dump(mode="json")


# --- Shadow to canary promotion ------------------------------------------------------------


@private.get("/promotion/status")
async def promotion_status(rt: RT) -> dict[str, Any]:
    s = rt.settings
    report = await rt.promotion_report()
    nav = await rt.db.get_daily_nav_risk_metrics(rt.mode)
    golive = await rt.golive()
    can_arm = report.eligible_for_canary and all(c.get("ok") for c in golive)
    can_go_live = can_arm and (await rt.promotion_report(target_mode="live")).eligible_for_canary
    return {
        "mode": rt.mode,
        "report": report.model_dump(mode="json"),
        "enforced": s.enforce_shadow_promotion_gate,
        "targets": {"clusters": s.promotion_min_resolved_clusters, "days": s.promotion_min_shadow_days},
        "nav": {
            "daily_pnl": nav["daily_pnl_usd"], "drawdown": nav["peak_drawdown_usd"], "nav": nav["current_nav_usd"],
            "checkpointed": nav["has_checkpoint"], "loss_cap": s.canary_daily_loss_limit_usd,
            "drawdown_cap": s.canary_max_drawdown_usd,
        },
        "canary": {"bankroll": s.canary_max_bankroll_usd, "order_risk": s.canary_max_order_risk_usd},
        "golive": golive,
        "can_arm": can_arm, "can_go_live": can_go_live,
    }


@private.post("/promotion/arm-canary")
async def arm_canary(request: Request, user: User, rt: RT, body: PasswordBody | None = None) -> dict[str, Any]:
    return await switch_mode(ModeBody(mode=TradingMode.CANARY, password=body.password if body else ""), request, user, rt)


router.include_router(private)
