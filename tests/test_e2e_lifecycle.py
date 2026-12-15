"""Stage 3 End-to-End Lifecycle Integration Tests.

Drives the real FastAPI app + BotTrader + BotEngine + PaperPolymarketAdapter + SQLite +
FallbackLLMRouter + ResearchAggregator + InboxService + unified SSE Hub through a full
realistic paper-trading cycle using deterministic mock HTTP transports (zero external network).
"""

from __future__ import annotations

import asyncio
import json
import logging
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from time import time_ns
from types import SimpleNamespace
from typing import Any

import httpx
import pytest
from eth_utils import to_checksum_address
from polymarket import AsyncSecureClient, Market, OrderBook
from pydantic import SecretStr
from uvicorn.logging import AccessFormatter

from polybot.cli import render_deploy
from polybot.config import RedactingLogFilter, Settings
from polybot.main import build_app
from polybot.models import (
    LLMProviderKind,
    OrderRecord,
    OrderSide,
    OutcomeSide,
    PositionRecord,
    SettlementRoute,
    StrategyKind,
    TradingMode,
)
from polybot.notify.sse import ALL_SLICE_NAMES
from polybot.notify.sse import Hub as NotifyHub
from polybot.runtime_bridge import BotTrader, build_trader_factory
from polybot.security import hash_password
from polybot.web.stream import Hub as WebHub

ROOT = Path(__file__).resolve().parent.parent
PASSWORD = "Stage3-E2E-Password!"
CONDITION_ID = "0x" + "cd" * 32
YES_TOKEN = str(2**170 + 2**45 + 1)
NO_TOKEN = str(2**171 + 2**46 + 2)
DEST_WALLET = to_checksum_address("0x7777777777777777777777777777777777777777")


class FakePublicClient:
    """Offline stand-in for polymarket.AsyncPublicClient returning SDK 0.24.0 shapes."""

    def __init__(self, markets: list[Market], books: dict[str, OrderBook]) -> None:
        self._markets = {m.id: m for m in markets}
        self._books = books
        self.closed = False

    async def list_markets(self, **_: Any):
        yield SimpleNamespace(items=list(self._markets.values()))

    async def get_market(self, *, id: str) -> Market:
        return self._markets[id]

    async def get_order_book(self, asset_id: str) -> OrderBook:
        return self._books[asset_id]

    async def close(self) -> None:
        self.closed = True


def make_sdk_market(*, days_out: float = 14.0) -> Market:
    end_dt = (datetime.now(UTC) + timedelta(days=days_out)).isoformat().replace("+00:00", "Z")
    return Market.model_validate(
        {
            "version": "v1",
            "id": "mkt-e2e-1",
            "slug": "fed-cuts-rates-e2e",
            "question": "Will the Federal Reserve cut interest rates at its next meeting?",
            "category": "Macro",
            "conditionId": CONDITION_ID,
            "negRisk": False,
            "active": True,
            "closed": False,
            "acceptingOrders": True,
            "enableOrderBook": True,
            "endDate": end_dt,
            "outcomes": ["No", "Yes"],  # intentionally reversed Gamma label order
            "outcomePrices": ["0.52", "0.48"],
            "clobTokenIds": [NO_TOKEN, YES_TOKEN],
            "events": [{"id": "evt-fomc", "title": "FOMC Decision"}],
            "liquidityNum": "45000",
            "volume24hr": "18000",
            "bestBid": "0.47",
            "bestAsk": "0.49",
            "spread": "0.02",
            "feesEnabled": True,
            "orderMinSize": "5",
            "orderPriceMinTickSize": "0.01",
            "feeSchedule": {"rate": "0.05", "exponent": 1, "takerOnly": True, "rebateRate": "0.2"},
        }
    )


def make_reversed_sdk_book(
    asset_id: str,
    *,
    bids: tuple[tuple[str, str], ...],
    asks: tuple[tuple[str, str], ...],
) -> OrderBook:
    """SDK 0.24.0 order: bids ascending (best_bid = bids[-1]), asks descending (best_ask = asks[-1])."""
    return OrderBook.model_validate(
        {
            "market": CONDITION_ID,
            "asset_id": asset_id,
            "timestamp": str(time_ns() // 1_000_000),
            "tick_size": "0.01",
            "min_order_size": "5",
            "neg_risk": False,
            "bids": [{"price": p, "size": s} for p, s in bids],
            "asks": [{"price": p, "size": s} for p, s in asks],
        }
    )


def make_mock_rss_client() -> httpx.AsyncClient:
    rss_xml = """<?xml version="1.0" encoding="UTF-8"?>
    <rss version="2.0"><channel><title>Google News</title>
      <item>
        <title>Fed governors signal 25bps rate cut likely after cooling inflation print</title>
        <link>https://news.example.com/fed-rate-cut-signal?utm_source=rss</link>
        <description>Multiple FOMC officials pointed to softer core PCE data.</description>
        <pubDate>Tue, 15 Dec 2026 10:00:00 GMT</pubDate>
      </item>
      <item>
        <title>Bond markets price in higher probability of next-meeting Fed cut</title>
        <link>https://markets.example.com/treasury-pricing</link>
        <description>CME FedWatch implied odds surged following payroll revisions.</description>
        <pubDate>Tue, 15 Dec 2026 11:00:00 GMT</pubDate>
      </item>
    </channel></rss>
    """

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, text=rss_xml, headers={"content-type": "application/rss+xml"})

    return httpx.AsyncClient(transport=httpx.MockTransport(handler))


def make_mock_llm_client() -> httpx.AsyncClient:
    forecast_json = json.dumps(
        {
            "probability_yes": 0.78,
            "confidence": 0.86,
            "why_bullets": [
                {"text": "Cooling core PCE increases FOMC cut odds.", "sources": [1]},
                {"text": "Bond futures repriced toward a cut.", "sources": [2, 99]},
            ],
            "key_risks": ["Unexpected CPI upside surprise before meeting"],
            "invalidation_triggers": ["Hot inflation release above 3.5% YoY"],
            "reasoning_summary": "Macro prints and Fed commentary point strongly toward a rate cut.",
        }
    )

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "id": "chatcmpl-e2e",
                "choices": [{"message": {"role": "assistant", "content": forecast_json}}],
                "usage": {"prompt_tokens": 950, "completion_tokens": 180},
            },
        )

    return httpx.AsyncClient(transport=httpx.MockTransport(handler))


def make_e2e_settings(tmp_path: Path) -> Settings:
    return Settings(
        _env_file=None,  # type: ignore[call-arg]
        data_dir=str(tmp_path / "data"),
        public_origin="http://127.0.0.1:8090",
        caddy_mode="local",
        dashboard_username="admin",
        dashboard_password_hash=SecretStr(hash_password(PASSWORD)),
        trading_mode=TradingMode.PAPER,
        paper_starting_balance_usd=1000.0,
        llm_provider=LLMProviderKind.OPENAI_COMPAT,
        llm_base_url="https://llm.mock.local/v1",
        llm_primary_api_key=SecretStr("sk-e2e-mock-secret-key"),
        llm_model="gpt-4o-mini",
        enable_rss_news=True,
        extra_rss_feeds="",
        searxng_base_url="",
        tavily_api_key=None,
        exa_api_key=None,
        brave_api_key=None,
        telegram_bot_token=None,
        webhook_url=None,
        prefer_maker_post_only=False,  # FOK taker so scan walks reversed L2 book & opens position immediately
        max_trade_usd=30.0,
        max_market_exposure_usd=100.0,
        max_event_exposure_usd=150.0,
        min_edge=0.05,
        min_confidence=0.65,
        profit_prompt_threshold_usd=40.0,
        scan_interval_seconds=300,
        guardian_interval_seconds=60,
        wallet_sync_interval_seconds=120,
    )


@asynccontextmanager
async def running_e2e_app(
    settings: Settings,
    *,
    public_client: FakePublicClient,
    llm_client: httpx.AsyncClient,
    rss_client: httpx.AsyncClient,
):
    factory = build_trader_factory(
        public_client=public_client,  # type: ignore[arg-type]
        llm_http_client=llm_client,
        research_http_client=rss_client,
        auto_start_loops=False,  # driven explicitly via API & engine methods for deterministic E2E
    )
    app = build_app(settings, trader_factory=factory)
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app, client=("127.0.0.1", 50000))
        async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1:8090") as client:
            yield app, app.state.rt, client


async def test_full_paper_trading_lifecycle_e2e(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Complete end-to-end paper lifecycle: auth -> SSE -> scan -> position -> profit -> withdrawal -> close -> halt -> restart."""
    # Guarantee paper mode NEVER touches AsyncSecureClient
    def forbid_secure(*_: Any, **__: Any) -> Any:
        raise AssertionError("AsyncSecureClient.create must NEVER be called in paper mode")

    monkeypatch.setattr(AsyncSecureClient, "create", staticmethod(forbid_secure))

    market = make_sdk_market()
    # Intentionally reversed SDK 0.24.0 orderbooks:
    # YES best_bid = 0.47 (last bid), best_ask = 0.49 (last ask, depth 20) + second ask level 0.51 (depth 100)
    yes_book = make_reversed_sdk_book(
        YES_TOKEN,
        bids=(("0.42", "50"), ("0.45", "40"), ("0.47", "80")),
        asks=(("0.51", "100"), ("0.49", "20")),
    )
    no_book = make_reversed_sdk_book(
        NO_TOKEN,
        bids=(("0.49", "60"), ("0.51", "80")),
        asks=(("0.55", "100"), ("0.53", "40")),
    )
    public_client = FakePublicClient([market], {YES_TOKEN: yes_book, NO_TOKEN: no_book})
    llm_client = make_mock_llm_client()
    rss_client = make_mock_rss_client()
    settings = make_e2e_settings(tmp_path)

    async with running_e2e_app(
        settings,
        public_client=public_client,
        llm_client=llm_client,
        rss_client=rss_client,
    ) as (_app, rt, client):
        trader = rt.trader
        assert isinstance(trader, BotTrader)

        # 0. Unified Hub identity across Runtime, BotEngine, and InboxService
        assert WebHub is NotifyHub
        assert rt.hub is trader.engine.hub is trader.inbox.hub

        # 1. Unauthenticated shell is 200 with strict CSP; /api/overview is 401
        shell = await client.get("/")
        assert shell.status_code == 200
        assert "require-trusted-types-for 'script'" in shell.headers["content-security-policy"]
        assert (await client.get("/api/overview")).status_code == 401

        # 2. Sign in & obtain CSRF token
        login_res = await client.post(
            "/api/auth/login",
            json={"username": "admin", "password": PASSWORD},
        )
        assert login_res.status_code == 200
        csrf = {"X-CSRF-Token": login_res.json()["csrf_token"]}
        assert (await client.get("/api/auth/me")).status_code == 200

        # 3. SSE stream delivers all 12 canonical slices on connect
        first_frame = await anext(rt.hub.stream(lambda: True))
        assert set(first_frame.keys()) == set(ALL_SLICE_NAMES)
        assert first_frame["engine"]["attached"] is True
        assert first_frame["engine"]["state"] == "running"

        # 4. Trigger scan via POST /api/control/scan -> walks reversed L2 book + RSS + LLM -> opens position
        scan_resp = await client.post("/api/control/scan", headers=csrf)
        assert scan_resp.status_code == 200
        assert trader._manual_scan_task is not None
        await trader._manual_scan_task

        overview = (await client.get("/api/overview")).json()
        assert overview["scan"]["steps"]
        assert len(overview["positions"]) == 1
        pos = overview["positions"][0]
        assert pos["side"] == "YES"
        assert pos["shares"] > 0
        # Walked 20 shares @ 0.49 + remaining @ 0.51 -> average fill strictly between 0.49 and 0.51
        assert 0.49 < pos["entry"] < 0.51
        # Cost basis deducted from paper cash (includes non-linear taker fee!)
        assert overview["account"]["cash"] < 1000.0

        # Verify order persisted protocol_version & settlement_route
        db_orders = await rt.db.list_orders("paper", limit=10)
        assert len(db_orders) == 1
        assert db_orders[0]["protocol_version"] == "v1"
        assert db_orders[0]["settlement_route"] == "v1_standard"
        assert db_orders[0]["fee_usd"] > 0.0

        # 5. Decision Inspector returns full trace_json, sources, rationale (with invalid source 99 filtered)
        decisions = overview["decisions"]
        assert len(decisions) == 1
        did = decisions[0]["id"]
        detail = (await client.get(f"/api/decisions/{did}")).json()
        assert detail["traded"] is True
        assert detail["side"] == "YES"
        assert detail["bid"] == pytest.approx(0.47)
        assert detail["ask"] == pytest.approx(0.49)
        assert detail["fee"] > 0.0
        assert detail["kelly"]["stake"] > 0.0
        assert len(detail["checks"]) >= 3
        assert len(detail["sources"]) == 2
        assert detail["rationale"]["why_bullets"][1]["sources"] == [2]  # invalid 99 stripped
        assert len(detail["orders"]) == 1
        assert len(detail["positions"]) == 1

        # 6. Pause, Resume, and live Settings update drive BotEngine
        assert (await client.post("/api/control/pause", headers=csrf)).status_code == 200
        assert trader.engine.state.value == "paused"
        assert (await client.post("/api/control/resume", headers=csrf)).status_code == 200
        assert trader.engine.state.value == "running"
        upd = await client.put(
            "/api/settings",
            headers=csrf,
            json={"changes": {"max_trade_usd": 35.0}},
        )
        assert upd.status_code == 200
        assert trader.engine.settings.max_trade_usd == 35.0

        # 7. Profit milestone -> run_wallet_sync_once -> equity curve + PROFIT_AVAILABLE inbox card
        await rt.db.update_account_balances("paper", cash_usd=1065.0)
        await trader.engine.run_wallet_sync_once()
        eq = (await client.get("/api/equity?range=24h")).json()
        assert len(eq["points"]) >= 1

        ov_profit = (await client.get("/api/overview")).json()
        profit_cards = [c for c in ov_profit["inbox"] if c["kind"] == "PROFIT_AVAILABLE"]
        assert len(profit_cards) == 1
        profit_action_id = profit_cards[0]["id"]

        # 8. Draft withdrawal + 3 concurrent confirms -> exactly 1 succeeds, cash debited once
        draft_res = await client.post(
            "/api/withdrawals",
            headers=csrf,
            json={"to": DEST_WALLET, "amount": "50.00", "action_id": profit_action_id},
        )
        assert draft_res.status_code == 200
        wid = draft_res.json()["id"]

        cash_before_wd = (await rt.db.get_account("paper"))["cash_usd"]
        confirm_results = await asyncio.gather(
            *(client.post(f"/api/withdrawals/{wid}/confirm", headers=csrf) for _ in range(3))
        )
        codes = sorted(r.status_code for r in confirm_results)
        assert codes == [200, 409, 409]
        acc_after_wd = await rt.db.get_account("paper")
        assert acc_after_wd["cash_usd"] == pytest.approx(cash_before_wd - 50.0)
        assert acc_after_wd["total_withdrawn_usd"] == pytest.approx(50.0)
        # Linked inbox card resolved to withdrawn
        ov_after_wd = (await client.get("/api/overview")).json()
        assert not [c for c in ov_after_wd["inbox"] if c["id"] == profit_action_id]

        # 9. Manual position close: quote -> close -> market_blocks populated
        pid = pos["id"]
        quote_res = await client.get(f"/api/positions/{pid}/close-quote")
        assert quote_res.status_code == 200
        q_data = quote_res.json()
        assert q_data["shares"] == pytest.approx(pos["shares"])
        assert q_data["price"] == pytest.approx(0.47)

        close_res = await client.post(
            f"/api/positions/{pid}/close",
            headers=csrf,
            json={"min_price": q_data["min_price"], "block_reentry": True},
        )
        assert close_res.status_code == 200
        assert await rt.db.is_market_blocked(market.id, "paper") is True
        assert (await rt.db.list_positions("paper", status="open")) == []

        # 10. Manual pair merge + single order cancel via API -> BotEngine
        pair_id = "pair-e2e-merge"
        for outcome, tok, cost in (
            (OutcomeSide.YES, YES_TOKEN, 4.80),
            (OutcomeSide.NO, NO_TOKEN, 4.90),
        ):
            await rt.db.upsert_position(
                PositionRecord(
                    id=f"pos-pair-{outcome.value.lower()}",
                    mode=TradingMode.PAPER,
                    market_id=market.id,
                    condition_id=CONDITION_ID,
                    market_slug=market.slug or "fed-cuts-rates-e2e",
                    question=market.question,
                    outcome=outcome,
                    token_id=tok,
                    protocol_version="v1",
                    settlement_route=SettlementRoute.V1_STANDARD,
                    strategy=StrategyKind.ARB,
                    pair_id=pair_id,
                    status="open",
                    shares=10.0,
                    avg_entry_price=cost / 10.0,
                    current_bid=cost / 10.0,
                    cost_basis_usd=cost,
                )
            )
        merge_res = await client.post("/api/positions/pos-pair-yes/merge", headers=csrf)
        assert merge_res.status_code == 200
        assert merge_res.json()["pairs"] == pytest.approx(10.0)
        assert merge_res.json()["proceeds"] == pytest.approx(10.0)

        resting = OrderRecord(
            id="ord-resting-e2e",
            client_intent_id="intent-resting-e2e",
            mode=TradingMode.PAPER,
            market_id=market.id,
            condition_id=CONDITION_ID,
            token_id=YES_TOKEN,
            protocol_version="v1",
            settlement_route=SettlementRoute.V1_STANDARD,
            side=OrderSide.BUY,
            outcome=OutcomeSide.YES,
            order_type="LIMIT",
            post_only=True,
            price=0.45,
            requested_size=10.0,
            status="open",
        )
        await rt.db.create_order(resting)
        cancel_res = await client.delete(f"/api/orders/{resting.id}", headers=csrf)
        assert cancel_res.status_code == 200

        # 11. Seed another open order, then HALT -> cancels open order & persists stopped across restart
        resting2 = OrderRecord(
            id="ord-halt-e2e",
            client_intent_id="intent-halt-e2e",
            mode=TradingMode.PAPER,
            market_id=market.id,
            condition_id=CONDITION_ID,
            token_id=YES_TOKEN,
            protocol_version="v1",
            settlement_route=SettlementRoute.V1_STANDARD,
            side=OrderSide.BUY,
            outcome=OutcomeSide.YES,
            order_type="LIMIT",
            post_only=True,
            price=0.44,
            requested_size=10.0,
            status="open",
        )
        await rt.db.create_order(resting2)
        halt_res = await client.post("/api/control/halt", headers=csrf)
        assert halt_res.status_code == 200
        assert halt_res.json()["state"] == "stopped"
        assert halt_res.json()["cancelled"] == 1
        assert halt_res.json()["not_cancelled"] == []

    # 12. Full app + engine restart against the same SQLite DB: MUST stay stopped!
    public_client_2 = FakePublicClient([market], {YES_TOKEN: yes_book, NO_TOKEN: no_book})
    llm_client_2 = make_mock_llm_client()
    rss_client_2 = make_mock_rss_client()
    async with running_e2e_app(
        make_e2e_settings(tmp_path),
        public_client=public_client_2,
        llm_client=llm_client_2,
        rss_client=rss_client_2,
    ) as (_app2, rt2, client2):
        assert rt2.trader.engine.state.value == "stopped"
        res_scan = await rt2.trader.engine.run_scan_once(trigger="scheduled")
        assert res_scan["skipped"] is True
        assert res_scan["reason"] == "engine_stopped"

        login2 = await client2.post(
            "/api/auth/login",
            json={"username": "admin", "password": PASSWORD},
        )
        assert login2.status_code == 200
        ov2 = (await client2.get("/api/overview")).json()
        assert ov2["engine"]["state"] == "stopped"
        assert ov2["engine"]["attached"] is True


async def test_a_stale_public_book_skips_only_that_market_before_research(tmp_path: Path) -> None:
    market = make_sdk_market()
    stale = market.model_copy(update={"id": "stale"})
    yes = make_reversed_sdk_book(YES_TOKEN, bids=(("0.47", "80"),), asks=(("0.49", "100"),))
    no = make_reversed_sdk_book(NO_TOKEN, bids=(("0.51", "80"),), asks=(("0.53", "100"),))
    public = FakePublicClient([stale, market], {YES_TOKEN: yes, NO_TOKEN: no})
    fetch_book = public.get_order_book
    first = True

    async def books(asset_id):
        nonlocal first
        if first:
            first = False
            return yes.model_copy(update={"timestamp": datetime.now(UTC) - timedelta(minutes=1)})
        return await fetch_book(asset_id)

    public.get_order_book = books
    async with running_e2e_app(
        make_e2e_settings(tmp_path), public_client=public,
        llm_client=make_mock_llm_client(), rss_client=make_mock_rss_client(),
    ) as (_, rt, _client):
        scan = await rt.trader.engine.run_scan_once()
        assert scan["error"] is None and scan["steps"]["researched"] == 1
        assert scan["skips"] == {"book_unavailable": 1}
        (opened,) = await rt.db.list_positions("paper")
        assert opened["market_id"] == market.id


def test_redacting_log_filter_preserves_numeric_uvicorn_access_args() -> None:
    """RedactingLogFilter scrubs string secrets while preserving numeric args for Uvicorn AccessFormatter."""
    secret = "hunter2-super-secret"
    flt = RedactingLogFilter([secret])
    record = logging.LogRecord(
        name="uvicorn.access",
        level=logging.INFO,
        pathname=__file__,
        lineno=1,
        msg='%s - "%s %s HTTP/%s" %d',
        args=("192.0.2.10:54321", "GET", f"/api/log?token={secret}", "1.1", 200),
        exc_info=None,
    )
    assert flt.filter(record) is True
    assert isinstance(record.args, tuple)
    assert record.args[4] == 200
    assert isinstance(record.args[4], int)
    formatted = AccessFormatter('%(client_addr)s - "%(request_line)s" %(status_code)s', use_colors=False).format(record)
    assert "200" in formatted
    assert secret not in formatted
    assert "[REDACTED]" in formatted

    # Split-pattern secret across msg % args is still scrubbed safely
    split_rec = logging.LogRecord(
        name="httpx",
        level=logging.INFO,
        pathname=__file__,
        lineno=2,
        msg="Calling https://api.telegram.org/bot%s/getUpdates",
        args=("12345678:AAH_abcdefghijklmnopqrstuvwxyz",),
        exc_info=None,
    )
    assert flt.filter(split_rec) is True
    msg = split_rec.getMessage()
    assert "AAH_abcdefghijklmnopqrstuvwxyz" not in msg
    assert "bot[REDACTED]" in msg


def test_render_deploy_omits_keep_id_for_rootful_and_keeps_for_rootless(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    env = tmp_path / ".env"
    env.write_text("CADDY_DOMAIN=bot.example.com\nHOST_PORT=8090\nCADDY_MODE=host\n")

    # Rootless (UID 1000): keeps UserNS=keep-id and --userns keep-id
    monkeypatch.setattr("os.geteuid", lambda: 1000)
    out_rootless = tmp_path / "rootless"
    render_deploy(env, ROOT / "deploy", out_rootless)
    assert "UserNS=keep-id:uid=1000,gid=1000" in (out_rootless / "polymarket-bot.container").read_text()
    assert "--userns keep-id:uid=1000,gid=1000" in (out_rootless / "polymarket-bot.service").read_text()
    assert "WantedBy=default.target" in (out_rootless / "polymarket-bot.container").read_text()

    # Rootful (UID 0): omits UserNS=keep-id and --userns keep-id, sets multi-user.target
    monkeypatch.setattr("os.geteuid", lambda: 0)
    out_rootful = tmp_path / "rootful"
    render_deploy(env, ROOT / "deploy", out_rootful)
    container_text = (out_rootful / "polymarket-bot.container").read_text()
    service_text = (out_rootful / "polymarket-bot.service").read_text()
    assert "UserNS=keep-id" not in container_text
    assert "--userns keep-id" not in service_text
    assert "WantedBy=multi-user.target" in container_text
    assert "WantedBy=multi-user.target" in service_text
