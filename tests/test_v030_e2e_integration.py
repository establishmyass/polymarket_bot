"""Stage 3 v0.3.0 End-to-End Integration Tests.

Drives the real FastAPI ``create_app`` + ``BotTrader`` + ``BotEngine`` + ``PolymarketEngineAdapter``
+ ``PaperPolymarketAdapter`` / ``LivePolymarketAdapter`` + 3-model ``EnsemblePanel`` +
``PolymarketBridgeClient`` + ``label_decisions`` + ``evaluate_promotion_gate`` + SQLite
through all four v0.3.0 release verification scenarios using deterministic offline mocks.
"""

from __future__ import annotations

import asyncio
import json
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from time import monotonic, time, time_ns
from types import SimpleNamespace
from typing import Any

import httpx
import pytest
from eth_account import Account
from eth_utils import to_checksum_address
from polymarket import Market, OrderBook, TokenReference
from polymarket._internal.environment import PRODUCTION_CONFIG
from polymarket._internal.wallet import derive_beacon_deposit_wallet_address
from pydantic import SecretStr

from polybot.config import AIProvider, Settings
from polybot.models import (
    AccountReadiness,
    ConnectionMode,
    EngineStateName,
    GeoblockMode,
    LLMProviderKind,
    OrderRecord,
    OrderSide,
    OutcomeSide,
    PositionRecord,
    SessionGrantEvidence,
    SettlementRoute,
    StrategyKind,
    TradingMode,
    WalletBalances,
    WalletType,
    utc_now,
)
from polybot.polymarket.account import save_session_grant
from polybot.polymarket.execution import canary_entry_issue
from polybot.polymarket.live import LivePolymarketAdapter
from polybot.research.rules import compile_market_rules, persist_rule_snapshot
from polybot.runtime_bridge import BotTrader, build_trader_factory
from polybot.security import hash_password
from polybot.web.account import SESSION_ONLY
from polybot.web.api import NotSent
from polybot.web.app import create_app
from tests.test_v030_polymarket_v2 import token_ref

PASSWORD = "V030-E2E-Password!"
OWNER_KEY = "0x" + "aa" * 32
OWNER_ADDR = Account.from_key(OWNER_KEY).address
DEPOSIT_HOLDER = to_checksum_address(
    derive_beacon_deposit_wallet_address(OWNER_ADDR, PRODUCTION_CONFIG.wallet_derivation)
)
BRIDGE_DEPOSIT_EVM = to_checksum_address("0x" + "b9" * 20)
FRIEND_WALLET = to_checksum_address("0x7777777777777777777777777777777777777777")
BASE_USDC = to_checksum_address("0x833589fCD6eDb6E08f4c7C32D4f71b54bdA02913")

COND_SKIP = "0x" + "11" * 32
YES_SKIP = str(2**170 + 2**45 + 101)
NO_SKIP = str(2**171 + 2**46 + 102)

COND_TRADE = "0x" + "22" * 32
YES_TRADE = str(2**170 + 2**45 + 201)
NO_TRADE = str(2**171 + 2**46 + 202)


class FakePublicClient:
    """Offline SDK 0.24 public client with markets, books, and token references."""

    def __init__(
        self,
        markets: list[Market],
        books: dict[str, OrderBook],
        *,
        token_refs: list[TokenReference] | None = None,
    ) -> None:
        self._markets = {m.id: m for m in markets}
        self._books = books
        self._token_refs = list(token_refs or [])
        self.closed = False

    async def list_markets(self, **_: Any):
        yield SimpleNamespace(items=list(self._markets.values()), limit_reached=False)

    async def get_market(self, *, id: str) -> Market:
        return self._markets[id]

    async def get_order_book(self, asset_id: str) -> OrderBook:
        return self._books[asset_id]

    async def get_token_references(self, *, condition_ids: Any) -> list[TokenReference]:
        wanted = {str(c).lower() for c in condition_ids}
        return [r for r in self._token_refs if r.condition_id.lower() in wanted]

    async def close(self) -> None:
        self.closed = True


class FakeRpcEth:
    @property
    async def chain_id(self) -> int:
        return 137

    async def get_block(self, _ref: str) -> dict[str, Any]:
        return {"number": 70_000_000, "timestamp": int(time())}

    async def get_code(self, address: str, *_args: Any, **_kwargs: Any) -> bytes:
        return b"\x60\x80\x60\x40" if address.lower() == DEPOSIT_HOLDER.lower() else b""


class FakeRpcProvider:
    def __init__(self) -> None:
        self.eth = FakeRpcEth()
        self.provider = SimpleNamespace(disconnect=self._noop)

    async def _noop(self) -> None:
        return None


class FakeSessionClient:
    """Minimal owner registry with an explicit CLOB grant."""

    def __init__(self, *, holder: str, signer: str) -> None:
        self.wallet = holder
        self.signer = signer
        self.wallet_type = "DEPOSIT_WALLET"

    async def fetch_session_keys(self):
        return [SimpleNamespace(address=self.session, scopes=("CLOB",), valid_until=self.expiry)]

    async def close(self) -> None:
        return None


def make_sdk_market(
    *,
    market_id: str,
    condition_id: str,
    yes_token: str,
    no_token: str,
    question: str,
    event_id: str,
    yes_price: str = "0.48",
    no_price: str = "0.52",
    days_out: float = 14.0,
) -> Market:
    end_dt = (datetime.now(UTC) + timedelta(days=days_out)).isoformat().replace("+00:00", "Z")
    return Market.model_validate(
        {
            "version": "v1",
            "id": market_id,
            "slug": f"slug-{market_id}",
            "question": question,
            "description": f"Resolves YES if confirmed by official agency statement before {end_dt}.",
            "category": "Macro",
            "conditionId": condition_id,
            "negRisk": False,
            "active": True,
            "closed": False,
            "acceptingOrders": True,
            "enableOrderBook": True,
            "endDate": end_dt,
            "outcomes": ["No", "Yes"],
            "outcomePrices": [no_price, yes_price],
            "clobTokenIds": [no_token, yes_token],
            "events": [{"id": event_id, "title": f"Event {event_id}"}],
            "liquidityNum": "60000",
            "volume24hr": "25000",
            "bestBid": "0.47",
            "bestAsk": "0.49",
            "spread": "0.02",
            "feesEnabled": False,
            "orderMinSize": "5",
            "orderPriceMinTickSize": "0.01",
            "feeSchedule": {"rate": "0", "exponent": 1, "takerOnly": True, "rebateRate": "0"},
        }
    )


def make_sdk_book(
    condition_id: str,
    asset_id: str,
    *,
    bids: tuple[tuple[str, str], ...],
    asks: tuple[tuple[str, str], ...],
) -> OrderBook:
    return OrderBook.model_validate(
        {
            "market": condition_id,
            "asset_id": asset_id,
            "timestamp": str(time_ns() // 1_000_000),
            "tick_size": "0.01",
            "min_order_size": "5",
            "neg_risk": False,
            "bids": [{"price": p, "size": s} for p, s in bids],
            "asks": [{"price": p, "size": s} for p, s in asks],
        }
    )


def make_rss_client() -> httpx.AsyncClient:
    rss_xml = """<?xml version="1.0" encoding="UTF-8"?>
    <rss version="2.0"><channel><title>Wire</title>
      <item>
        <title>Central bank confirms policy rate cut timeline after benign core inflation</title>
        <link>https://news.example.com/rate-cut-timeline</link>
        <description>Official board minutes show broad consensus for easing.</description>
        <pubDate>Tue, 15 Dec 2026 10:00:00 GMT</pubDate>
      </item>
      <item>
        <title>Treasury yields drop ahead of scheduled policy decision</title>
        <link>https://markets.example.com/yields-drop</link>
        <description>Swap curves price high probability of a 25bps move.</description>
        <pubDate>Tue, 15 Dec 2026 11:00:00 GMT</pubDate>
      </item>
    </channel></rss>
    """
    return httpx.AsyncClient(
        transport=httpx.MockTransport(
            lambda _req: httpx.Response(200, text=rss_xml, headers={"content-type": "application/rss+xml"})
        )
    )


def make_settings(tmp_path: Path, **overrides: Any) -> Settings:
    base: dict[str, Any] = dict(
        _env_file=None,  # type: ignore[call-arg]
        data_dir=str(tmp_path / "data"),
        public_origin="http://127.0.0.1:8090",
        caddy_mode="local",
        dashboard_username="admin",
        dashboard_password_hash=SecretStr(hash_password(PASSWORD)),
        trading_mode=TradingMode.PAPER,
        paper_starting_balance_usd=1000.0,
        enable_rss_news=True,
        extra_rss_feeds="",
        searxng_base_url="",
        tavily_api_key=None,
        exa_api_key=None,
        brave_api_key=None,
        telegram_bot_token=None,
        webhook_url=None,
        prefer_maker_post_only=True,
        enable_ensemble_panel=True,
        enable_endgame_data_bonds=False,
        enable_structural_scanner=False,
        enable_arbitrage=False,
        max_trade_usd=25.0,
        max_market_exposure_usd=100.0,
        max_event_exposure_usd=150.0,
        min_edge=0.04,
        min_confidence=0.60,
        scan_interval_seconds=300,
        guardian_interval_seconds=60,
        wallet_sync_interval_seconds=120,
    )
    base.update(overrides)
    return Settings(**base)


@asynccontextmanager
async def running_app(settings: Settings, **factory_kwargs: Any):
    factory = build_trader_factory(auto_start_loops=False, **factory_kwargs)
    app = create_app(settings, trader_factory=factory)
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app, client=("127.0.0.1", 50001))
        async with httpx.AsyncClient(transport=transport, base_url="http://127.0.0.1:8090") as client:
            yield app, app.state.rt, client


async def sign_in(client: httpx.AsyncClient) -> dict[str, str]:
    res = await client.post("/api/auth/login", json={"username": "admin", "password": PASSWORD})
    assert res.status_code == 200, res.text
    return {"X-CSRF-Token": res.json()["csrf_token"]}


# ---------------------------------------------------------------------------
# 1. V2 Session Signer -> Verification -> Pre-Live Bridge & Withdrawal Block
# ---------------------------------------------------------------------------


async def test_session_key_blocks_telegram_paper_and_adapter_withdrawals(tmp_path: Path) -> None:
    settings = make_settings(
        tmp_path, default_withdraw_address=FRIEND_WALLET, enable_telegram_withdrawals=True,
        telegram_user_id="456", telegram_chat_id="123",
    )
    async with running_app(settings, public_client=FakePublicClient([], {})) as (_, rt, _client):
        trader = rt.trader
        message = {"chat": {"type": "private", "id": 123}, "from": {"id": 456},
                   "date": int(time()), "text": "/withdraw 1"}
        draft = await trader.telegram.handle_update({"update_id": 1, "message": message})
        wid = draft["withdrawal_id"]
        settings.connection_mode = ConnectionMode.SESSION_KEY
        rejected = await trader.telegram.handle_update({"update_id": 2, "message": message})
        assert rejected["reason"] == "validation_rejected"
        callback = {"from": message["from"], "message": message, "data": f"wd_confirm:{wid}"}
        denied = await trader.telegram.handle_update({"update_id": 3, "callback_query": callback})
        assert denied["reason"] == "confirm_refused"
        raw = trader.adapter.raw
        with pytest.raises(PermissionError):
            await raw.request_withdrawal(1, FRIEND_WALLET, actor="operator")
        with pytest.raises(PermissionError):
            await raw.confirm_withdrawal(wid)
        with pytest.raises(NotSent):
            await trader.adapter.execute_withdrawal({"mode": "paper", "status": "sending"})
        (row,) = await rt.db.list_withdrawals("paper")
        assert row["status"] == "pending"


async def test_e2e_v2_session_signer_verify_bridge_and_withdrawal_block(tmp_path: Path) -> None:
    def bridge_handler(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        if path == "/supported-assets":
            return httpx.Response(
                200,
                json={
                    "supportedAssets": [
                        {
                            "chainId": "8453",
                            "chainName": "Base",
                            "minCheckoutUsd": 5,
                            "token": {
                                "address": BASE_USDC,
                                "symbol": "USDC",
                                "name": "USD Coin",
                                "decimals": 6,
                            },
                        }
                    ]
                },
            )
        if path == "/quote":
            body = json.loads(request.content)
            assert body["recipientAddress"].lower() == DEPOSIT_HOLDER.lower()
            return httpx.Response(
                200,
                json={
                    "quoteId": "q-base-pusd-1",
                    "estInputUsd": "20",
                    "estToTokenBaseUnit": "19950000",
                    "estCheckoutTimeMs": 15000,
                    "estFeeBreakdown": {"totalImpactUsd": 0.05},
                },
            )
        if path == "/deposit":
            body = json.loads(request.content)
            assert body["address"].lower() == DEPOSIT_HOLDER.lower()
            return httpx.Response(
                200,
                json={
                    "address": {"evm": BRIDGE_DEPOSIT_EVM, "svm": "1" * 32},
                    "note": "Send Base USDC here; settles as Polygon pUSD in your Deposit Wallet.",
                },
            )
        raise AssertionError(f"Unexpected bridge request: {request.url}")

    expiry = utc_now() + timedelta(days=6)
    async def fake_session_client_factory(*, private_key: str, wallet: str) -> FakeSessionClient:
        acct = Account.from_key(private_key)
        assert acct.address == OWNER_ADDR
        owner = FakeSessionClient(holder=wallet, signer=acct.address)
        owner.session, owner.expiry = signer, expiry
        return owner

    settings = make_settings(tmp_path)
    async with running_app(
        settings,
        public_client=FakePublicClient([], {}),
        bridge_transport=httpx.MockTransport(bridge_handler),
        owner_client_factory=fake_session_client_factory,
        rpc_providers=[FakeRpcProvider()],
    ) as (_app, rt, client):
        csrf = await sign_in(client)
        assert isinstance(rt.trader, BotTrader)

        # Region check sets API-open unrestricted country (Switzerland)
        rt.probes["geoblock"] = {
            "id": "geoblock",
            "name": "Region check",
            "state": "ok",
            "detail": "Region allowed (CH)",
            "blocked": False,
            "country": "CH",
            "ms": 12,
            "at": time(),
            "testable": True,
        }

        # Step 1: Generate encrypted CLOB-only session signer (returns public address only)
        gen = await client.post("/api/account/session-signer", headers=csrf)
        assert gen.status_code == 200, gen.text
        signer = gen.json()["address"]
        assert gen.json()["created"] is True
        assert signer != DEPOSIT_HOLDER
        # Idempotent second call returns same signer
        gen2 = await client.post("/api/account/session-signer", headers=csrf)
        assert gen2.json() == {"address": signer, "created": False}

        # Step 2: Select session_key mode & verify Deposit Wallet holder + owner derivation + CLOB session
        upd = await client.put(
            "/api/settings",
            headers=csrf,
            json={"changes": {"connection_mode": "session_key"}},
        )
        assert upd.status_code == 200, upd.text

        ver = await client.post(
            "/api/account/verify",
            headers=csrf,
            json={"holder_address": DEPOSIT_HOLDER, "owner_address": OWNER_ADDR},
        )
        assert ver.status_code == 200, ver.text
        view = ver.json()
        assert not view["verified"] and not view["readiness"]["can_buy"]
        assert view["deposit_address"] is None
        assert not await rt.db.conn.execute_fetchall("SELECT 1 FROM session_grants WHERE registry_active")
        ver = await client.post(
            "/api/account/authorize-session", headers=csrf,
            json={"owner_credential": OWNER_KEY, "password": PASSWORD, "verify_only": True},
        )
        assert ver.status_code == 200 and OWNER_KEY not in ver.text
        view = ver.json()
        assert view["verified"] is True
        assert view["deposit_address"] == DEPOSIT_HOLDER
        assert view["withdraw_blocked"] == SESSION_ONLY
        r = view["readiness"]
        assert r["can_buy"] is True and r["can_sell"] is True
        assert r["can_merge"] is False and r["can_redeem"] is False and r["can_withdraw"] is False
        assert r["gas_sponsored"] is True and r["wallet_type"] == "deposit_wallet"
        assert r["session_grant"]["scopes"] == ["CLOB"]
        assert datetime.fromisoformat(r["session_grant"]["valid_until"]) == expiry
        assert r["session_grant"]["registry_active"] is True

        # Step 3: Pre-Live deposit QR and Universal Bridge instructions unlock in paper mode
        qr = await client.get(f"/api/wallet/qr.svg?for={DEPOSIT_HOLDER}")
        assert qr.status_code == 200 and "<svg" in qr.text

        assets = (await client.get("/api/account/bridge/assets")).json()
        assert assets["source"] == "bridge"
        assert assets["holder_address"] == DEPOSIT_HOLDER
        assert assets["assets"][0]["chain_id"] == "8453"

        dep = await client.post(
            "/api/account/bridge/deposit",
            headers=csrf,
            json={"chain_id": "8453", "token_address": BASE_USDC},
        )
        assert dep.status_code == 200, dep.text
        dep_data = dep.json()
        assert dep_data["holder_address"] == DEPOSIT_HOLDER
        assert dep_data["addresses"] == {"evm": BRIDGE_DEPOSIT_EVM}
        assert signer not in dep.text

        # Step 4: Session key withdrawals strictly blocked (403) on both withdrawal endpoints
        for path in ("/api/withdrawals", "/api/wallet/withdraw"):
            wd = await client.post(path, headers=csrf, json={"to": FRIEND_WALLET, "amount": "5"})
            assert wd.status_code in (400, 403)
            assert wd.json()["detail"] == SESSION_ONLY

        async with rt.db.write_tx() as conn:
            await conn.execute("UPDATE session_grants SET registry_active=0 WHERE verified_at IS NOT NULL")
        view = (await client.get("/api/account")).json()
        assert not view["verified"] and not view["readiness"]["can_buy"] and not view["deposit_address"]
        assert (await client.get(f"/api/wallet/qr.svg?for={DEPOSIT_HOLDER}")).status_code != 200


async def test_relayer_funding_requires_the_derived_and_deployed_holder(tmp_path: Path) -> None:
    settings = make_settings(
        tmp_path, connection_mode="relayer_account", holder_address=DEPOSIT_HOLDER,
        owner_address=OWNER_ADDR, relayer_api_key_address=OWNER_ADDR, relayer_api_key="mock-key",
    )
    async with running_app(
        settings, public_client=FakePublicClient([], {}), rpc_providers=[FakeRpcProvider()],
    ) as (_app, _rt, client):
        csrf = await sign_in(client)
        assert not (await client.get("/api/account")).json()["deposit_address"]
        payload = {"owner_address": OWNER_ADDR, "holder_address": DEPOSIT_HOLDER}
        failed = await client.post("/api/account/verify", headers=csrf, json=payload | {"owner_address": FRIEND_WALLET})
        assert failed.status_code == 409
        result = await client.post("/api/account/verify", headers=csrf, json=payload)
        assert result.status_code == 200 and result.json()["deposit_address"] == DEPOSIT_HOLDER
        await client.put("/api/settings", headers=csrf, json={"changes": {"owner_address": FRIEND_WALLET}})
        assert not (await client.get("/api/account")).json()["deposit_address"]


# ---------------------------------------------------------------------------
# 2. 3-Model Blind Ensemble -> SKIP Abstention -> Post-Only Maker -> Resolution -> BSS
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(("action", "prob", "sources", "other"), [
    ("SKIP", 0.78, [], False), ("HOLD", 0.78, [], False), ("EXIT", 0.78, [], False),
    ("HOLD", 0.78, [1], False), ("EXIT", 0.78, [1], False),
    ("BUY_YES", 61, [1], False), ("BUY_YES", float("nan"), [1], False),
    ("BUY_YES", 0.999, [1], False), ("BUY_YES", 0.78, [1.5], False),
    ("SKIP", 0.78, [], True), ("BUY_YES", 61, [], True),
])
async def test_adversarial_blind_panel_cannot_open_orders(tmp_path: Path, action, prob, sources, other):
    market = make_sdk_market(market_id="m1", condition_id=COND_TRADE, yes_token=YES_TRADE,
                             no_token=NO_TRADE, question="Will the central bank cut rates?", event_id="event")
    public = FakePublicClient([market], {
        YES_TRADE: make_sdk_book(COND_TRADE, YES_TRADE, bids=(("0.47", "100"),), asks=(("0.49", "100"),)),
        NO_TRADE: make_sdk_book(COND_TRADE, NO_TRADE, bids=(("0.51", "100"),), asks=(("0.53", "100"),)),
    })
    slots = [AIProvider(model=f"slot-{i}", base_url="https://llm.example.org/v1", api_key="mock-panel-key") for i in range(3)]
    settings = make_settings(tmp_path, trading_mode="shadow", primary=slots[0], fallback=slots[1],
                             tertiary=slots[2], market_blend_weight_ai=0.70)
    calls = []
    def forecast(req):
        payload = json.loads(req.content)
        calls.append(payload["model"])
        assert "market_pricing" not in str(payload["messages"]) and "yes_price" not in str(payload["messages"])
        bullish = other and payload["model"] != "slot-0"
        body = {"recommended_action": "BUY_YES" if bullish else action,
                "raw_probability_yes": 0.78 if bullish else prob, "confidence": 0.95,
                "why_bullets": [{"text": "Memo", "sources": [1] if bullish else sources}]}
        return httpx.Response(200, json={"choices": [{"message": {"content": json.dumps(body)}}]})
    async with (
        httpx.AsyncClient(transport=httpx.MockTransport(forecast)) as llm,
        make_rss_client() as rss,
        running_app(settings, public_client=public, llm_http_client=llm,
                    research_http_client=rss) as (_, rt, _client),
    ):
        summary = await rt.trader.engine.run_scan_once()
        assert not summary["error"] and summary["steps"]["llm_evaluated"] == 1, summary
        assert set(calls) == {"slot-0", "slot-1", "slot-2"}
        assert not await rt.db.list_orders("shadow")
        (decision,) = await rt.db.list_ai_decisions("shadow")
        assert decision["skip_code"] and not decision["kelly_stake_usd"]


async def test_e2e_three_model_ensemble_skip_post_only_maker_and_resolution_bss(
    tmp_path: Path,
) -> None:
    skip_market = make_sdk_market(
        market_id="mkt-skip-1",
        condition_id=COND_SKIP,
        yes_token=YES_SKIP,
        no_token=NO_SKIP,
        question="Will ambiguous committee vote happen?",
        event_id="evt-skip",
    )
    trade_market = make_sdk_market(
        market_id="mkt-trade-2",
        condition_id=COND_TRADE,
        yes_token=YES_TRADE,
        no_token=NO_TRADE,
        question="Will the central bank cut rates by 25bps at the scheduled meeting?",
        event_id="evt-trade",
    )
    books = {
        YES_SKIP: make_sdk_book(COND_SKIP, YES_SKIP, bids=(("0.47", "80"),), asks=(("0.49", "80"),)),
        NO_SKIP: make_sdk_book(COND_SKIP, NO_SKIP, bids=(("0.51", "80"),), asks=(("0.53", "80"),)),
        YES_TRADE: make_sdk_book(
            COND_TRADE, YES_TRADE, bids=(("0.47", "100"),), asks=(("0.49", "100"),)
        ),
        NO_TRADE: make_sdk_book(
            COND_TRADE, NO_TRADE, bids=(("0.51", "100"),), asks=(("0.53", "100"),)
        ),
    }
    token_refs = [
        TokenReference.model_validate(
            {
                "condition_id": COND_TRADE,
                "token_id": YES_TRADE,
                "opposite_token_id": NO_TRADE,
                "structural_condition_id": None,
                "module": "v1_ctf",
                "outcome_index": 0,
                "clob_index": 0,
                "outcome": "Yes",
                "title": "Central bank cut",
                "market_slug": "slug-mkt-trade-2",
                "closed": True,
                "neg_risk": False,
                "neg_risk_market_id": None,
                "question_index": None,
                "event_id": "1002",
                "event_slug": "evt-trade",
                "resolved": True,
                "final_price": Decimal("1"),
            }
        ),
        TokenReference.model_validate(
            {
                "condition_id": COND_TRADE,
                "token_id": NO_TRADE,
                "opposite_token_id": YES_TRADE,
                "structural_condition_id": None,
                "module": "v1_ctf",
                "outcome_index": 1,
                "clob_index": 1,
                "outcome": "No",
                "title": "Central bank cut",
                "market_slug": "slug-mkt-trade-2",
                "closed": True,
                "neg_risk": False,
                "neg_risk_market_id": None,
                "question_index": None,
                "event_id": "1002",
                "event_slug": "evt-trade",
                "resolved": True,
                "final_price": Decimal("0"),
            }
        ),
    ]

    llm_calls: list[str] = []

    def llm_handler(request: httpx.Request) -> httpx.Response:
        payload = json.loads(request.content)
        model = payload.get("model", "")
        text = json.dumps(payload)
        llm_calls.append(model)
        if "ambiguous committee" in text:
            content = json.dumps(
                {
                    "probability_yes": 0.50,
                    "confidence": 0.40,
                    "recommended_action": "SKIP",
                    "abstain_code": "INSUFFICIENT_EVIDENCE",
                    "why_bullets": [{"text": "No reliable primary evidence.", "sources": [1]}],
                    "key_risks": ["Unverified rumor"],
                    "invalidation_triggers": ["Official docket published"],
                    "reasoning_summary": "Abstaining due to insufficient evidence.",
                }
            )
        else:
            # High-conviction consensus across Primary, Secondary, Tertiary
            p = 0.84 if "slot1" in model else (0.81 if "slot2" in model else 0.83)
            content = json.dumps(
                {
                    "probability_yes": p,
                    "confidence": 0.88,
                    "recommended_action": "BUY_YES",
                    "abstain_code": "",
                    "why_bullets": [
                        {"text": "Minutes confirm rate cut consensus.", "sources": [1]},
                        {"text": "Yields repriced strongly.", "sources": [2]},
                    ],
                    "key_risks": ["Unexpected inflation shock"],
                    "invalidation_triggers": ["Hawkish emergency statement"],
                    "reasoning_summary": "Strong macro consensus supports YES.",
                }
            )
        return httpx.Response(
            200,
            json={
                "id": f"cmpl-{len(llm_calls)}",
                "choices": [{"message": {"role": "assistant", "content": content}}],
                "usage": {"prompt_tokens": 600, "completion_tokens": 140},
            },
        )

    def resolution_handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "data": [
                    {
                        "condition_id": COND_TRADE,
                        "status": "resolved",
                        "extended_review": False,
                        "payouts": [1_000_000, 0],
                        "resolved_at": datetime.now(UTC).isoformat(),
                        "uma": {"state": "resolved"},
                    }
                ]
            },
        )

    p1 = AIProvider(
        enabled=True,
        provider=LLMProviderKind.OPENAI_COMPAT,
        model="slot1-forecaster",
        base_url="https://llm.mock.local/v1",
        api_key=SecretStr("sk-slot1-secret-key-1111"),
    )
    p2 = AIProvider(
        enabled=True,
        provider=LLMProviderKind.OPENAI_COMPAT,
        model="slot2-lawyer",
        base_url="https://llm.mock.local/v1",
        api_key=SecretStr("sk-slot2-secret-key-2222"),
    )

    settings = make_settings(
        tmp_path,
        trading_mode=TradingMode.SHADOW,
        primary=p1,
        fallback=p2,
        enable_ensemble_panel=True,
        prefer_maker_post_only=True,
        market_blend_weight_ai=0.70,
    )
    public = FakePublicClient([skip_market, trade_market], books, token_refs=token_refs)
    llm_http = httpx.AsyncClient(transport=httpx.MockTransport(llm_handler))
    res_http = httpx.AsyncClient(transport=httpx.MockTransport(resolution_handler))
    rss_http = make_rss_client()

    async with running_app(
        settings,
        public_client=public,
        llm_http_client=llm_http,
        research_http_client=rss_http,
        resolution_http_client=res_http,
    ) as (_app, rt, client):
        csrf = await sign_in(client)
        trader = rt.trader
        assert isinstance(trader, BotTrader)
        assert trader.engine.mode == TradingMode.SHADOW

        # Hot-reload the 3rd AI slot via Web Panel PUT /api/settings!
        upd = await client.put(
            "/api/settings",
            headers=csrf,
            json={
                "changes": {
                    "tertiary": {
                        "enabled": True,
                        "provider": "openai_compat",
                        "auth_mode": "api_key",
                        "model": "slot3-supervisor",
                        "base_url": "https://llm.mock.local/v1",
                        "api_key": "sk-slot3-secret-key-3333",
                    }
                }
            },
        )
        assert upd.status_code == 200, upd.text
        assert len(trader.llm_router.active_clients) == 3
        assert trader.engine.llm_router is trader.llm_router

        # Run shadow scan with 3-model blind ensemble
        summary = await trader.engine.run_scan_once(trigger="test_ensemble")
        assert summary["steps"]["llm_evaluated"] == 2, summary

        decisions = await rt.db.list_ai_decisions(TradingMode.SHADOW, limit=10)
        by_mkt = {d["market_id"]: d for d in decisions}
        assert set(by_mkt.keys()) == {"mkt-skip-1", "mkt-trade-2"}

        # SKIP abstention respected: zero orders placed on mkt-skip-1
        assert by_mkt["mkt-skip-1"]["recommended_action"] == "SKIP"
        assert by_mkt["mkt-skip-1"]["abstain_code"]

        # Valid forecast placed as post_only GTC maker order on mkt-trade-2
        assert by_mkt["mkt-trade-2"]["recommended_action"] == "BUY_YES"
        orders = await rt.db.list_orders(TradingMode.SHADOW, limit=10)
        assert len(orders) == 1
        assert orders[0]["market_id"] == "mkt-trade-2"
        assert orders[0]["post_only"] == 1
        assert orders[0]["order_type"] == "GTC"
        assert orders[0]["status"] == "open"
        # Maker quote must not cross best ask (0.49)
        assert orders[0]["price"] < 0.49
        assert orders[0]["id"] in trader.engine._last_order_mid
        detail = (await client.get(f"/api/decisions/{orders[0]['decision_id']}")).json()
        assert detail["waterfall"]["quote"] == orders[0]["price"]
        assert len(detail["votes"]) == 3 and detail["llm_action"] == "BUY_YES"
        assert (await rt.db.get_daily_llm_spend_and_calls("shadow"))[1] == len(llm_calls) == 6

        # Automated resolution labeling via sync_resolutions() populates resolved_yes & BSS!
        labeled = await trader.adapter.sync_resolutions()
        assert labeled == 1
        updated = {
            d["market_id"]: d for d in await rt.db.list_ai_decisions(TradingMode.SHADOW, limit=10)
        }
        row = updated["mkt-trade-2"]
        assert row["resolved_yes"] == 1
        assert row["payout_ratio"] == pytest.approx(1.0)
        assert row["uma_state"] == "resolved"

        # Verify Promotion Status computes positive Brier Skill Score from the labeled forecast
        promo = (await client.get("/api/promotion/status")).json()
        assert promo["report"]["resolved_clusters"] == 1
        assert promo["report"]["brier_skill_score"] is not None
        assert promo["report"]["brier_skill_score"] > 0.0
        assert promo["report"]["paired_brier_delta"] < 0.0

    await llm_http.aclose()
    await res_http.aclose()
    await rss_http.aclose()


async def test_resolution_rounds_label_fills_and_skips_but_only_binary_payouts_score(tmp_path):
    rounds, refs, markets, books = {}, [], [], {}
    for index, payout in enumerate((0, 1, 0.5, None), start=1):
        cid = f"0x{index:064x}"
        yes, no = str(int(YES_TRADE) + index), str(int(NO_TRADE) + index)
        markets.append(make_sdk_market(market_id=str(index), condition_id=cid, yes_token=yes,
                                       no_token=no, question=f"Will event {index} happen?", event_id=f"e{index}"))
        books[yes] = make_sdk_book(cid, yes, bids=(("0.47", "100"),), asks=(("0.49", "100"),))
        row = {"condition_id": cid, "uma": {"state": "disputed", "cycle": 2}, "status": "active"}
        if payout is not None:
            row.update(status="resolved", payouts=[int((1-payout)*1e6), int(payout*1e6)],
                       uma={"state": "settled", "cycle": 2})
            for side, final in enumerate((1-payout, payout)):
                refs.append(token_ref(cid, side, final).model_copy(
                    update={"asset_id": (no, yes)[side], "opposite_asset_id": (yes, no)[side]}
                ))
        rounds[cid] = row

    def resolve(req):
        assert req.url.path == "/v2/resolutions"
        return httpx.Response(200, json={"data": [rounds[c] for c in req.url.params["condition"].split(",")]})

    public = FakePublicClient(markets, books, token_refs=refs)
    async with (
        httpx.AsyncClient(transport=httpx.MockTransport(resolve)) as http,
        running_app(make_settings(tmp_path, trading_mode="shadow"), public_client=public,
                    resolution_http_client=http) as (_, rt, client),
    ):
        adapter = rt.trader.adapter
        discovered = await adapter.discover_markets()
        assert len(discovered) == 4
        for market in discovered:
            for action in ("BUY_YES", "SKIP"):
                did = await rt.db.insert_ai_decision({
                    "mode": "shadow", "market_id": market.market_id, "condition_id": market.condition_id,
                    "event_id": market.event_id, "question": market.question, "market_price_yes": 0.5,
                    "p_blended": 0.20 if market.market_id == "1" else 0.80, "recommended_action": action,
                })
                if action == "BUY_YES":
                    order = await adapter.raw.place_order(market, "YES", "BUY", 5, 0.49, decision_id=did)
                    assert order.status == "filled"
        assert await adapter.sync_resolutions() == 6
        assert await adapter.sync_resolutions() == 0
        decisions = await rt.db.list_ai_decisions("shadow")
        assert len(decisions) == 8
        for row in decisions:
            won = {"1": 0, "2": 1}.get(row["market_id"])
            assert row["resolved_yes"] == won
            if row["market_id"] == "4":
                assert row["uma_state"] == "disputed" and row["resolved_at"] is None
            else:
                assert row["payout_ratio"] == (0.5 if won is None else won) and row["resolved_at"]
        await sign_in(client)
        for outcome in ("traded", "skipped"):
            assert len((await client.get(f"/api/decisions?outcome={outcome}")).json()) == 4
        gate = await rt.trader.evaluate_promotion_gate()
        assert gate.resolved_clusters == 2 and gate.model_brier == pytest.approx(0.04)
        assert gate.market_brier == pytest.approx(0.25)


async def test_streams_refresh_and_drain_across_modes_and_an_offline_subscription(tmp_path):
    market = make_sdk_market(market_id="m1", condition_id=COND_TRADE, yes_token=YES_TRADE,
                             no_token=NO_TRADE, question="Rate cut?", event_id="event")
    public = FakePublicClient([market], {})
    subscriptions = asyncio.Queue()
    detached = []

    class Subscription:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *exc):
            detached.append(self)

        async def __aiter__(self):
            await asyncio.Event().wait()
            yield

    async def subscribe(spec):
        await subscriptions.put(spec.asset_ids)
        if spec.asset_ids == (YES_SKIP,):
            raise OSError("offline fixture")
        return Subscription()

    public.subscribe = subscribe
    async with asyncio.timeout(5):
        async with running_app(make_settings(tmp_path), public_client=public) as (_, rt, _client):
            trader = rt.trader
            first = trader.adapter.raw
            assert first._book_task and first._labels
            await trader.adapter.discover_markets()
            assert await subscriptions.get() == (YES_TRADE, NO_TRADE)
            await trader.adapter.update_watch_set([YES_SKIP])
            assert await subscriptions.get() == (YES_SKIP,)
            assert len(detached) == 1
            await trader.switch_mode("shadow", actor="admin")
            assert first._book_task is first._labels is None
            second = trader.adapter.raw
            await trader.adapter.discover_markets()
            assert await subscriptions.get() == (YES_TRADE, NO_TRADE)
        assert second._book_task is second._labels is None
        assert not second._markouts and len(detached) == 2


@pytest.mark.parametrize("cause", ["rules", "disputed"])
async def test_guardian_checks_latest_rules_and_uma_before_shadow_fill(tmp_path, cause):
    raw = make_sdk_market(market_id="m1", condition_id=COND_TRADE, yes_token=YES_TRADE,
                          no_token=NO_TRADE, question="Will the central bank cut rates?", event_id="event")
    public = FakePublicClient([raw], {
        YES_TRADE: make_sdk_book(COND_TRADE, YES_TRADE, bids=(("0.47", "100"),), asks=(("0.49", "100"),)),
    })
    rows = [{"condition_id": COND_TRADE, "status": "active", "uma": {"state": "disputed"}}]
    async with (
        httpx.AsyncClient(transport=httpx.MockTransport(lambda r: httpx.Response(
            200, json={"data": rows if cause == "disputed" else []}
        ))) as http,
        running_app(make_settings(tmp_path, trading_mode="shadow"), public_client=public,
                    resolution_http_client=http) as (_, rt, _client),
    ):
        trader = rt.trader
        (market,) = await trader.adapter.discover_markets()
        trader.engine._markets_by_id["m1"] = market
        await persist_rule_snapshot(rt.db, market, compile_market_rules(market))
        did = await rt.db.insert_ai_decision({
            "mode": "shadow", "condition_id": COND_TRADE, "market_id": "m1",
            "market_price_yes": 0.48, "question": market.question, "recommended_action": "BUY_YES",
        })
        order = await trader.adapter.raw.place_order(market, "YES", "BUY", 5, 0.48, post_only=True, decision_id=did)
        assert order.status == "open"
        if cause == "rules":
            public._markets["m1"] = raw.model_copy(update={"description": "Different agency and cutoff."})
        public._books[YES_TRADE] = make_sdk_book(
            COND_TRADE, YES_TRADE, bids=(("0.46", "100"),), asks=(("0.47", "100"),),
        )
        assert (await trader.engine.run_guardian_once())["reflex_cancelled"] == 1
        assert not await rt.db.list_positions("shadow")
        assert (await rt.db.list_orders("shadow"))[0]["status"] == "cancelled"


# ---------------------------------------------------------------------------
# 3. Shadow -> $100 Canary Promotion Gate -> Gas-Sponsored Canary & $5 Order Cap
# ---------------------------------------------------------------------------


class MockCanaryLiveAdapter(LivePolymarketAdapter):
    """Offline LivePolymarketAdapter stand-in for Canary switch + $5 order cap verification."""

    def __init__(
        self,
        settings: Settings,
        db: Any,
        *,
        public_client: Any,
        pusd_balance: float = 80.0,
    ) -> None:
        super().__init__(settings, db, public_client=public_client)
        self._mock_pusd = pusd_balance
        self.bind_calls = 0

    async def connect(self) -> None:
        self._assert_mode()
        self.readiness = AccountReadiness(
            connection_mode=ConnectionMode.SESSION_KEY,
            wallet_type=WalletType.DEPOSIT_WALLET,
            holder_address=DEPOSIT_HOLDER,
            signer_address=Account.from_key(
                self.settings.session_private_key.get_secret_value()
            ).address,
            geoblock_mode=GeoblockMode.UNRESTRICTED,
            country_code="CH",
            can_buy=True,
            can_sell=True,
            can_merge=False,
            can_redeem=False,
            can_withdraw=False,
            gas_sponsored=True,
            session_grant=SessionGrantEvidence(
                holder_address=DEPOSIT_HOLDER,
                signer_address=Account.from_key(
                    self.settings.session_private_key.get_secret_value()
                ).address,
                owner_address=OWNER_ADDR,
                scopes=("CLOB",),
                valid_until=utc_now() + timedelta(days=30),
                verified_at=utc_now(),
                registry_active=True,
                withdraw_capable=False,
            ),
            blocking_reasons=[],
        )
        self._client = SimpleNamespace(close=self._noop)  # type: ignore[assignment]
        self._checked_at = monotonic()
        self.issues = set()
        self.buy_authorized = True
        self.risk_enabled = True

    async def _noop(self) -> None:
        return None

    async def get_balances(self) -> WalletBalances:
        return WalletBalances(
            wallet_address=DEPOSIT_HOLDER,
            signer_address=self.readiness.signer_address,
            wallet_type=WalletType.DEPOSIT_WALLET,
            pusd=self._mock_pusd,
            usdce=0.0,
            usdc_native=0.0,
            pol=0.0,  # Zero POL! Verifies V2 gas-sponsored exemption end-to-end
            eligibility_verified=True,
        )

    async def bind_after_preflight(self) -> None:
        assert await self.db.get_runtime_setting("trading_mode") == self.mode.value
        self.bind_calls += 1
        await self.db.set_runtime_setting("live_holder", DEPOSIT_HOLDER)
        await self.db.update_account_balances(self.mode, cash_usd=self._mock_pusd)
        await self.db.record_nav_checkpoint(self.mode, self._mock_pusd)
        self._bound = True

    async def reconcile(self) -> None:
        return None

    async def cancel_owned_orders(self, *, order_ids: set[str] | None = None) -> dict[str, list[str]]:
        return {"cancelled": [], "not_cancelled": []}

    async def close(self) -> dict[str, list[str]]:
        self._closing = True
        return {"cancelled": [], "not_cancelled": []}


async def test_e2e_shadow_to_canary_promotion_gate_and_5usd_cap(tmp_path: Path) -> None:
    session_pk = "0x" + "55" * 32
    session_addr = Account.from_key(session_pk).address

    settings = make_settings(
        tmp_path,
        trading_mode=TradingMode.SHADOW,
        connection_mode=ConnectionMode.SESSION_KEY,
        holder_address=DEPOSIT_HOLDER,
        owner_address=OWNER_ADDR,
        session_private_key=SecretStr(session_pk),
        enforce_shadow_promotion_gate=True,
        promotion_min_resolved_clusters=30,
        promotion_min_shadow_days=7,
        canary_max_bankroll_usd=100.0,
        canary_max_order_risk_usd=5.0,
        canary_max_open_positions=1,
    )
    public = FakePublicClient([], {})
    created_live: list[MockCanaryLiveAdapter] = []

    def live_factory(_mode: TradingMode) -> LivePolymarketAdapter:
        adapter = MockCanaryLiveAdapter(settings, rt_holder["db"], public_client=public, pusd_balance=80.0)
        created_live.append(adapter)
        return adapter

    rt_holder: dict[str, Any] = {}
    async with running_app(
        settings,
        public_client=public,
        live_adapter_factory=live_factory,
    ) as (_app, rt, client):
        rt_holder["db"] = rt.db
        csrf = await sign_in(client)
        trader = rt.trader
        assert isinstance(trader, BotTrader)

        # Save verified owner-authorized production CLOB session grant & pass region + AI/news probes
        now = utc_now()
        await save_session_grant(
            rt.db,
            SessionGrantEvidence(
                holder_address=DEPOSIT_HOLDER,
                signer_address=session_addr,
                owner_address=OWNER_ADDR,
                scopes=("CLOB",),
                valid_until=now + timedelta(days=30),
                verified_at=now - timedelta(minutes=1),
                registry_active=True,
                withdraw_capable=False,
            ),
        )
        rt.probes["geoblock"] = {
            "id": "geoblock",
            "name": "Region check",
            "state": "ok",
            "detail": "Region allowed (CH)",
            "blocked": False,
            "country": "CH",
            "ms": 10,
            "at": time(),
            "testable": True,
        }
        trader.llm_router.last_call_ok = True
        trader.llm_router.last_call_at = now
        trader.researcher.last_source_counts = {"rss": 2}
        trader.researcher.last_fetched_at = now

        # 1. Premature Canary / Live arming is blocked (409) and never touches live adapter or live_holder!
        blocked_canary = await client.post(
            "/api/promotion/arm-canary", headers=csrf, json={"password": PASSWORD}
        )
        assert blocked_canary.status_code == 409
        assert "promotion gate" in blocked_canary.json()["detail"].lower()
        assert len(created_live) == 0
        assert await rt.db.get_runtime_setting("live_holder") is None

        # 2. Seed 32 resolved Shadow clusters over 8 days beating market price (ΔBS < 0, positive PnL)
        start = datetime(2026, 11, 1, tzinfo=UTC)
        for i in range(32):
            await rt.db.insert_ai_decision(
                {
                    "mode": "shadow",
                    "market_id": f"shadow-m-{i}",
                    "event_id": f"shadow-evt-{i}",
                    "question": f"Shadow event {i}?",
                    "market_price_yes": 0.50,
                    "raw_ai_prob_yes": 0.84,
                    "calibrated_ai_prob_yes": 0.84,
                    "p_blended": 0.82,
                    "recommended_action": "BUY_YES",
                    "kelly_stake_usd": 10.0,
                    "resolved_yes": 1,
                    "payout_ratio": 1.0,
                    "estimated_cost_usd": 0.01,
                    "created_at": start + timedelta(days=i % 8),
                }
            )

        # Unfilled recommendations cannot manufacture shadow profit.
        unfunded = (await client.get("/api/promotion/status")).json()
        assert unfunded["report"]["shadow_net_pnl_usd"] == pytest.approx(-0.32)
        assert not unfunded["can_arm"]
        await rt.db.update_account_balances("shadow", cash_usd=1002)
        status = (await client.get("/api/promotion/status")).json()
        assert status["report"]["eligible_for_canary"] is True
        assert status["report"]["paired_brier_upper_95"] < 0.0
        assert status["report"]["brier_skill_score"] > 0.0
        assert status["can_arm"] is True
        assert status["can_go_live"] is False

        # 3. Direct jump to full LIVE is STILL blocked until completed positive Canary cycles exist!
        blocked_live = await client.post(
            "/api/mode", headers=csrf, json={"mode": "live", "password": PASSWORD}
        )
        assert blocked_live.status_code == 409
        assert "canary_cycles_incomplete" in blocked_live.json()["detail"]

        # 4. Arming $100 Canary SUCCEEDS with 0.0 POL (gas-sponsored V2 Deposit Wallet) & binds live_holder!
        armed = await client.post(
            "/api/promotion/arm-canary", headers=csrf, json={"password": PASSWORD}
        )
        assert armed.status_code == 200, armed.text
        assert armed.json()["mode"] == "canary"
        assert rt.mode == "canary"
        assert isinstance(trader.adapter.raw, LivePolymarketAdapter)
        assert trader.adapter.mode == TradingMode.CANARY
        assert len(created_live) == 1 and created_live[0].bind_calls == 1
        assert await rt.db.get_runtime_setting("live_holder") == DEPOSIT_HOLDER

        # 5. $5 Canary order cap strictly enforced on BUY orders
        oversized = OrderRecord(
            id="ord-canary-too-big",
            client_intent_id="intent-canary-too-big",
            mode=TradingMode.CANARY,
            market_id="mkt-canary-1",
            condition_id=COND_TRADE,
            token_id=YES_TRADE,
            outcome=OutcomeSide.YES,
            side=OrderSide.BUY,
            order_type="GTC",
            post_only=True,
            price=0.50,
            requested_size=20.0,
            reserved_usd=10.0,  # Exceeds $5.00 Canary cap!
            status="pending",
            settlement_route=SettlementRoute.V1_STANDARD,
        )
        issue = await canary_entry_issue(rt.db, rt.settings, [oversized])
        assert issue == "canary_max_order_risk_usd"

        sized_ok = oversized.model_copy(
            update={"id": "ord-canary-ok", "requested_size": 4.0, "reserved_usd": 2.0}
        )
        assert await canary_entry_issue(rt.db, rt.settings, [sized_ok]) == ""

        # A changed requirement must revoke the current permission and every resume path.
        res = await client.put("/api/settings", headers=csrf, json={
            "changes": {"promotion_min_resolved_clusters": 40}, "password": PASSWORD,
        })
        assert res.status_code == 200
        assert (await rt.db.get_engine_state())["state"] == "paused"
        for path in ("/api/control/resume", "/api/engine/resume"):
            res = await client.post(path, headers=csrf, json={"password": PASSWORD})
            assert res.status_code == 409 and "promotion" in res.json()["detail"].lower()
        assert (await trader.engine.resume(actor="telegram:1")).state == "paused"
        res = await client.put("/api/settings", headers=csrf, json={
            "changes": {"enforce_shadow_promotion_gate": False}, "password": PASSWORD,
        })
        assert res.status_code == 422 and rt.settings.enforce_shadow_promotion_gate

        res = await client.put("/api/settings", headers=csrf, json={
            "changes": {"promotion_min_resolved_clusters": 30}, "password": PASSWORD,
        })
        assert res.status_code == 200
        assert (await client.post("/api/engine/resume", headers=csrf)).status_code == 200
        await client.post("/api/control/pause", headers=csrf)
        async with rt.db.write_tx() as conn:
            await conn.execute("UPDATE session_grants SET registry_active=0")
        assert (await client.post("/api/control/resume", headers=csrf)).status_code == 409
        async with rt.db.write_tx() as conn:
            await conn.execute("UPDATE session_grants SET registry_active=1")
        assert (await client.post("/api/control/resume", headers=csrf)).status_code == 200
        await rt.db.update_account_balances("canary", cash_usd=75.0)
        result = await trader.engine.run_scan_once()
        assert result["reason"] == "canary_drawdown_breached"
        assert (await rt.db.get_engine_state())["state"] == "stopped" and not result["resumes_at"]
        assert (await trader.engine.resume(actor="telegram:1")).state == "stopped"
        assert (await client.post("/api/control/resume", headers=csrf, json={"password": PASSWORD})).status_code == 409


# ---------------------------------------------------------------------------
# 4. Cross-Midnight Carried-Position Loss -> UTC NAV Stop + Resting Entry Cancel
# ---------------------------------------------------------------------------


async def test_e2e_cross_midnight_carried_loss_trips_nav_stop_and_cancels_resting_entries(
    tmp_path: Path,
) -> None:
    day2 = utc_now()
    day1 = day2 - timedelta(days=1)

    carried_market = make_sdk_market(
        market_id="mkt-carried",
        condition_id=COND_TRADE,
        yes_token=YES_TRADE,
        no_token=NO_TRADE,
        question="Carried overnight macro market?",
        event_id="evt-carried",
        days_out=20.0,
    )
    other_market = make_sdk_market(
        market_id="mkt-other",
        condition_id=COND_SKIP,
        yes_token=YES_SKIP,
        no_token=NO_SKIP,
        question="Other resting maker market?",
        event_id="evt-other",
        days_out=20.0,
    )
    # The carried lot is still $18 above cost, despite losing $62 since yesterday.
    dropped_yes_book = make_sdk_book(
        COND_TRADE,
        YES_TRADE,
        bids=(("0.29", "300"),),
        asks=(("0.32", "300"),),
    )
    other_yes_book = make_sdk_book(
        COND_SKIP,
        YES_SKIP,
        bids=(("0.44", "100"),),
        asks=(("0.50", "100"),),
    )
    public = FakePublicClient(
        [carried_market, other_market],
        {YES_TRADE: dropped_yes_book, YES_SKIP: other_yes_book},
    )

    settings = make_settings(
        tmp_path,
        trading_mode=TradingMode.PAPER,
        paper_starting_balance_usd=1000.0,
        max_daily_loss_usd=40.0,
        max_daily_loss_pct=0.0,  # enforce flat $40 daily NAV stop
        stop_loss_pct=0.95,  # keep position open on stop-loss so NAV circuit breaker trips directly
    )

    async with running_app(settings, public_client=public) as (_app, rt, client):
        trader = rt.trader
        assert isinstance(trader, BotTrader)

        await rt.db.update_account_balances("paper", cash_usd=960.0)
        await rt.db.upsert_position(
            PositionRecord(
                id="pos-carried-1",
                mode=TradingMode.PAPER,
                market_id="mkt-carried",
                market_slug="slug-mkt-carried",
                condition_id=COND_TRADE,
                event_id="evt-carried",
                question="Carried overnight macro market?",
                token_id=YES_TRADE,
                outcome=OutcomeSide.YES,
                strategy=StrategyKind.AI,
                shares=200.0,
                avg_entry_price=0.20,
                cost_basis_usd=40.0,
                current_bid=0.60,
                stop_loss_price=0.05,
                take_profit_price=0.95,
                end_date=day2 + timedelta(days=20),
                opened_at=day1,
                settlement_route=SettlementRoute.V1_STANDARD,
            )
        )
        await rt.db.record_nav_checkpoint("paper", 1080.0, now=day1)

        # Place a real resting post_only GTC BUY entry order on mkt-other via the engine adapter
        resting_entry = OrderRecord(
            id="ord-resting-buy-1",
            client_intent_id="intent-resting-buy-1",
            mode=TradingMode.PAPER,
            market_id="mkt-other",
            condition_id=COND_SKIP,
            token_id=YES_SKIP,
            outcome=OutcomeSide.YES,
            side=OrderSide.BUY,
            order_type="GTC",
            post_only=True,
            price=0.45,
            requested_size=20.0,
            reserved_usd=9.0,
            status="pending",
            settlement_route=SettlementRoute.V1_STANDARD,
        )
        placed = await trader.adapter.place_order(resting_entry)
        assert placed.accepted and placed.status == "open"

        result = await trader.engine.run_guardian_once(now=day2)
        assert result["marked_positions"] == 1
        assert trader.engine.state == EngineStateName.PAUSED
        assert "daily" in trader.engine.reason.lower()
        assert await rt.db.daily_pnl_usd("paper") == -62
        await sign_in(client)
        account = (await client.get("/api/overview")).json()["account"]
        assert (account["today"], account["profit"]) == (-62, 18)

        # Resting BUY entry order was cancelled immediately!
        orders = await rt.db.list_orders("paper", limit=10)
        assert len(orders) == 1
        assert orders[0]["status"] == "cancelled"
