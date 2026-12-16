"""Offline V2 contracts. Network and custody effects are fakes throughout."""

import asyncio
import json
from dataclasses import replace
from datetime import timedelta
from decimal import Decimal
from time import time_ns
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest
from eth_account import Account
from polymarket import (
    AuthorizedSessionKey,
    AuthorizeSessionKeyResult,
    BuilderApiKey,
    BuilderFeeRates,
    OrderHeartbeatMismatchError,
    RelayerApiKey,
    SessionKeyKnownScope,
    TokenReference,
    TransactionOutcome,
)
from polymarket._internal.actions.relayer.approvals import _required_trading_approvals
from polymarket._internal.environment import PRODUCTION_CONFIG
from polymarket._internal.wallet import (
    derive_beacon_deposit_wallet_address,
    derive_proxy_wallet_address,
    derive_safe_wallet_address,
    derive_uups_deposit_wallet_address,
    signature_type_for,
)
from polymarket.calls import MAX_UINT256
from polymarket.models.clob.rewards import CurrentReward
from polymarket.models.gamma.clarification import MarketClarification
from polymarket.streams import MarketBookEvent, MarketPriceChangeEvent
from pydantic import SecretStr
from web3 import Web3

from polybot.config import Settings
from polybot.db import Database
from polybot.models import (
    AccountReadiness,
    DecisionRecord,
    SessionGrantEvidence,
    SettlementRoute,
    utc_now,
)
from polybot.polymarket.account import (
    authorize_clob_session_key,
    classify_geoblock,
    inspect_account,
    load_session_grant,
    provision_builder_deposit_wallet,
    revoke_clob_session_key,
    save_session_grant,
    validate_session_grant,
)
from polybot.polymarket.book import normalize_book
from polybot.polymarket.bridge import BRIDGE, PolymarketBridgeClient
from polybot.polymarket.discovery import discover_markets, map_market, validate_tradable
from polybot.polymarket.execution import order_intent, reserve_orders
from polybot.polymarket.live import LivePolymarketAdapter
from polybot.polymarket.paper import PaperPolymarketAdapter
from polybot.polymarket.redemption import settle
from polybot.polymarket.resolution import RESOLUTIONS, label_decisions
from polybot.polymarket.rewards import order_scoring, refresh_rewards
from polybot.polymarket.streams import BookCache
from polybot.polymarket.wallet_chain import (
    ADAPTERS,
    CTF,
    EXCHANGES,
    NEG_RISK_ADAPTER,
    PERPS_DEPOSIT,
    PUSD,
    USDC,
    WalletChain,
    ledger,
    trading_approval_targets,
)
from tests.test_polymarket_and_wallet import (
    CONDITION,
    DEST,
    HOLDER,
    NO,
    YES,
    InertAccount,
    Polygon,
    PublicData,
    Venue,
    pages,
    sdk_book,
    sdk_market,
    seed_settlement,
    transfer,
)


@pytest.fixture
async def db(tmp_path):
    async with Database(tmp_path / "ledger.db") as database:
        yield database


@pytest.mark.parametrize("title", ["Other", "Person A", "Candidate B", "Team 10", "TBD"])
def test_augmented_placeholder_veto(title):
    market = map_market(sdk_market(neg=True, groupItemTitle=title), augmented=True)
    assert market.neg_risk_augmented and market.is_other_or_placeholder
    with pytest.raises(ValueError, match="unavailable"):
        validate_tradable(market)


@pytest.mark.parametrize(
    ("question", "factor"),
    [
        ("Will Bitcoin exceed $100k?", "btc"),
        ("ETH above $3000?", "eth"),
        ("SOL above $100?", "sol"),
        ("Will the Fed cut rates?", "fed_rates"),
        ("CPI above 4%?", "cpi_inflation"),
        ("US GDP positive?", "macro_econ"),
        ("Who wins the US Senate?", "us_politics"),
        ("Ceasefire in Ukraine?", "geopolitics"),
        ("Will the highest temperature in New York City be 70°F?", "weather_new_york_city"),
        ("Winner of NBA finals?", "sports"),
        ("Will OpenAI release GPT?", "tech_ai"),
        ("Will this film win an Oscar?", "culture"),
        ("Unknown?", "general"),
    ],
)
def test_zero_fees_and_deterministic_factor(question, factor):
    raw = sdk_market(
        question=question,
        category="",
        feesEnabled=True,
        feeType="zero_fees",
        feeSchedule=dict(rate=0, exponent=1, takerOnly=True, rebateRate=0),
    )
    market = map_market(raw)
    assert market.fees_enabled and market.fee_schedule.rate == 0
    validate_tradable(market)
    assert market.risk_factor == factor and market.category
    assert len(market.rules_hash) == 64 and market.rules_hash == map_market(raw).rules_hash
    assert (
        map_market(raw.model_copy(update={"description": "Changed"})).rules_hash
        != market.rules_hash
    )


async def test_augmented_named_outcome_clarifications_and_delays():
    client = PublicData()
    client.market = sdk_market(
        neg=True,
        groupItemTitle="Ada Lovelace",
        question="Will Ada Lovelace win?",
        description="Based on final count",
        secondsDelay=3,
        takerDelayMs=0,
        gameStartTime="2026-12-24T10:00:00Z",
        rewardsMinSize=100,
        rewardsMaxSpread=2.5,
    )
    client.get_event = AsyncMock(
        return_value=SimpleNamespace(
            id="7", trading=SimpleNamespace(neg_risk_augmented=True, neg_risk_market_id="group")
        )
    )
    seen = []

    def list_notes(*, market_ids):
        seen.append(market_ids)
        return pages(
            [MarketClarification(id=2, marketId=42, content="new", clearBook=True)],
            [
                MarketClarification(id=1, marketId=42, content="old"),
                MarketClarification(id=3, marketId=42, state="failed", content="failed"),
            ],
        )

    client.list_market_clarifications = list_notes
    client._ctx = SimpleNamespace(
        clob=SimpleNamespace(get_json=AsyncMock(return_value={"itode": True}))
    )
    (market,) = await discover_markets(client, 1)
    assert market.neg_risk_augmented and not market.is_other_or_placeholder
    assert market.neg_risk_market_id == "group" and market.accepting_orders
    assert market.clarifications_text == "old\nnew" and market.clear_book_on_start
    assert market.taker_delay_ms == 0 and market.game_start_at.hour == 10 and market.itode_enabled
    assert (market.rewards_min_size, market.rewards_max_spread_cents) == (100, 2.5)
    assert market.description == "Based on final count" and seen[-1] == ("42",)
    assert map_market(sdk_market(secondsDelay=2)).taker_delay_ms == 2000


async def test_current_reward_allocations_and_order_scoring():
    market = map_market(sdk_market(rewardsMinSize=100, rewardsMaxSpread=2.5))
    market.rewards_daily_rate_usd = 75
    client = SimpleNamespace(list_market_rewards=lambda *, condition_id: pages([]))
    await refresh_rewards(client, [market])
    assert market.rewards_daily_rate_usd == 0 and market.rewards_min_size == 100
    other = market.model_copy(update={"condition_id": "0x" + "fe" * 32})
    config = dict(asset_address=PUSD, rate_per_day="5", start_date=utc_now() - timedelta(days=2))
    reward = CurrentReward(
        condition_id=CONDITION,
        rewards_max_spread=3.5,
        rewards_min_size=200,
        rewards_config=[config, config | {"end_date": utc_now() - timedelta(days=1)}],
    )
    client.list_current_rewards = lambda: pages([], [reward])
    await refresh_rewards(client, [market, other])
    assert market.rewards_daily_rate_usd == 5 and other.rewards_daily_rate_usd == 0
    assert market.rewards_max_spread_cents == 3.5 and market.rewards_min_size == 200
    client.get_order_scoring = AsyncMock(return_value=False)
    client.get_orders_scoring = AsyncMock(return_value={"a": True, "b": False})
    assert await order_scoring(client, []) == {}
    assert await order_scoring(client, ["a", "a"]) == {"a": False}
    assert await order_scoring(client, ["a", "b"]) == {"a": True, "b": False}
    client.get_orders_scoring.assert_awaited_once_with(order_ids=["a", "b"])


def snapshot(token=YES, **kwargs):
    return MarketBookEvent(
        type="book",
        payload=sdk_book(token).model_dump()
        | {
            "market": CONDITION,
            "hash": "",
            **kwargs,
        },
    )


def delta(value, size=0, epoch="a", token=YES):
    return MarketPriceChangeEvent(
        type="price_change",
        payload={
            "market": CONDITION,
            "timestamp": str(time_ns() // 1_000_000),
            "price_changes": [
                {
                    "asset_id": token,
                    "price": "0.49",
                    "size": str(size),
                    "side": "SELL",
                    "epoch": epoch,
                    "seq": value,
                    "hash": "",
                }
            ],
        },
    )


@pytest.mark.parametrize(("epoch", "value"), [("a", 24), ("b", 23), ("a", None)])
async def test_sequence_adoption_duplicates_and_asset_local_gaps(epoch, value):
    public = PublicData()
    cache = BookCache(public, 5_000)
    assert cache.update(snapshot())
    assert cache.update(snapshot(NO, epoch="a", seq=22))
    assert cache.update(delta(None, size=3))
    assert cache.update(delta(22))
    assert cache.update(delta(22, size=7))
    assert cache.update(snapshot(epoch="a", seq=21))
    assert cache.update(snapshot(epoch="a", seq=22))
    assert (await cache.get_order_book(YES)).best_ask == 0.52
    assert not cache.update(delta(value, epoch=epoch))
    assert cache.update(delta(23, size=8))
    assert (await cache.get_order_book(YES)).best_ask == 0.49
    assert (await cache.get_order_book(NO)).best_ask == 0.49
    assert public.requests == [YES]
    assert cache.update(snapshot(epoch="b", seq=1))
    assert cache.update(delta(2, epoch="b"))
    assert (await cache.get_order_book(YES)).best_ask == 0.52


async def test_quiet_stream_replaces_watch_set_and_closes():
    subs = asyncio.Queue()
    closed = []

    class Stream:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            closed.append(self)

        async def __aiter__(self):
            await asyncio.Event().wait()
            yield

    async def subscribe(spec):
        await subs.put(spec.asset_ids)
        return Stream()

    cache = BookCache(SimpleNamespace(subscribe=subscribe), 5000)
    cache.update_watch_set([YES, NO])
    watcher = asyncio.create_task(cache.watch())
    try:
        assert await asyncio.wait_for(subs.get(), 1) == (YES, NO)
        cache.update_watch_set([NO, NO])
        assert await asyncio.wait_for(subs.get(), 1) == (NO,)
    finally:
        watcher.cancel()
        await asyncio.gather(watcher, return_exceptions=True)
    assert len(closed) == 2


def token_ref(condition, index, final):
    return TokenReference.model_validate(
        dict(
            condition_id=condition,
            token_id=(NO, YES)[index],
            opposite_token_id=(YES, NO)[index],
            structural_condition_id=None,
            module="v1_ctf",
            outcome_index=index,
            clob_index=1 - index,
            outcome=("No", "Yes")[index],
            resolved=True,
            final_price=str(final),
            title="result",
            market_slug=None,
            closed=True,
            neg_risk=False,
            neg_risk_market_id=None,
            question_index=None,
            event_id=None,
            event_slug=None,
        )
    )


async def test_resolution_batches_include_skips_active_uma_and_splits(db):
    rows = {}
    token_batches = []
    raw_batches = []
    for i in range(1, 27):
        key = f"0x{i:064x}"
        state = {24: "proposed", 25: "challenged", 26: "disputed"}.get(i, "settled")
        rows[key] = dict(
            condition_id=key,
            status="resolved" if i < 24 else "active",
            uma={"state": state, "cycle": 2},
            price="69",
            payouts=(
                [1_000_000, 0] if i == 2 else [500_000, 500_000] if i == 3 else [0, 1_000_000]
            ),
        )
        for mode, action in (("shadow", "BUY_YES"), ("paper", "SKIP")):
            await db.insert_ai_decision(
                DecisionRecord(
                    mode=mode,
                    question="Will X?",
                    market_id=str(i),
                    condition_id="" if i == 1 and action == "SKIP" else key,
                    market_price_yes=0.3,
                    raw_ai_prob_yes=0.8,
                    recommended_action=action,
                )
            )

    def raw(request):
        assert str(request.url).split("?")[0] == RESOLUTIONS and request.method == "GET"
        ids = request.url.params["condition"].split(",")
        raw_batches.append(len(ids))
        return httpx.Response(200, json={"data": [rows[i] for i in reversed(ids)]})

    async def references(*, condition_ids):
        token_batches.append(len(condition_ids))
        return tuple(
            token_ref(key, j, Decimal(n) / 1_000_000)
            for key in condition_ids
            for j, n in enumerate(rows[key]["payouts"])
        )

    client = SimpleNamespace(
        get_token_references=references,
        get_market=AsyncMock(return_value=SimpleNamespace(id="1", condition_id=f"0x{1:064x}")),
    )
    async with httpx.AsyncClient(transport=httpx.MockTransport(raw)) as http:
        assert await label_decisions(db, client, http=http) == 46
        assert await label_decisions(db, client, http=http) == 0
    assert raw_batches == [20, 6, 3] and sum(token_batches) == 23 and max(token_batches) <= 10
    assert await db.get_runtime_setting(f"uma:0x{26:064x}") == {"state": "disputed", "cycle": 2}
    for mode in ("paper", "shadow"):
        decisions = {int(r["market_id"]): r for r in await db.list_ai_decisions(mode, limit=-1)}
        assert decisions[1]["resolved_yes"] == 1 and decisions[2]["resolved_yes"] == 0
        assert decisions[3]["resolved_yes"] is None and decisions[3]["payout_ratio"] == 0.5
        assert decisions[3]["resolved_at"] and decisions[3]["uma_state"] == "settled"
        for i in (24, 25, 26):
            assert decisions[i]["uma_state"] == rows[f"0x{i:064x}"]["uma"]["state"]
            assert decisions[i]["resolved_at"] is None and decisions[i]["payout_ratio"] is None


async def test_shadow_requires_a_strict_cross_and_records_three_markouts(db, monkeypatch):
    client = PublicData()
    settings = Settings(trading_mode="shadow")
    adapter = PaperPolymarketAdapter(settings, db, public_client=client)
    await adapter.connect()
    steps = []

    async def skip_wait(delay):
        steps.append(round(delay))

    monkeypatch.setattr(
        "polybot.polymarket.paper.asyncio",
        SimpleNamespace(sleep=skip_wait, create_task=asyncio.create_task, gather=asyncio.gather),
    )
    try:
        order = await adapter.place_order(
            map_market(client.market), "YES", "BUY", 5, 0.47, post_only=True
        )
        timestamp = time_ns() // 1_000_000
        for price in ("0.47", "0.46"):
            timestamp += 1
            client.books[YES] = sdk_book(asks=((price, "5"),), timestamp=str(timestamp))
            await adapter.reconcile()
            assert bool(await db.list_positions("shadow")) == (price == "0.46")
        await asyncio.gather(*adapter._markouts)
        assert steps == [10, 60, 300]
        (mark,) = await db.conn.execute_fetchall("SELECT * FROM order_markouts")
        assert mark["order_id"] == order.id and mark["fill_price"] == 0.47
        assert mark["mid_10s"] == mark["mid_60s"] == mark["mid_300s"] == 0.455
        assert mark["markout_60s_bps"] == pytest.approx((0.455 / 0.47 - 1) * 10000)
        assert await db.get_factor_exposure_usd("sports", "shadow") == 2.35
        for other in ("live", "canary", "paper"):
            assert not await db.list_orders(other)
    finally:
        await adapter.close()


async def reserve_canary(db, settings, shares=5, *, price=0.4, intent="test"):
    market = map_market(sdk_market())
    order = order_intent(
        settings,
        market,
        normalize_book(sdk_book()),
        "YES",
        "BUY",
        shares,
        price,
        client_intent_id=intent,
        post_only=True,
    )
    async with db.write_tx():
        readiness = AccountReadiness(
            connection_mode="allowlisted_eoa", geoblock_mode="unrestricted", country_code="CH", can_buy=True, can_sell=True,
        )
        await reserve_orders(db, [order], market, settings, readiness=readiness)
    return order


@pytest.mark.parametrize(
    ("start", "cash", "shares", "reason"),
    [
        (101, 101, 5, "canary_max_bankroll_usd"),
        (96, 100, 12.5, ""),
        (96, 100, 12.51, "canary_max_order_risk_usd"),
        (100, 100, 5, ""),
        (100, 100, 5.01, "canary_max_order_risk_usd"),
        (100, 98, 5, "daily_loss_limit_reached"),
    ],
)
async def test_canary_bankroll_order_and_remaining_daily_risk(db, start, cash, shares, reason):
    settings = Settings(trading_mode="canary", connection_mode="allowlisted_eoa", enforce_shadow_promotion_gate=False)
    await db.update_account_balances("canary", cash_usd=cash)
    await db.record_nav_checkpoint("canary", start)
    await db.record_nav_checkpoint("canary", cash)
    order = await reserve_canary(db, settings, shares)
    assert order.reason == reason
    assert (order.status == "pending") == (reason == "")
    assert not await db.list_orders("live")


async def test_canary_flows_peak_and_factor_limits(db):
    settings = Settings(trading_mode="canary", connection_mode="allowlisted_eoa", enforce_shadow_promotion_gate=False)
    await db.update_account_balances("canary", cash_usd=90)
    assert (await reserve_canary(db, settings)).reason == "canary_nav_unverified"
    await db.record_nav_checkpoint("canary", 100, now=utc_now() - timedelta(days=2))
    await db.record_nav_checkpoint("canary", 95, now=utc_now() - timedelta(days=1))
    await db.record_nav_checkpoint("canary", 90, external_flow_delta_usd=-5)
    refused = await reserve_canary(db, settings, intent="peak")
    assert refused.reason == "canary_max_drawdown_usd"
    await db.record_nav_checkpoint("canary", 95)
    settings.max_factor_exposure_pct = 0.02
    assert (await reserve_canary(db, settings, intent="factor")).reason == "max_factor_exposure_pct"


async def test_canary_reservation_race_and_pending_fills(db):
    settings = Settings(trading_mode="canary", connection_mode="allowlisted_eoa", enforce_shadow_promotion_gate=False)
    await db.update_account_balances("canary", cash_usd=100)
    await db.record_nav_checkpoint("canary", 100)
    orders = await asyncio.gather(*(reserve_canary(db, settings, intent=str(i)) for i in range(4)))
    (winner,) = [o for o in orders if o.status == "pending"]
    assert sum(o.reason == "canary_max_open_positions" for o in orders) == 3
    assert winner.risk_factor == "sports" and winner.reserved_usd == 2
    await db.update_order_status(winner.id, "matched")
    assert (await reserve_canary(db, settings, intent="late")).reason == "canary_max_open_positions"


async def test_canary_direct_reservation_also_needs_promotion(db):
    settings = Settings(trading_mode="canary", connection_mode="allowlisted_eoa")
    await db.update_account_balances("canary", cash_usd=100)
    await db.record_nav_checkpoint("canary", 100)
    result = await reserve_canary(db, settings)
    assert result.reason.startswith("insufficient_resolved_clusters")
    assert result.status == "rejected" and result.reserved_usd == 0


_DERIVATION = PRODUCTION_CONFIG.wallet_derivation
DEPOSIT = derive_beacon_deposit_wallet_address(HOLDER, _DERIVATION)
SESSION_PK = "0x" + "02" * 32
SESSION = Account.from_key(SESSION_PK).address
BUILDER_CODE = "0x" + "bc" * 32
ROUTE = SettlementRoute.V1_STANDARD


@pytest.fixture
def region(monkeypatch):
    body = {"blocked": False, "country": "ES"}
    http = httpx.AsyncClient

    def respond(req):
        assert str(req.url) == "https://polymarket.com/api/geoblock"
        return httpx.Response(200, json=body)

    monkeypatch.setattr(
        httpx, "AsyncClient", lambda **kw: http(transport=httpx.MockTransport(respond), **kw)
    )
    return body


@pytest.mark.parametrize(
    ("country", "region", "blocked", "expected"),
    [
        ("DE", "", False, "close_only"),
        ("US", "IL", True, "close_only"),
        ("CA", "CA-BC", False, "close_only"),
        ("CA", "QC", False, "close_only"),
        ("CA", "NS", False, "unrestricted"),
        ("CA", "", False, "unknown"),
        ("NL", "", True, "frontend_close_only_api_open"),
        ("KR", "", False, "frontend_close_only_api_open"),
        ("IE", "", False, "frontend_close_only_api_open"),
        ("JP", "", False, "frontend_close_only_api_open"),
        ("MT", "", False, "frontend_close_only_api_open"),
        ("SY", "", False, "fully_blocked"),
        ("KP", "", True, "fully_blocked"),
        ("UA", "43", False, "fully_blocked"),
        ("UA", "UA-14", True, "fully_blocked"),
        ("UA", "09", True, "fully_blocked"),
        ("UA", "77", False, "unrestricted"),
        ("ES", "", False, "unrestricted"),
        ("ES", "", True, "unknown"),
        ("", "", False, "unknown"),
    ],
)
def test_official_geography(country, region, blocked, expected):
    assert classify_geoblock(dict(blocked=blocked, country=country, region=region)) == expected


class SmartVenue(Venue):
    wallet_type = "DEPOSIT_WALLET"
    wallet = DEPOSIT

    def __init__(self, db, rpc):
        super().__init__(db, rpc)
        self.writes = []
        self.waited = []
        self.queries = []
        self.lost_confirmation = False
        self._ctx = SimpleNamespace(relayer=SimpleNamespace(get_json=AsyncMock()))

    async def factory(self, *, private_key, wallet, api_key=None):
        self.calls.append((private_key, wallet, api_key))
        return self

    def list_wallet_open_orders(self, *, signer_addresses=None):
        self.queries.append(signer_addresses)
        return pages(list(self.orders.values()))

    async def get_builder_fee_rates(self, builder_code):
        assert builder_code == BUILDER_CODE
        return BuilderFeeRates(builder_maker_fee_rate_bps=25, builder_taker_fee_rate_bps=40)

    async def create_limit_order(
        self, *, asset_id, side, price, size, post_only, builder_code=None
    ):
        signed = self.envelope(asset_id, side, price, size, "GTC", post_only)
        return replace(
            signed,
            builder=builder_code or signed.builder,
            maker=self.wallet,
            signer=self.wallet if self.wallet_type == "DEPOSIT_WALLET" else self.signer,
            signature_type=signature_type_for(self.wallet_type),
        )

    def handle(self, method, logs=None):
        self.writes.append(method)
        tx_id = f"relay-{len(self.writes)}"
        tx_hash = Web3.keccak(text=tx_id)
        tx = Web3.to_hex(tx_hash)
        self.rpc.receipts[tx] = {
            "transactionHash": tx_hash,
            "blockNumber": 18,
            "blockHash": Web3.keccak(text="18"),
            "from": DEST,
            "to": self.wallet,
            "logs": logs or [],
            "status": 1,
        }

        async def wait():
            self.waited.append(tx_id)
            (row,) = await self.db.conn.execute_fetchall(
                "SELECT * FROM chain_tx_journal WHERE status='relayed'"
            )
            assert row["nonce"] is None and json.loads(row["metadata_json"])["relayer_id"] == tx_id
            self._ctx.relayer.get_json.return_value = dict(
                state="STATE_CONFIRMED", transaction_id=tx_id, transaction_hash=tx
            )
            if self.lost_confirmation:
                raise TimeoutError("private-key-must-not-leak")
            return TransactionOutcome(transaction_hash=tx, transaction_id=tx_id)

        return SimpleNamespace(transaction_id=tx_id, wait=wait)

    async def approve_erc20(self, *, token_address, spender_address, amount):
        assert token_address == PUSD and amount == MAX_UINT256
        self.rpc.allowances[token_address, spender_address] = amount
        return self.handle("approve")

    async def approve_erc1155_for_all(self, *, token_address, operator_address, approved=True):
        if approved:
            self.rpc.operators.add((token_address, operator_address))
        else:
            self.rpc.operators.discard((token_address, operator_address))
        return self.handle("operator")

    async def transfer_erc20(self, *, token_address, recipient_address, amount):
        self.rpc.balances[token_address] -= amount
        return self.handle(
            "withdrawal", [transfer(token_address, self.wallet, recipient_address, amount)]
        )

    async def merge_positions(self, *, condition_id, amount):
        market = self.rpc.settling
        assert condition_id == market.condition_id
        for token in (market.yes_token_id, market.no_token_id):
            self.rpc.balances[ledger(market.settlement_route), int(token)] -= amount
        self.rpc.balances[PUSD] += amount
        return self.handle(
            "merge", [transfer(PUSD, ADAPTERS[market.settlement_route], self.wallet, amount)]
        )

    async def redeem_positions(self, *, condition_id=None, position_id=None):
        market = self.rpc.settling
        route = market.settlement_route
        if market.protocol_version == "v2":
            assert position_id in (market.yes_token_id, market.no_token_id) and condition_id is None
            amount = (
                self.rpc.balances[ledger(route), int(position_id)]
                if position_id == market.yes_token_id
                else 0
            )
            self.rpc.balances[ledger(route), int(position_id)] = 0
        else:
            assert condition_id == market.condition_id and position_id is None
            amount = 0
            for token in (market.yes_token_id, market.no_token_id):
                amount += self.rpc.balances[ledger(route), int(token)] // 2
                self.rpc.balances[ledger(route), int(token)] = 0
        self.rpc.balances[PUSD] += amount
        return self.handle(
            "redeem", [transfer(PUSD, ADAPTERS[route], self.wallet, amount)] if amount else []
        )


def smart_profile(
    db, monkeypatch, mode="relayer_account", *, holder=DEPOSIT, kind="DEPOSIT_WALLET"
):
    settings = Settings(
        trading_mode="live",
        enforce_shadow_promotion_gate=False,
        connection_mode=mode,
        holder_address=holder,
        owner_address=HOLDER,
        session_private_key=SecretStr(SESSION_PK),
        relayer_api_key=SecretStr("inert-relay"),
        relayer_api_key_address=HOLDER,
        builder_api_key=SecretStr("builder"),
        builder_api_secret=SecretStr("secret"),
        builder_api_passphrase=SecretStr("passphrase"),
        polymarket_allow_approvals=True,
        polymarket_allow_operator_approvals=True,
    )
    account = InertAccount()
    if mode == "session_key":
        account.address = SESSION
        account.key = bytes.fromhex(SESSION_PK[2:])
    rpc = Polygon(account, db)
    rpc.pol = 0
    code = rpc.get_code

    async def deployed(address, **kwargs):
        return b"wallet" if address == holder else await code(address, **kwargs)

    rpc.get_code = deployed
    venue = SmartVenue(db, rpc)
    venue.wallet, venue.wallet_type, venue.signer = holder, kind, account.address
    monkeypatch.setattr(
        "polybot.polymarket.live.AsyncSecureClient", SimpleNamespace(create=venue.factory)
    )
    wallet = WalletChain(settings, db, account, providers=[rpc])
    return settings, wallet, venue


def evidence(**updates):
    now = utc_now()
    return SessionGrantEvidence.model_validate(
        dict(
            holder_address=DEPOSIT,
            signer_address=SESSION,
            owner_address=HOLDER,
            scopes=["CLOB"],
            registry_active=True,
            valid_until=now + timedelta(hours=4315),
            verified_at=now,
        )
        | updates
    )


def owner_client():
    key = AuthorizedSessionKey(
        address=SESSION,
        scopes=(SessionKeyKnownScope.CLOB,),
        valid_until=utc_now() + timedelta(hours=4315),
    )
    return SimpleNamespace(
        signer=HOLDER,
        wallet=DEPOSIT,
        wallet_type="DEPOSIT_WALLET",
        authorize_session_key=AsyncMock(
            return_value=AuthorizeSessionKeyResult(
                session_key=key,
                transaction=TransactionOutcome(
                    transaction_hash="0x" + "aa" * 32, transaction_id="grant"
                ),
            )
        ),
        fetch_session_keys=AsyncMock(return_value=(key,)),
        revoke_session_key=AsyncMock(),
    )


@pytest.mark.parametrize(
    "changes",
    [
        {"holder_address": DEST},
        {"owner_address": DEST},
        {"signer_address": HOLDER},
        {"scopes": ["ALL"]},
        {"scopes": ["CLOB", "COMBOSRFQ"]},
        {"registry_active": False},
        {"withdraw_capable": True},
        {"valid_until": utc_now() - timedelta(seconds=1)},
        {"valid_until": utc_now() + timedelta(days=180)},
        {"valid_until": None},
        {"verified_at": None},
        {"verified_at": utc_now() + timedelta(hours=1)},
    ],
)
def test_session_evidence_rejects_spoofed_or_overprivileged_grants(changes):
    with pytest.raises(PermissionError):
        validate_session_grant(evidence(**changes), holder=DEPOSIT, signer=SESSION, owner=HOLDER)


async def test_session_registry_and_l2_checks_never_give_owner_custody(db, monkeypatch, region):
    settings, wallet, venue = smart_profile(db, monkeypatch, "session_key")
    venue.rpc.allowances[PUSD, EXCHANGES[ROUTE]] = MAX_UINT256
    owner = owner_client()
    grant = await authorize_clob_session_key(owner, SESSION, db=db, idempotency_key="once")
    owner.authorize_session_key.assert_awaited_once_with(
        address=SESSION, scopes=(SessionKeyKnownScope.CLOB,), idempotency_key="once"
    )
    assert not grant.withdraw_capable
    assert await load_session_grant(db, holder=DEPOSIT, signer=SESSION, owner=HOLDER) == grant
    adapter = LivePolymarketAdapter(settings, db, wallet_chain=wallet, public_client=PublicData())
    await adapter.connect()
    try:
        assert venue.calls == [(SESSION_PK, DEPOSIT, None)] and venue.queries[0] == [SESSION]
        assert (
            adapter.risk_enabled and not adapter.readiness.can_withdraw and not wallet.gas_sponsored
        )
        market = map_market(sdk_market())
        order = await adapter.place_order(market, "YES", "BUY", 5, 0.47, post_only=True)
        assert order.status == "open"
        for operation in (
            adapter.merge_positions(market),
            adapter.redeem_positions(market),
            adapter.request_withdrawal(1, DEST, actor="test"),
            wallet.setup_trading_approvals(),
            wallet.ensure_trading_approval(ROUTE, "SELL", 1, allow_operator_approvals=True),
            wallet.wrap_collateral(1, request_id="denied"),
        ):
            with pytest.raises(PermissionError, match="CLOB session"):
                await operation
        assert not venue.writes and not venue.rpc.sent and not venue.rpc.account.envelopes
        owner.fetch_session_keys.return_value = ()
        await revoke_clob_session_key(owner, SESSION, db=db)
        await adapter.reconcile()
        assert not adapter.risk_enabled and order.exchange_order_id in venue.cancellations
        with pytest.raises(PermissionError):
            await load_session_grant(db, holder=DEPOSIT, signer=SESSION, owner=HOLDER)
    finally:
        await adapter.close()


async def test_fake_sdk_session_classification_and_missing_authority_do_not_authenticate(
    db, monkeypatch, region
):
    with pytest.raises(PermissionError, match="owner"):
        smart_profile(db, monkeypatch, "session_key", holder=DEST)
    settings, wallet, venue = smart_profile(db, monkeypatch, "session_key")
    adapter = LivePolymarketAdapter(settings, db, wallet_chain=wallet, public_client=PublicData())
    with pytest.raises(PermissionError, match="Missing"):
        await adapter.connect()
    assert not venue.calls
    await save_session_grant(db, evidence())
    owner = owner_client()
    owner.fetch_session_keys.return_value = ()
    adapter = LivePolymarketAdapter(
        settings, db, wallet_chain=wallet, public_client=PublicData(), owner_client=owner
    )
    with pytest.raises(PermissionError, match="not active"):
        await adapter.connect()
    assert not venue.calls
    venue.list_wallet_open_orders = lambda **kw: pages()
    adapter = LivePolymarketAdapter(settings, db, wallet_chain=wallet, public_client=PublicData())
    with pytest.raises(PermissionError, match="authorization"):
        await adapter.connect()
    assert venue.closed and await db.get_runtime_setting("live_holder") is None
    await adapter.close()


@pytest.mark.parametrize(
    ("mode", "holder", "kind"),
    [
        ("relayer_account", DEPOSIT, "DEPOSIT_WALLET"),
        ("builder_bot", derive_uups_deposit_wallet_address(HOLDER, _DERIVATION), "DEPOSIT_WALLET"),
        ("legacy_smart_wallet", derive_proxy_wallet_address(HOLDER, _DERIVATION), "POLY_PROXY"),
        ("legacy_smart_wallet", derive_safe_wallet_address(HOLDER, _DERIVATION), "GNOSIS_SAFE"),
    ],
)
async def test_sponsors_bind_existing_holder_with_zero_pol_and_wait_for_transfer(
    db, monkeypatch, region, mode, holder, kind
):
    from polybot.runtime_bridge import PolymarketEngineAdapter

    settings, wallet, venue = smart_profile(db, monkeypatch, mode, holder=holder, kind=kind)
    settings.builder_code = BUILDER_CODE
    adapter = LivePolymarketAdapter(settings, db, public_client=PublicData(), wallet_chain=wallet)
    await adapter.connect()
    try:
        assert (
            adapter.risk_enabled
            and adapter.readiness.gas_sponsored
            and adapter.readiness.can_withdraw
        )
        assert (await adapter.get_balances()).pol == 0
        assert await db.get_runtime_setting("live_holder") == holder
        ((key, used, sponsor),) = venue.calls
        assert key == Web3.to_hex(InertAccount.key) and used == holder
        if mode == "builder_bot":
            assert sponsor == BuilderApiKey(key="builder", secret="secret", passphrase="passphrase")
        else:
            assert sponsor == RelayerApiKey(key="inert-relay", address=HOLDER)
        order = await adapter.place_order(
            map_market(sdk_market()), "YES", "BUY", 5, 0.47, post_only=True
        )
        assert order.status == "open" and order.reserved_usd == pytest.approx(2.35 * 1.0025)
        assert venue.submissions[0][0].builder == BUILDER_CODE
        venue.get_order_scoring = AsyncMock(return_value=True)
        assert await adapter.maker_scoring() == {order.exchange_order_id: True}
        await PolymarketEngineAdapter(adapter, settings=settings, db=db).sync_resolutions()
        assert (await db.list_orders("live"))[0]["is_scoring"] == 1
        wd = await adapter.request_withdrawal(1, DEST, actor="test")
        assert await db.claim_pending_withdrawal(wd.id, "live")
        await adapter.send_claimed_withdrawal(wd.id)
        assert venue.writes == ["approve", "withdrawal"]
        assert venue.waited == ["relay-1", "relay-2"]
        assert not venue.rpc.sent and not venue.rpc.account.envelopes
        assert (await db.get_withdrawal(wd.id))["status"] == "confirmed"
        assert (await db.get_account("live"))["cash_usd"] == 99
        with pytest.raises(ValueError, match="claimed"):
            await adapter.send_claimed_withdrawal(wd.id)
    finally:
        await adapter.close()


async def test_approval_catalog_matches_sdk_plus_negrisk_perps_opt_in(db, monkeypatch):
    _, wallet, venue = smart_profile(db, monkeypatch)
    wallet.bind_sponsor(venue)
    erc20, erc1155 = _required_trading_approvals(PRODUCTION_CONFIG)
    sdk_pairs = {(a.token_address, a.spender) for a in erc20} | {
        (a.token_address, a.operator) for a in erc1155
    }
    assert len(sdk_pairs) == 17
    expected = sdk_pairs | {(PUSD, NEG_RISK_ADAPTER), (CTF, NEG_RISK_ADAPTER)}
    assert len(expected) == 19 and set(trading_approval_targets(include_perps=True)) == expected
    assert set(trading_approval_targets()) == expected - {(PUSD, PERPS_DEPOSIT)}
    assert len(await wallet.missing_trading_approvals()) == 18
    venue.rpc.allowances[PUSD, NEG_RISK_ADAPTER] = 100_000_000
    await wallet.setup_trading_approvals()
    await wallet.setup_trading_approvals()
    assert len(venue.waited) == 18
    assert await wallet.missing_trading_approvals(include_perps=True) == [(PUSD, PERPS_DEPOSIT)]
    await wallet.setup_trading_approvals(include_perps=True)
    assert len(venue.waited) == 19 and not await wallet.missing_trading_approvals(
        include_perps=True
    )
    assert set(venue.rpc.allowances.values()) == {MAX_UINT256}
    assert not venue.rpc.sent


@pytest.mark.parametrize(
    ("version", "neg"), [("v1", False), ("v1", True), ("v2", False), ("v2", True)]
)
async def test_sponsored_settlement_checks_payout_and_position_consumption(
    db, monkeypatch, version, neg
):
    _, wallet, venue = smart_profile(db, monkeypatch, "builder_bot")
    wallet.bind_sponsor(venue)
    market = map_market(sdk_market(version, neg))
    await db.update_account_balances("live", cash_usd=100)
    await seed_settlement(db, venue.rpc, market)
    venue.rpc.operators.clear()
    assert (
        await settle(
            db, "live", market, "merge", shares=4, wallet=wallet, allow_operator_approvals=True
        )
        == 4
    )
    market.resolution_status = "resolved"
    assert await settle(db, "live", market, "redeem", wallet=wallet) == 6
    assert await settle(db, "live", market, "redeem", wallet=wallet) == 0
    assert venue.writes == ["operator", "merge", "redeem"] + (["redeem"] if version == "v2" else [])
    assert len(venue.waited) == len(venue.writes)
    assert (await db.get_account("live"))["cash_usd"] == 110
    assert not await db.list_positions("live", status="open")
    assert not await wallet._active() and not venue.rpc.sent


async def test_lost_relayer_ack_poll_recovers_without_replay(db, monkeypatch):
    _, wallet, venue = smart_profile(db, monkeypatch)
    wallet.bind_sponsor(venue)
    await db.update_account_balances("live", cash_usd=100)
    review = await wallet.request_withdrawal(3, DEST, actor="test")
    assert await db.claim_pending_withdrawal(review.id, "live")
    venue.lost_confirmation = True
    with pytest.raises(RuntimeError, match="reconciliation") as exc:
        await wallet.send_claimed_withdrawal(review.id)
    assert "private-key" not in str(exc.value)
    assert (await db.get_withdrawal(review.id))["status"] == "sending"
    await wallet.reconcile_pending()
    await wallet.reconcile_pending()
    assert (await db.get_withdrawal(review.id))["status"] == "confirmed"
    assert (await db.get_account("live"))["cash_usd"] == 97 and venue.writes == ["withdrawal"]
    venue._ctx.relayer.get_json.assert_awaited_once_with("/v1/account/transactions/relay-1")


async def test_inspection_is_public_and_only_confirmed_provision_omits_wallet(
    db, monkeypatch, region
):
    settings, wallet, venue = smart_profile(db, monkeypatch, "builder_bot")
    settings.trading_mode = "paper"
    factory = AsyncMock(return_value=venue)
    monkeypatch.setattr(
        "polybot.polymarket.account.AsyncSecureClient", SimpleNamespace(create=factory)
    )
    loader = SimpleNamespace(calls=0)

    def load(settings):
        loader.calls += 1
        return wallet.account

    monkeypatch.setattr("polybot.polymarket.wallet_chain.load_wallet", load)
    inspected = await inspect_account(settings, providers=[venue.rpc])
    assert inspected.holder_address == DEPOSIT and not inspected.can_buy
    assert PolymarketBridgeClient(inspected).funding_holder() == DEPOSIT
    with pytest.raises(PermissionError):
        await provision_builder_deposit_wallet(settings, confirmed=True)
    settings.holder_address = ""
    with pytest.raises(PermissionError):
        await provision_builder_deposit_wallet(settings)
    assert loader.calls == 0 and not factory.called
    assert await provision_builder_deposit_wallet(settings, confirmed=True) == DEPOSIT
    assert loader.calls == 1 and venue.closed and "wallet" not in factory.await_args.kwargs
    assert isinstance(factory.await_args.kwargs["api_key"], BuilderApiKey)


@pytest.mark.parametrize(("country", "closed_only"), [("US", False), ("DE", False), ("GB", False), ("FR", False), ("NL", True)])
async def test_close_only_cancels_entries_preserves_reductions(
    db, monkeypatch, region, country, closed_only
):
    settings, wallet, venue = smart_profile(db, monkeypatch)
    adapter = LivePolymarketAdapter(settings, db, public_client=PublicData(), wallet_chain=wallet)
    await adapter.connect()
    try:
        market = map_market(sdk_market())
        first = await adapter.place_order(market, "YES", "BUY", 5, 0.47, post_only=True)
        venue.fill(first.exchange_order_id, 5, maker=True)
        await adapter.reconcile()
        resting = await adapter.place_order(market, "YES", "BUY", 5, 0.47, post_only=True)
        region.update(country=country, blocked=True)
        venue.closed_only = closed_only
        adapter._checked_at = 0
        await adapter.reconcile()
        assert resting.exchange_order_id in venue.cancellations
        assert not adapter.risk_enabled and adapter.readiness.can_sell
        assert "close_only" in adapter.issues
        with pytest.raises(PermissionError):
            await adapter.place_order(market, "YES", "BUY", 5, 0.47, post_only=True)
        reduced = await adapter.place_order(
            market, "YES", "SELL", 5, 0.49, post_only=True, position_id=first.position_id
        )
        assert reduced.status == "open"
        region.update(country="IR")
        adapter._checked_at = 0
        await adapter.reconcile()
        assert not adapter.readiness.can_sell and reduced.exchange_order_id in venue.cancellations
        with pytest.raises(PermissionError):
            await adapter.place_order(
                market, "YES", "SELL", 5, 0.49, post_only=True, position_id=first.position_id
            )
    finally:
        await adapter.close()


async def test_nex_failed_to_confirmed_deduplicated_and_hash_correction(db, monkeypatch, region):
    settings, wallet, venue = smart_profile(db, monkeypatch)
    adapter = LivePolymarketAdapter(settings, db, public_client=PublicData(), wallet_chain=wallet)
    await adapter.connect()
    try:
        market = map_market(sdk_market())
        order = await adapter.place_order(market, "YES", "BUY", 5, 0.47, post_only=True)
        venue.fill(order.exchange_order_id, 5, maker=True, status="FAILED")
        await adapter.reconcile()
        (failed,) = await db.list_orders("live")
        assert failed["status"] == "quarantined" and failed["reserved_usd"] == 2.35
        assert not await db.list_positions("live") and not adapter.risk_enabled
        failed_trade = venue.trades[0]
        confirmed = SimpleNamespace(
            **(vars(failed_trade) | {"status": "CONFIRMED", "transaction_hash": "0x123"})
        )
        venue.trades.extend([confirmed, failed_trade])
        venue.positions[YES] = Decimal(5)
        venue.rpc.balances[PUSD] -= 2_350_000
        await adapter.reconcile()
        confirmed.transaction_hash = "0x456"
        await adapter.reconcile()
        (filled,) = await db.list_orders("live")
        assert (
            filled["filled_size"] == 5
            and filled["reserved_usd"] == 0
            and filled["status"] == "filled"
        )
        assert (await db.get_position(order.position_id))["shares"] == 5
        context = await db.get_runtime_setting(f"clob:live:{order.id}")
        assert context["fills"][confirmed.id]["tx_hash"] == "0x456" and adapter.risk_enabled
        venue.trades = [failed_trade]
        await adapter.reconcile()
        assert adapter.risk_enabled and (await db.get_position(order.position_id))["shares"] == 5
    finally:
        await adapter.close()


async def test_heartbeat_recovers_once_from_server_cursor(db, monkeypatch, region):
    settings, wallet, venue = smart_profile(db, monkeypatch)
    adapter = LivePolymarketAdapter(settings, db, public_client=PublicData(), wallet_chain=wallet)
    await adapter.connect()
    try:
        await adapter.place_order(map_market(sdk_market()), "YES", "BUY", 5, 0.47, post_only=True)
        ids = []

        async def heartbeat(*, heartbeat_id):
            ids.append(heartbeat_id)
            if len(ids) == 1:
                raise OrderHeartbeatMismatchError("expected")
            if len(ids) == 3:
                adapter._enable_heartbeat = False
            return SimpleNamespace(heartbeat_id="returned")

        venue.send_order_heartbeat = heartbeat
        adapter._enable_heartbeat = True
        monkeypatch.setattr("polybot.polymarket.live.monotonic", iter([10, 15, 20, 25]).__next__)
        await asyncio.wait_for(adapter._send_heartbeats(), 1)
        assert ids == ["", "expected", "returned"] and adapter.risk_enabled
    finally:
        await adapter.close()


async def test_canary_live_stack_isolates_cash_orders_and_cancellations(db, monkeypatch, region):
    settings = Settings(
        trading_mode="canary",
        enforce_shadow_promotion_gate=False,
        connection_mode="allowlisted_eoa",
        holder_address=HOLDER,
        polymarket_verified_eoa=HOLDER,
    )
    account = InertAccount()
    rpc = Polygon(account, db)
    rpc.allowances[PUSD, EXCHANGES[ROUTE]] = MAX_UINT256
    wallet = WalletChain(settings, db, account, providers=[rpc])
    venue = Venue(db, rpc)
    venue.mode = "canary"
    monkeypatch.setattr(
        "polybot.polymarket.live.AsyncSecureClient", SimpleNamespace(create=venue.factory)
    )
    adapter = LivePolymarketAdapter(settings, db, public_client=PublicData(), wallet_chain=wallet)
    await adapter.connect()
    try:
        assert adapter.risk_enabled and (await db.get_account("canary"))["cash_usd"] == 100
        market = map_market(sdk_market())
        refused = await adapter.place_order(market, "YES", "BUY", 5, 0.42, post_only=True)
        assert refused.reason == "canary_max_order_risk_usd" and not venue.submissions
        order = await adapter.place_order(market, "YES", "BUY", 5, 0.4, post_only=True)
        assert order.status == "open" and order.mode == "canary"
        blocked = await adapter.place_order(market, "YES", "BUY", 5, 0.4, post_only=True)
        assert blocked.reason == "canary_max_open_positions"
        assert await adapter.cancel_order(order.id)
        await adapter.reconcile()
        assert venue.cancellations == [order.exchange_order_id]
        assert (await db.get_account("live"))["cash_usd"] == 0 and not await db.list_orders("live")
        sign = venue.create_limit_order

        async def changed_nav(**kwargs):
            signed = await sign(**kwargs)
            await db.update_account_balances("canary", cash_usd=98)
            return signed

        venue.create_limit_order = changed_nav
        with pytest.raises(PermissionError, match="daily_loss_limit_reached"):
            await adapter.place_order(market, "YES", "BUY", 5, 0.4, post_only=True)
        assert len(venue.submissions) == 1
    finally:
        await adapter.close()


def bridge_profile(**updates):
    return AccountReadiness.model_validate(
        dict(
            connection_mode="session_key",
            wallet_type="deposit_wallet",
            geoblock_mode="unrestricted",
            holder_address=DEPOSIT,
            signer_address=SESSION,
            session_grant=evidence(),
        )
        | updates
    )


@pytest.mark.parametrize(
    "kwargs",
    [
        {"base_url": "http://bridge.polymarket.com"},
        {"base_url": BRIDGE + ".example.org"},
        {"base_url": BRIDGE + "@example.org"},
        {"base_url": BRIDGE + "/proxy"},
        {"base_url": BRIDGE + "?next=foo"},
        {"timeout": 0},
        {"timeout": True},
        {"timeout": float("inf")},
        {"timeout": float("nan")},
        {"timeout": 301},
        {"builder": "bad"},
    ],
)
def test_bridge_pins_https_origin_and_timeout(kwargs):
    with pytest.raises(ValueError):
        PolymarketBridgeClient(bridge_profile(), **kwargs)


async def test_bridge_quote_minimum_deposit_withdrawal_and_status_pagination():
    calls = []
    origin = "0x" + "34" * 20

    def handler(request):
        assert request.url.host == "bridge.polymarket.com"
        body = json.loads(request.content) if request.content else None
        calls.append((request.method, request.url.path, body))
        if request.url.path == "/supported-assets":
            assert request.method == "GET"
            result = {
                "supportedAssets": [
                    {
                        "chainId": "137",
                        "chainName": "Polygon",
                        "minCheckoutUsd": 2,
                        "token": {
                            "name": "USD Coin",
                            "symbol": "USDC",
                            "address": USDC,
                            "decimals": 6,
                        },
                    }
                ]
            }
        elif request.url.path == "/quote":
            assert request.method == "POST"
            inbound = body["toTokenAddress"] == PUSD
            assert body["recipientAddress"] == (DEPOSIT if inbound else DEST)
            assert body["fromTokenAddress"] == (USDC if inbound else PUSD)
            result = {
                "quoteId": "q",
                "estToTokenBaseUnit": "1999000",
                "estCheckoutTimeMs": 8000,
                "estInputUsd": float(body["fromAmountBaseUnit"]) / 1_000_000,
                "estFeeBreakdown": {"totalImpactUsd": 0.001},
            }
        elif request.url.path in ("/deposit", "/withdraw"):
            assert request.method == "POST" and request.headers["X-Builder-Code"] == BUILDER_CODE
            expected = {"address": DEPOSIT}
            if request.url.path == "/withdraw":
                expected.update(toChainId="137", toTokenAddress=USDC, recipientAddr=DEST)
            assert body == expected
            result = {"address": {"evm": origin}, "note": "test"}
        else:
            assert request.method == "GET" and request.url.path == f"/status/{origin}"
            if request.url.params.get("cursor") == "next":
                result = {"transactions": [], "nextCursor": None}
            else:
                result = {
                    "transactions": [
                        {
                            "fromChainId": "137",
                            "fromTokenAddress": USDC,
                            "fromAmountBaseUnit": "2000000",
                            "toChainId": "137",
                            "toTokenAddress": PUSD,
                            "status": "COMPLETED",
                            "txHash": "0xabc",
                            "createdTimeMs": 1797382376000,
                        }
                    ],
                    "nextCursor": "next",
                }
        return httpx.Response(200, json=result)

    transport = httpx.MockTransport(handler)
    client = PolymarketBridgeClient(bridge_profile(), builder=BUILDER_CODE, transport=transport)
    deposit = dict(from_chain_id="137", from_token_address=USDC, from_amount_base_unit="2000000")
    with pytest.raises(PermissionError, match="holder"):
        await client.quote(**deposit, recipient_address=SESSION)
    for address in (HOLDER, SESSION):
        with pytest.raises(PermissionError):
            PolymarketBridgeClient(
                bridge_profile(holder_address=address, signer_address=address)
            ).funding_holder()
    with pytest.raises(ValueError, match="Unsupported"):
        await client.quote(**(deposit | {"from_chain_id": "1"}))
    with pytest.raises(ValueError, match="minCheckoutUsd"):
        await client.deposit(**(deposit | {"from_amount_base_unit": "1999999"}))
    assert not any(path == "/deposit" for _, path, _ in calls)
    quote = await client.quote(**deposit)
    assert quote.est_to_amount_base_unit == "1999000" and quote.est_fee_usd == 0.001
    instructions = await client.deposit(**deposit)
    assert instructions.holder_address == DEPOSIT and instructions.addresses == {"evm": origin}
    withdraw = dict(
        to_chain_id="137",
        to_token_address=USDC,
        recipient_address=DEST,
        from_amount_base_unit="3000000",
    )
    with pytest.raises(PermissionError, match="owner"):
        await client.withdraw(**withdraw)
    owner = PolymarketBridgeClient(
        bridge_profile(
            connection_mode="builder_bot",
            signer_address=HOLDER,
            session_grant=None,
            can_withdraw=True,
        ),
        builder=BUILDER_CODE,
        transport=transport,
    )
    assert (await owner.withdraw(**withdraw)).addresses["evm"] == origin
    (status,) = await client.status(origin)
    assert status.status == "COMPLETED" and status.created_at.timestamp() == 1797382376
    with pytest.raises(ValueError):
        await client.status("../quote?evil")
    assert all(SESSION not in str(body) for _, _, body in calls)


async def test_bridge_rejects_redirect_without_leaking_holder():
    visited = []

    def redirect(request):
        visited.append(request.url.host)
        return httpx.Response(307, headers={"location": "https://other.example/asset"})

    client = PolymarketBridgeClient(bridge_profile(), transport=httpx.MockTransport(redirect))
    with pytest.raises(httpx.HTTPStatusError):
        await client.supported_assets()
    assert visited == ["bridge.polymarket.com"]


async def test_no_ledger_binding_or_opening_balance_until_fully_funded(db, monkeypatch, region):
    settings = Settings(
        trading_mode="live",
        enforce_shadow_promotion_gate=False,
        connection_mode="allowlisted_eoa",
        holder_address=HOLDER,
        polymarket_verified_eoa=HOLDER,
        polymarket_allow_approvals=True,
    )
    account = InertAccount()
    rpc = Polygon(account, db)
    rpc.pol = 0
    wallet = WalletChain(settings, db, account, providers=[rpc])
    venue = Venue(db, rpc)
    monkeypatch.setattr(
        "polybot.polymarket.live.AsyncSecureClient", SimpleNamespace(create=venue.factory)
    )
    adapter = LivePolymarketAdapter(settings, db, public_client=PublicData(), wallet_chain=wallet)
    await adapter.connect()
    try:
        assert "insufficient_pol" in adapter.issues and not adapter.risk_enabled
        assert await db.get_runtime_setting("live_holder") is None
        assert (await db.get_account("live"))["initial_balance_usd"] == 0
        rpc.pol = 10**18
        rpc.balances[PUSD] = 75_000_000
        await adapter.reconcile()
        assert await db.get_runtime_setting("live_holder") == HOLDER
        assert (await db.get_account("live"))["initial_balance_usd"] == 75
        (profile,) = await db.conn.execute_fetchall("SELECT * FROM account_profiles")
        assert (
            profile["holder_address"] == HOLDER and profile["connection_mode"] == "allowlisted_eoa"
        )
    finally:
        await adapter.close()


async def test_account_recheck_before_signing_prevents_approval_and_post(db, monkeypatch, region):
    settings, wallet, venue = smart_profile(db, monkeypatch)
    adapter = LivePolymarketAdapter(settings, db, public_client=PublicData(), wallet_chain=wallet)
    await adapter.connect()
    try:
        assert adapter.risk_enabled
        venue.closed_only = True
        with pytest.raises(PermissionError, match="eligibility"):
            await adapter.place_order(
                map_market(sdk_market()), "YES", "BUY", 5, 0.47, post_only=True
            )
        assert not venue.writes and not venue.submissions
        (row,) = await db.list_orders("live")
        assert row["status"] == "rejected" and row["reserved_usd"] == 0
    finally:
        await adapter.close()


async def test_observe_and_unknown_owner_cannot_open_secure_client(db, monkeypatch, region):
    factory = AsyncMock()
    monkeypatch.setattr(
        "polybot.polymarket.live.AsyncSecureClient", SimpleNamespace(create=factory)
    )
    settings = Settings(trading_mode="live")
    observed = await inspect_account(settings)
    assert observed.blocking_reasons == ["observe_only"]
    adapter = LivePolymarketAdapter(settings, db, public_client=PublicData())
    with pytest.raises(PermissionError, match="Observe"):
        await adapter.connect()
    settings = Settings(trading_mode="live", connection_mode="relayer_account", holder_address=DEST)
    with pytest.raises(PermissionError, match="control"):
        WalletChain(settings, db, InertAccount(), providers=[])
    assert not factory.called


async def test_session_without_owner_key_uses_only_verified_holder_for_funding(
    db, monkeypatch, region
):
    settings, _, venue = smart_profile(db, monkeypatch, "session_key")
    await save_session_grant(
        db, evidence(signer_address=SESSION.lower(), holder_address=DEPOSIT.lower())
    )
    settings.trading_mode = "paper"
    profile = await inspect_account(settings, signer_address=SESSION, db=db, providers=[venue.rpc])
    assert PolymarketBridgeClient(profile).funding_holder() == DEPOSIT and not venue.calls
    with pytest.raises(PermissionError, match="grant"):
        PolymarketBridgeClient(profile.model_copy(update={"holder_address": DEST})).funding_holder()
    async with db.write_tx() as conn:
        await conn.execute("UPDATE session_grants SET withdraw_capable=1")
    with pytest.raises(PermissionError, match="changed"):
        await load_session_grant(db, holder=DEPOSIT, signer=SESSION, owner=HOLDER)


async def test_discovery_both_versions_clob_evidence_and_event_lookup_once():
    public = PublicData()
    raw = sdk_market(
        "v2", neg=True, groupItemTitle="Named", onchainEventId="0x02" + "ba" * 17 + "00" * 14
    )
    invalid = sdk_market("v1", neg=True, id="45")
    request = {}

    def listing(**kwargs):
        request.update(kwargs)
        return pages([invalid, raw])

    public.list_markets = listing
    public.get_event = AsyncMock(
        return_value=SimpleNamespace(id="7", trading=SimpleNamespace(neg_risk_augmented=True))
    )

    async def compact(path):
        if path.endswith(CONDITION):
            return {"fd": {"r": 0, "e": 1, "to": True}}
        assert path == "/clob-markets/" + raw.condition_id
        return {
            "c": raw.condition_id,
            "nr": True,
            "cbos": True,
            "itode": True,
            "sd": 3,
            "gst": "2027-01-01T00:00:00Z",
            "mos": 10,
            "mts": "0.001",
            "fd": {"r": 0.05, "e": 1, "to": True},
            "t": [{"t": raw.outcomes.yes.position_id}, {"t": raw.outcomes.no.position_id}],
        }

    public._ctx = SimpleNamespace(clob=SimpleNamespace(get_json=compact))
    (market,) = await discover_markets(public, 2)
    assert request["version"] == ("v1", "v2")
    assert market.market_id == raw.id and market.onchain_event_id == raw.resolution.onchain_event_id
    assert market.clear_book_on_start and market.itode_enabled and market.taker_delay_ms == 3000
    assert (
        market.min_order_size == 10
        and market.tick_size == 0.001
        and market.game_start_at.year == 2027
    )
    public.get_event.assert_awaited_once_with(id="7")


async def test_non_evm_bridge_asset_family_and_status_cursor_fault():
    sol_asset = "So11111111111111111111111111111111111111112"
    addresses = {"svm": "7" * 44, "evm": "0x" + "22" * 20}
    requested = []

    def respond(request):
        requested.append(request.url.path)
        if request.url.path == "/supported-assets":
            result = {
                "supportedAssets": [
                    {
                        "chainId": "792703809",
                        "chainName": "Solana",
                        "minCheckoutUsd": 2,
                        "token": {"symbol": "SOL", "address": sol_asset, "decimals": 9},
                    }
                ]
            }
        elif request.url.path == "/quote":
            result = {"quoteId": "sol", "estInputUsd": "3.50", "estToTokenBaseUnit": "3400000"}
        elif request.url.path == "/deposit":
            assert json.loads(request.content) == {"address": DEPOSIT}
            result = {"address": addresses}
        else:
            result = {"transactions": [], "nextCursor": "loop"}
        return httpx.Response(200, json=result)

    client = PolymarketBridgeClient(bridge_profile(), transport=httpx.MockTransport(respond))
    kwargs = dict(
        from_chain_id="792703809", from_token_address=sol_asset, from_amount_base_unit="12345678"
    )
    assert (await client.deposit(**kwargs)).addresses == addresses
    assert requested == ["/supported-assets", "/quote", "/deposit"]
    with pytest.raises(ValueError, match="pagination"):
        await client.status(addresses["svm"])
    addresses["evm"] = SESSION
    with pytest.raises(ValueError, match="Unexpected"):
        await client.deposit(**kwargs)


async def test_shadow_automatically_labels_skips_and_updates_live_subscriptions(db, monkeypatch):
    client = PublicData()
    subscriptions = asyncio.Queue()
    closed = []

    class Handle:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            closed.append(self)

        async def __aiter__(self):
            await asyncio.Event().wait()
            yield

    async def subscribe(spec):
        await subscriptions.put(spec.asset_ids)
        return Handle()

    client.subscribe = subscribe
    decision_id = await db.insert_ai_decision(
        DecisionRecord(
            mode="shadow",
            question="Will A win?",
            market_price_yes=0.3,
            market_id="42",
            condition_id=CONDITION,
            recommended_action="SKIP",
        )
    )
    client.get_token_references = AsyncMock(
        return_value=(
            token_ref(CONDITION, 0, 0),
            token_ref(CONDITION, 1, 1),
        )
    )
    real_http = httpx.AsyncClient

    def raw(request):
        assert request.url.host == "data-api.polymarket.com"
        return httpx.Response(
            200,
            json={
                "data": [
                    {
                        "condition_id": CONDITION,
                        "status": "resolved",
                        "payouts": [0, 1_000_000],
                        "uma": {"state": "settled", "cycle": 2},
                    }
                ]
            },
        )

    monkeypatch.setattr(httpx, "AsyncClient", lambda: real_http(transport=httpx.MockTransport(raw)))
    adapter = PaperPolymarketAdapter(Settings(trading_mode="shadow"), db, public_client=client)
    await adapter.connect()
    try:
        async with asyncio.timeout(2):
            await adapter.discover_markets(1)
            assert await subscriptions.get() == (YES, NO)
            client.market = sdk_market("v2")
            (market,) = await adapter.discover_markets(1)
            assert await subscriptions.get() == (market.yes_token_id, market.no_token_id)
            while (await db.get_ai_decision(decision_id))["resolved_at"] is None:
                await asyncio.sleep(0.01)
            row = await db.get_ai_decision(decision_id)
            assert row["resolved_yes"] == 1 and row["uma_state"] == "settled"
            assert not await db.list_orders("shadow")
    finally:
        await adapter.close()
    assert len(closed) == 2 and adapter._labels is adapter._book_task is None


@pytest.mark.parametrize(
    "fault", ["disputed", "contradiction", "duplicate", "malformed", "misindexed", "fallback"]
)
async def test_labeler_quarantines_inconsistent_provisional_and_malformed_resolutions(db, fault):
    did = await db.insert_ai_decision(
        DecisionRecord(
            mode="live",
            question="Will A win?",
            market_id="42",
            condition_id=CONDITION,
            market_price_yes=0.8,
            recommended_action="SKIP",
        )
    )
    row = dict(
        condition_id=CONDITION, status="resolved", uma={"state": "settled"}, payouts=[0, 1_000_000]
    )
    raw = [row]
    no, yes = token_ref(CONDITION, 0, 0), token_ref(CONDITION, 1, 1)
    if fault == "disputed":
        row["uma"]["state"] = "disputed"
    elif fault == "contradiction":
        row["payouts"] = [1_000_000, 0]
    elif fault == "duplicate":
        raw.append(row | {"payouts": [1_000_000, 0]})
    elif fault == "malformed":
        row["payouts"] = [0, "NaN"]
    elif fault == "misindexed":
        yes = yes.model_copy(update={"outcome_index": 0})
    else:
        row.pop("payouts")
    transport = httpx.MockTransport(lambda r: httpx.Response(200, json={"data": raw}))
    async with httpx.AsyncClient(transport=transport) as http:
        client = SimpleNamespace(get_token_references=AsyncMock(return_value=(yes, no)))
        assert await label_decisions(db, client, http=http) == (1 if fault == "fallback" else 0)
    decision = await db.get_ai_decision(did)
    if fault == "fallback":
        assert decision["resolved_yes"] == decision["payout_ratio"] == 1
    else:
        assert (
            decision["resolved_at"] is decision["payout_ratio"] is decision["resolved_yes"] is None
        )


async def test_active_uma_blocks_new_orders_even_when_gamma_still_accepts_them(
    db, monkeypatch, region
):
    settings, wallet, venue = smart_profile(db, monkeypatch)
    public = PublicData()
    public.market = sdk_market("v2", resolutionStatus="active")
    adapter = LivePolymarketAdapter(settings, db, public_client=public, wallet_chain=wallet)
    await adapter.connect()
    try:
        (market,) = await adapter.discover_markets(1)
        await db.set_runtime_setting(
            f"uma:{market.condition_id}", {"state": "challenged", "cycle": 2}
        )
        assert await adapter.discover_markets(1) == []
        refreshed = await adapter.get_market(market.market_id)
        assert refreshed.uma_state == "challenged" and not refreshed.accepting_orders
        with pytest.raises(ValueError, match="unavailable"):
            await adapter.place_order(refreshed, "YES", "BUY", 5, 0.42, post_only=True)
        assert not venue.writes and not venue.submissions
    finally:
        await adapter.close()


async def test_local_revocation_cannot_be_reversed_by_an_old_registry_page(db, monkeypatch, region):
    settings, wallet, venue = smart_profile(db, monkeypatch, "session_key")
    owner = owner_client()
    await authorize_clob_session_key(owner, SESSION, db=db)
    venue.rpc.allowances[PUSD, EXCHANGES[ROUTE]] = MAX_UINT256
    adapter = LivePolymarketAdapter(
        settings, db, wallet_chain=wallet, public_client=PublicData(), owner_client=owner
    )
    await adapter.connect()
    try:
        assert adapter.risk_enabled
        with pytest.raises(PermissionError, match="still present"):
            await revoke_clob_session_key(owner, SESSION, db=db)
        adapter._checked_at = 0
        await adapter.reconcile()
        assert not adapter.risk_enabled and "eligibility_unverified" in adapter.issues
        (grant,) = await db.conn.execute_fetchall("SELECT registry_active FROM session_grants")
        assert not grant["registry_active"]
    finally:
        await adapter.close()
