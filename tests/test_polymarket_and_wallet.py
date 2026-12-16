"""Offline SDK contracts, execution fault injection and Polygon custody checks."""

import asyncio
import json
import os
from dataclasses import replace
from decimal import Decimal
from time import monotonic_ns, time, time_ns
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest
from polymarket import (
    AcceptedOrder,
    BalanceAllowance,
    CancelOrdersResponse,
    Market,
    OrderBook,
    RejectedOrder,
    SignedOrder,
)
from polymarket._internal.environment import PRODUCTION_CONFIG
from polymarket._internal.wallet import derive_safe_wallet_address
from polymarket.calls import MAX_UINT256
from polymarket.streams import MarketBookEvent, MarketPriceChangeEvent
from pydantic import SecretStr
from web3 import Web3
from web3.exceptions import TransactionNotFound

from polybot.config import Settings
from polybot.db import Database
from polybot.models import (
    ConnectionMode,
    FeeScheduleModel,
    OrderBookSnapshot,
    OrderRecord,
    PositionRecord,
    SettlementRoute,
    TradingMode,
    utc_now,
)
from polybot.notify.inbox import InboxService, WithdrawalClaimError, WithdrawalValidationError
from polybot.polymarket.book import (
    fee_usd,
    normalize_book,
    quantize_price,
    quantize_shares,
    quote_complementary_pair,
)
from polybot.polymarket.discovery import map_market
from polybot.polymarket.live import LivePolymarketAdapter
from polybot.polymarket.paper import PaperPolymarketAdapter
from polybot.polymarket.redemption import settle, settlement_call
from polybot.polymarket.streams import BookCache
from polybot.polymarket.wallet_chain import (
    ADAPTERS,
    CHAIN_ID,
    COLLATERAL_OFFRAMP,
    COLLATERAL_ONRAMP,
    CONTRACTS,
    CTF,
    EXCHANGES,
    NEG_RISK_ADAPTER,
    POSITION_MANAGER,
    PUSD,
    ROUTER,
    USDC,
    USDCE,
    WalletChain,
    create_keystore,
    ledger,
    load_wallet,
    raw_units,
    validate_destination,
)
from polybot.runtime_bridge import BotTrader, PolymarketEngineAdapter
from polybot.security import hash_password
from polybot.strategy.engine import BotEngine
from polybot.web.api import Runtime, TradeRefused

CONDITION = "0x" + "ab" * 32
YES, NO = str(2**170 + 2**45), str(2**171 + 2**46)
FEES = FeeScheduleModel(rate=0.05)


def sdk_book(
    asset=YES, *, asks=(("0.52", "7"), ("0.49", "4")), bids=(("0.34", "8"), ("0.45", "6")), **kwargs
):
    return OrderBook.model_validate(
        dict(
            market=CONDITION,
            asset_id=asset,
            timestamp=str(time_ns() // 1_000_000),
            tick_size="0.01",
            min_order_size="5",
            neg_risk=False,
            bids=[dict(price=p, size=q) for p, q in bids],
            asks=[dict(price=p, size=q) for p, q in asks],
        )
        | kwargs
    )


def test_normalize_sdk_reversed_book_and_round_caps():
    raw = sdk_book()
    book = normalize_book(raw)
    assert isinstance(book, OrderBookSnapshot)
    assert (book.best_bid, book.best_ask, book.tick_size, book.min_order_size) == (
        0.45,
        0.49,
        0.01,
        5,
    )
    assert book.server_timestamp_ms == int(raw.timestamp.timestamp() * 1000)
    assert abs(monotonic_ns() // 1_000_000 - book.received_monotonic_ms) < 1000
    assert quantize_price("0.4938", "0.0025", "BUY") == Decimal("0.4925")
    assert quantize_price("0.4938", "0.0025", "SELL") == Decimal("0.495")
    assert quantize_shares("5.0199", "5.01") == Decimal("5.01")
    with pytest.raises(ValueError, match="min_order_size"):
        quantize_shares("5.009", "5.005")
    assert fee_usd("10", "0.49", FEES) == Decimal("0.12495")
    assert fee_usd("10", "0.49", FEES, post_only=True) == 0


def test_sports_pair_is_a_loss_even_before_gas():
    books = [normalize_book(sdk_book(token, asks=(("0.49", "10"),))) for token in (YES, NO)]
    quote = quote_complementary_pair(*books, 10, FEES, FEES, 5000, 1500, 0)
    assert not quote.feasible
    assert quote.combined_cost_usd == 9.8
    assert quote.total_fee_usd == 0.2499
    assert quote.net_profit_usd == -0.0499


def sdk_market(version="v1", neg=False, **fields):
    structural = "0x" + ("02" if neg else "01") + "ba" * 17 + "00" * 14
    return Market.model_validate(
        dict(
            version=version,
            id="42",
            slug="winner",
            question="Will A win?",
            category="Sports",
            conditionId=CONDITION if version == "v1" else structural,
            negRisk=neg,
            active=True,
            closed=False,
            acceptingOrders=True,
            enableOrderBook=True,
            outcomes=["No", "Yes"],
            outcomePrices=["0.51", "0.49"],
            clobTokenIds=[NO, YES],
            positionIds=[str(int(structural, 16) + 1), str(int(structural, 16))],
            events=[{"id": "7", "title": "Match"}],
            liquidityNum="32000",
            volume24hr="2500",
            bestBid="0.45",
            bestAsk="0.49",
            spread="0.04",
            feesEnabled=True,
            orderMinSize="5",
            orderPriceMinTickSize="0.01",
            feeSchedule={"rate": "0.05", "exponent": 1, "takerOnly": True, "rebateRate": "0.2"},
        )
        | fields
    )


@pytest.mark.parametrize(
    "version,neg,route",
    [
        ("v1", False, SettlementRoute.V1_STANDARD),
        ("v1", True, SettlementRoute.V1_NEGRISK),
        ("v2", False, SettlementRoute.V2_EXCHANGE_V3),
        ("v2", True, SettlementRoute.V2_EXCHANGE_V3),
    ],
)
def test_market_selects_ids_by_label_and_version(version, neg, route):
    raw = sdk_market(version, neg)
    market = map_market(raw)
    assert market.settlement_route == route
    assert market.protocol_version == version
    assert (market.yes_price, market.no_price) == (0.49, 0.51)
    assert market.yes_token_id == (YES if version == "v1" else raw.outcomes.no.position_id)
    assert market.no_token_id == (NO if version == "v1" else raw.outcomes.yes.position_id)
    assert market.fee_schedule.rate == 0.05
    assert market.event_id == "7" and market.event_title == "Match"
    assert (market.volume_24h_usd, market.liquidity_usd) == (2500, 32000)


@pytest.mark.parametrize(
    "fields",
    [
        {"version": None},
        {"version": "v2", "positionIds": []},
        {"version": "v2", "positionIds": ["1", "2"]},
        {"version": "v2", "conditionId": "0x" + "01" * 32},
        {"clobTokenIds": [YES, YES]},
        {"clobTokenIds": []},
        {"clobTokenIds": ["1", "2"]},
        {"feeSchedule": None},
        {"feesEnabled": None},
        {"outcomes": ["Yes", "Yes"]},
        {"orderPriceMinTickSize": "0.03"},
    ],
)
def test_unverifiable_market_is_skipped(fields):
    with pytest.raises(ValueError):
        map_market(sdk_market(**fields))


def test_neg_risk_placeholders_are_not_executable():
    for group in ("Other", "Placeholder 8", "Candidate B"):
        market = map_market(sdk_market(neg=True, groupItemTitle=group))
        assert market.is_augmented_placeholder and not market.accepting_orders


def test_pair_requires_fresh_synchronized_complements_depth_and_margin():
    a, b = [normalize_book(sdk_book(token, asks=(("0.46", "8"),))) for token in (YES, NO)]

    def quote(a, b, qty=6, gas=0):
        return quote_complementary_pair(
            a, b, qty, FEES, FEES, 5000, 300, gas, market=map_market(sdk_market())
        )

    assert quote(a, b).feasible
    assert not quote(a, b, gas="0.30").feasible
    assert not quote(a, b, qty=9).feasible
    assert not quote(b, a).feasible
    assert not quote(a, a).feasible
    assert not quote(a, b.model_copy(update={"tick_size": 0.001})).feasible
    b.received_monotonic_ms -= 500
    assert quote(a, b).reject_reason == "book_skew"
    b.received_monotonic_ms -= 5000
    assert quote(a, b).reject_reason == "stale_book"


@pytest.fixture
def settings(tmp_path):
    return Settings(
        _env_file=None,
        data_dir=str(tmp_path),
        trading_mode="paper",
        polymarket_private_key=None,
        polymarket_funder_address="",
        wallet_keystore_path="",
    )


@pytest.fixture
async def db(settings):
    async with Database(settings.db_path) as database:
        yield database


class PublicData:
    def __init__(self):
        self.books = {YES: sdk_book(), NO: sdk_book(NO)}
        self.requests = []
        self.market = sdk_market()

    async def get_order_book(self, *, asset_id):
        self.requests.append(asset_id)
        return self.books[asset_id]

    async def get_market(self, *, id):
        assert id == "42"
        return self.market

    async def get_event(self, *, id):
        assert id == "7"
        return SimpleNamespace(
            trading=SimpleNamespace(neg_risk_augmented=getattr(self, "augmented", False))
        )

    def list_markets(self, **kwargs):
        return pages([sdk_market(feeSchedule=None)], [self.market])


async def pages(*items):
    for page in items:
        yield SimpleNamespace(items=page, limit_reached=False)


async def test_stream_cache_applies_sequenced_updates_and_refetches_after_gap_or_staleness():
    public = PublicData()
    cache = BookCache(public, max_age_ms=5000)
    book_data = sdk_book().model_dump() | {"market": CONDITION, "epoch": "a", "seq": 7}
    event = MarketBookEvent(type="book", payload=book_data)
    cache.update(event)
    assert (await cache.get_order_book(YES)).best_ask == 0.49

    def change(seq, size="0"):
        return MarketPriceChangeEvent(
            type="price_change",
            payload={
                "market": CONDITION,
                "timestamp": str(time_ns() // 1_000_000),
                "price_changes": [
                    dict(asset_id=YES, price="0.49", size=size, side="SELL", epoch="a", seq=seq)
                ],
            },
        )

    cache.update(change(8))
    assert (await cache.get_order_book(YES)).best_ask == 0.52
    assert not public.requests
    cache.update(change(10))
    assert (await cache.get_order_book(YES)).best_ask == 0.49
    cache.update(MarketBookEvent(type="book", payload=book_data | {"timestamp": "1700000000000"}))
    await cache.get_order_book(YES)
    cache.update(event)
    cache.disconnect()
    await cache.get_order_book(YES)
    assert public.requests == [YES, YES, YES]


async def test_paper_walk_books_reject_fok_and_conserve_cash(settings, db):
    public = PublicData()
    paper = PaperPolymarketAdapter(settings, db, public_client=public)
    await paper.connect()
    (market,) = await paper.discover_markets(1)
    miss = await paper.place_order(market, "YES", "BUY", 10, 0.51)
    assert miss.status == "rejected" and miss.filled_size == 0
    assert not await db.list_positions("paper")
    order = await paper.place_order(market, "YES", "BUY", 10.009, 0.529, client_intent_id="exact")
    assert order.status == "filled" and order.filled_size == 10
    assert order.fee_usd == pytest.approx(0.12486)
    assert order.reserved_usd == 0
    position = await db.get_position(order.position_id)
    assert position["avg_entry_price"] == 0.508
    assert position["cost_basis_usd"] == pytest.approx(5.20486)
    again = await paper.place_order(market, "YES", "BUY", 10.009, 0.529, client_intent_id="exact")
    assert again.id == order.id
    sell = await paper.place_order(market, "YES", "SELL", 5, "0.441", position_id=order.position_id)
    assert sell.filled_size == 5
    remaining = await db.get_position(order.position_id)
    assert remaining["shares"] == 5
    assert remaining["realized_pnl_usd"] == pytest.approx(-0.414305)
    assert (await paper.get_balances()).pusd == pytest.approx(996.983265)
    assert not await db.list_orders("live")
    assert (await db.get_account("live"))["cash_usd"] == 0
    await paper.close()


async def test_paper_resting_order_reserves_cash_then_fills_as_maker(settings, db):
    public = PublicData()
    paper = PaperPolymarketAdapter(settings, db, public_client=public)
    market = map_market(sdk_market())
    settings.max_category_exposure_pct = settings.max_total_exposure_pct = 1.0
    settings.max_factor_exposure_pct = 1.0
    await db.update_account_balances("paper", cash_usd=5)
    crossing = await paper.place_order(market, "YES", "BUY", 5, "0.49", post_only=True)
    assert crossing.status == "rejected"
    orders = await asyncio.gather(
        *(paper.place_order(market, "YES", "BUY", 10, "0.47", post_only=True) for _ in range(2))
    )
    (resting,) = [o for o in orders if o.status == "open"]
    assert resting.reserved_usd == 4.7
    assert len([o for o in orders if o.status == "rejected"]) == 1
    public.books[YES] = sdk_book(asks=(("0.46", "10"),))
    await paper.reconcile()
    await paper.reconcile()
    (filled,) = await db.list_orders("paper", statuses=["filled"])
    assert filled["fee_usd"] == filled["reserved_usd"] == 0
    assert (await db.get_account("paper"))["cash_usd"] == pytest.approx(0.30)
    assert not await paper.cancel_order(resting.id)
    assert len(await db.list_positions("paper")) == 1
    await paper.close()


async def test_per_outcome_cap_counts_unfilled_buy_commitments(settings, db):
    public, market = paired_public(sdk_market())
    paper = PaperPolymarketAdapter(settings, db, public_client=public)
    settings.max_position_usd = 5
    first = await paper.place_order(market, "YES", "BUY", 10, 0.44, post_only=True)
    another = await paper.place_order(market, "YES", "BUY", 5, 0.44, post_only=True)
    opposite = await paper.place_order(market, "NO", "BUY", 5, 0.44, post_only=True)
    assert first.status == opposite.status == "open"
    assert another.status == "rejected" and another.reason == "max_position_usd"
    await paper.close()


async def test_pending_buys_reserve_exposure_and_a_pair_must_fit_as_one_intent(settings, db):
    public, market = paired_public(sdk_market())
    paper = PaperPolymarketAdapter(settings, db, public_client=public)
    settings.max_event_exposure_usd = 10
    first = await paper.place_order(market, "YES", "BUY", 10, 0.44, post_only=True)
    assert await db.get_event_exposure_usd("paper", "7") == 4.4
    assert await db.get_category_exposure_usd("paper", "Sports") == 4.4
    assert await db.get_total_exposure_usd("live") == 0
    pair = await paper.execute_pair(market, 10, gas_reserve_usd="0.01")
    assert all(o.status == "rejected" and o.reason == "max_event_exposure_usd" for o in pair)
    assert not await db.list_positions("paper")
    await paper.cancel_order(first.id)
    assert await db.get_total_exposure_usd("paper") == 0
    await db.block_market(market.market_id, "paper", blocked_until="2999-01-01", reason="manual")
    blocked = await paper.place_order(market, "YES", "BUY", 10, 0.46)
    assert blocked.reason == "market_blocked"
    await paper.close()


async def test_guardian_restarts_paused_and_exits_through_multiple_bid_levels(settings, db):
    public = PublicData()
    paper = PaperPolymarketAdapter(settings, db, public_client=public)
    market = map_market(sdk_market())
    entry = await paper.place_order(market, "YES", "BUY", 10, 0.52)
    await paper.close()
    await db.set_engine_state("paused")
    public.books[YES] = sdk_book(
        bids=(("0.66", "8"), ("0.67", "2")), asks=(("0.68", "20"),)
    )
    bridge = PolymarketEngineAdapter(
        PaperPolymarketAdapter(settings, db, public_client=public), settings=settings, db=db
    )
    await bridge.connect()
    engine = BotEngine(settings=settings, db=db, adapter=bridge, llm_router=None, researcher=None)
    result = await engine.run_guardian_once()
    assert result["exits_executed"] == 1
    assert (await db.get_position(entry.position_id))["status"] == "closed"
    sell, _buy = await db.list_orders("paper")
    assert sell["price"] == 0.66 and sell["fee_usd"] == pytest.approx(0.11187)
    assert (await db.get_account("paper"))["cash_usd"] == pytest.approx(1001.30327)
    await bridge.close()


async def test_stopped_paper_restart_finishes_interrupted_cancellations(settings, db):
    public = PublicData()
    paper = PaperPolymarketAdapter(settings, db, public_client=public)
    await paper.place_order(map_market(public.market), "YES", "BUY", 10, 0.47, post_only=True)
    await db.set_engine_state("stopped")
    restarted = PaperPolymarketAdapter(settings, db, public_client=public)
    await restarted.connect()
    (row,) = await db.list_orders("paper")
    assert row["status"] == "cancelled" and row["reserved_usd"] == 0
    assert not await db.list_positions("paper")
    await restarted.close()
    await paper.close()


HOLDER = "0x1111111111111111111111111111111111111111"
DEST = "0xBBbbCA6A901c926F240b89EacB641d8Aec7AEafD"


def test_keystore_encrypted_exclusive_permissions_and_no_regeneration(settings, monkeypatch):
    settings.data_dir += "/custody"
    settings.auto_create_wallet = True
    monkeypatch.setenv("WALLET_PASSWORD", "keystore passphrase")
    with pytest.raises(FileNotFoundError):
        load_wallet(settings)
    assert not settings.keystore_path.exists()
    old = os.umask(0o022)
    try:
        address = create_keystore(settings)
        assert os.umask(0o022) == 0o022
    finally:
        os.umask(old)
    assert settings.data_path.stat().st_mode & 0o777 == 0o700
    path = settings.keystore_path
    assert path.stat().st_mode & 0o777 == 0o600
    data = path.read_text()
    assert json.loads(data)["crypto"]["ciphertext"]
    with pytest.raises(FileExistsError):
        create_keystore(settings)
    password = settings.data_path / "pass"
    password.write_text("keystore passphrase\n")
    password.chmod(0o600)
    settings.wallet_password_file = str(password)
    monkeypatch.delenv("WALLET_PASSWORD")
    assert load_wallet(settings).address == address
    password.write_text("wrong secret")
    with pytest.raises(ValueError, match="unlock") as exc:
        load_wallet(settings)
    assert "wrong secret" not in str(exc.value)
    assert path.read_text() == data
    path.chmod(0o644)
    with pytest.raises(PermissionError):
        load_wallet(settings)
    path.chmod(0o600)
    path.write_text("corrupt")
    with pytest.raises(ValueError):
        load_wallet(settings)
    assert path.read_text() == "corrupt"
    path.unlink()
    path.symlink_to(password)
    with pytest.raises(OSError):
        create_keystore(settings)
    with pytest.raises(OSError):
        load_wallet(settings)


@pytest.mark.parametrize(
    "destination",
    [HOLDER, "0x" + "0" * 40, CTF, PUSD, USDC, USDCE, COLLATERAL_ONRAMP, "0xdead", DEST.lower()],
)
def test_invalid_withdrawal_destination_rejected(destination):
    with pytest.raises(ValueError):
        validate_destination(destination, HOLDER)


@pytest.mark.parametrize("amount", ["1.0000001", "0", "-2", "NaN", "Infinity"])
def test_invalid_amount_rejected(amount):
    with pytest.raises(ValueError):
        raw_units(amount)


async def test_paper_withdrawal_is_mode_scoped_validated_and_claimed_once(settings, db):
    paper = PaperPolymarketAdapter(settings, db, public_client=PublicData())
    review = await paper.request_withdrawal("12.000001", DEST, actor="dashboard")
    assert review.amount_raw == "12000001" and review.token_address == PUSD
    assert (await db.get_account("paper"))["cash_usd"] == 1000
    assert not await db.claim_pending_withdrawal(review.id, "live")
    assert sum(await asyncio.gather(*(paper.confirm_withdrawal(review.id) for _ in range(8)))) == 1
    assert (await db.get_withdrawal(review.id))["status"] == "confirmed"
    account = await db.get_account("paper")
    assert account["cash_usd"] == 987.999999
    assert account["total_withdrawn_usd"] == 12.000001
    assert account["net_flows_usd"] == -12.000001
    assert not await db.list_withdrawals("live")


@pytest.fixture(scope="module")
def verifier():
    return SecretStr(hash_password("fresh password"))


@pytest.fixture
def live_settings(settings, verifier):
    # These fixtures isolate the exchange and wallet with no shadow history.
    settings.enforce_shadow_promotion_gate = False
    settings.trading_mode = TradingMode.LIVE
    settings.connection_mode = ConnectionMode.ALLOWLISTED_EOA
    settings.polymarket_funder_address = HOLDER
    settings.polymarket_verified_eoa = HOLDER
    settings.dashboard_password_hash = verifier
    return settings


class InertAccount:
    """Records the unsigned envelope. Returned bytes cannot be sent on a chain."""

    address = HOLDER
    key = b"deliberately not a key"

    def __init__(self):
        self.envelopes = []

    def sign_transaction(self, tx):
        self.envelopes.append(tx)
        data = b"not-a-transaction:" + str(tx["nonce"]).encode()
        return SimpleNamespace(raw_transaction=data, hash=Web3.keccak(data))


def topic(address):
    return bytes.fromhex(address[2:]).rjust(32, b"\x00")


def transfer(token, source, recipient, units):
    return dict(
        address=token,
        topics=[
            Web3.keccak(text="Transfer(address,address,uint256)"),
            topic(source),
            topic(recipient),
        ],
        data=units.to_bytes(32, "big"),
    )


class Polygon:
    def __init__(self, account, db):
        self.account, self.db = account, db
        self.eth = self
        self.chain = CHAIN_ID
        self.head_time = int(time())
        self.nonce = 3
        self.pending = 3
        self.base_fee = 20 * 10**9
        self.gas = 60000
        self.pol = 5 * 10**18
        self.allowances = {}
        self.operators = set()
        self.balances = {PUSD: 100_000_000, USDCE: 7_500_000, USDC: 9_000_000}
        self.sent = []
        self.receipts = {}
        self.crash = ""
        self.success = True
        self.finalized = 20
        self.calls = []

    @property
    async def chain_id(self):
        return self.chain

    @property
    async def max_priority_fee(self):
        return 25 * 10**9

    async def get_block(self, tag):
        number = self.finalized if tag == "finalized" else (20 if tag == "latest" else tag)
        return dict(
            number=number,
            timestamp=self.head_time,
            baseFeePerGas=self.base_fee,
            hash=Web3.keccak(text=str(number)),
        )

    async def get_balance(self, address, *args, **kwargs):
        return self.pol

    async def get_code(self, address, *args, **kwargs):
        return b"contract" if address in CONTRACTS else b""

    async def get_transaction_count(self, address, block_identifier):
        return self.pending if block_identifier == "pending" else self.nonce

    async def get_transaction_receipt(self, tx_hash):
        if tx_hash not in self.receipts:
            raise TransactionNotFound("missing")
        return self.receipts[tx_hash]

    async def estimate_gas(self, tx):
        return self.gas

    async def call(self, tx, *args, **kwargs):
        self.calls.append(tx)
        data = bytes.fromhex(tx["data"][2:])
        token = tx["to"]
        if data[:4] == Web3.keccak(text="balanceOf(address)")[:4]:
            value = self.balances[token]
        elif data[:4] == Web3.keccak(text="allowance(address,address)")[:4]:
            value = self.allowances.get((token, Web3.to_checksum_address(data[-20:])), 0)
        elif data[:4] == Web3.keccak(text="isApprovedForAll(address,address)")[:4]:
            value = int((token, Web3.to_checksum_address(data[-20:])) in self.operators)
        elif data[:4] == Web3.keccak(text="balanceOf(address,uint256)")[:4]:
            value = self.balances.get((token, int.from_bytes(data[-32:], "big")), 0)
        elif data[:4] == Web3.keccak(text="payoutDenominator(bytes32)")[:4]:
            value = 2
        elif data[:4] == Web3.keccak(text="payoutNumerators(bytes32,uint256)")[:4]:
            value = 1
        elif data[:4] == Web3.keccak(text="getPayout(uint256,uint256)")[:4]:
            value = (
                int.from_bytes(data[-32:], "big")
                if int.from_bytes(data[4:36], "big") % 2 == 0
                else 0
            )
        else:
            value = 1
        return value.to_bytes(32, "big")

    async def send_raw_transaction(self, raw):
        tx_hash = Web3.to_hex(Web3.keccak(raw))
        (row,) = await self.db.conn.execute_fetchall(
            "SELECT * FROM chain_tx_journal WHERE tx_hash=?", (tx_hash,)
        )
        assert row["status"] in ("signed", "submitted")
        assert row["nonce"] == self.nonce
        assert row["raw_signed_hex"] == Web3.to_hex(raw)
        assert row["chain_id"] == 137 and row["signer_address"].lower() == HOLDER.lower()
        assert row["mode"] == "live"
        tx = self.account.envelopes[-1]
        assert tx["chainId"] == 137 and tx["nonce"] == self.nonce
        assert any(c["data"] == tx["data"] for c in self.calls)
        self.sent.append(raw)
        if self.crash == "before":
            raise TimeoutError("before acceptance")
        self.nonce += 1
        self.pending = self.nonce
        logs = self.apply(tx) if self.success else []
        self.receipts[tx_hash] = dict(
            status=int(self.success),
            transactionHash=Web3.keccak(raw),
            blockHash=Web3.keccak(text="18"),
            blockNumber=18,
            logs=logs,
            to=tx["to"],
            **{"from": HOLDER},
        )
        if self.crash == "after":
            raise TimeoutError("lost reply")
        return Web3.keccak(raw)

    def apply(self, tx):
        data = bytes.fromhex(tx["data"][2:])
        if tx["to"] in ADAPTERS.values():
            market = self.settling
            tokens = [int(market.yes_token_id), int(market.no_token_id)]
            book = ledger(market.settlement_route)
            if data[:4] == Web3.keccak(text="redeem(bytes31,uint256,uint256)")[:4]:
                idx = int.from_bytes(data[-64:-32], "big")
                amount = int.from_bytes(data[-32:], "big")
                if not getattr(self, "skip_burn", False):
                    self.balances[book, tokens[idx]] -= amount
                proceeds = 0 if idx else amount
            elif (
                data[:4]
                == Web3.keccak(text="redeemPositions(address,bytes32,bytes32,uint256[])")[:4]
            ):
                proceeds = sum(self.balances[book, t] // 2 for t in tokens)
                for t in tokens:
                    self.balances[book, t] = 0
            else:
                end = 68 if tx["to"] == ROUTER else 164
                proceeds = int.from_bytes(data[end - 32 : end], "big")
                for t in tokens:
                    self.balances[book, t] -= proceeds
            self.balances[PUSD] += proceeds
            return [transfer(PUSD, tx["to"], HOLDER, proceeds)] if proceeds else []
        other = Web3.to_checksum_address(data[16:36])
        units = int.from_bytes(data[-32:], "big")
        if data[:4] == Web3.keccak(text="transfer(address,uint256)")[:4]:
            self.balances[tx["to"]] -= units
            return [transfer(tx["to"], HOLDER, other, units)]
        if data[:4] == Web3.keccak(text="approve(address,uint256)")[:4]:
            self.allowances[tx["to"], other] = units
            return []
        if data[:4] == Web3.keccak(text="setApprovalForAll(address,bool)")[:4]:
            if units:
                self.operators.add((tx["to"], other))
            else:
                self.operators.discard((tx["to"], other))
            return []
        if tx["to"] in (COLLATERAL_ONRAMP, COLLATERAL_OFFRAMP):
            assert other == USDCE and Web3.to_checksum_address(data[48:68]) == HOLDER
            source, target = (USDCE, PUSD) if tx["to"] == COLLATERAL_ONRAMP else (PUSD, USDCE)
            self.balances[source] -= units
            self.balances[target] += units
            return [transfer(target, tx["to"], HOLDER, units)]
        raise AssertionError("unexpected calldata")


@pytest.fixture
async def chain(live_settings, db):
    await db.update_account_balances("live", cash_usd=100)
    account = InertAccount()
    rpc = Polygon(account, db)
    return WalletChain(live_settings, db, account, providers=[rpc]), rpc


async def test_polygon_checked_rpc_and_separate_assets(chain, db, live_settings):
    wallet, rpc = chain
    wrong = Polygon(rpc.account, db)
    wrong.chain = 1
    stale = Polygon(rpc.account, db)
    stale.head_time -= 600
    checked = WalletChain(live_settings, db, rpc.account, providers=[wrong, stale, rpc])
    snap = await checked.get_balances()
    assert (snap.pusd, snap.usdce, snap.usdc_native, snap.pol) == (100, 7.5, 9, 5)
    assert not wrong.calls and not stale.calls
    assert all(Web3.is_checksum_address(a) for a in CONTRACTS)
    rpc.chain = 1
    with pytest.raises(RuntimeError, match="Polygon"):
        await wallet.get_balances()


async def test_live_withdrawal_reauth_and_concurrent_claim(chain, db):
    wallet, rpc = chain
    request = await wallet.request_withdrawal("23.18", DEST, actor="dashboard")
    with pytest.raises(PermissionError):
        await wallet.confirm_withdrawal(request.id, password="wrong")
    assert (await db.get_withdrawal(request.id))["status"] == "pending"
    results = await asyncio.gather(
        *(wallet.confirm_withdrawal(request.id, password="fresh password") for _ in range(2))
    )
    assert results.count(True) == 1
    row = await db.get_withdrawal(request.id)
    assert row["status"] == "confirmed" and row["nonce"] == 3 and row["tx_hash"]
    assert len(rpc.sent) == 1 and rpc.balances[PUSD] == 76_820_000
    assert (await db.get_account("live"))["total_withdrawn_usd"] == 23.18
    assert (await db.get_account("paper"))["cash_usd"] == 1000


@pytest.mark.parametrize("where", ["before", "after"])
async def test_restart_replays_only_identical_bytes_or_observes_receipt(
    chain, db, live_settings, where
):
    wallet, rpc = chain
    rpc.crash = where
    review = await wallet.request_withdrawal("3", DEST, actor="dashboard", token_symbol="USDC.e")
    with pytest.raises(RuntimeError, match="pending"):
        await wallet.confirm_withdrawal(review.id, password="fresh password")
    assert (await db.get_withdrawal(review.id))["status"] in ("sending", "sent")
    rpc.crash = ""
    recovered = WalletChain(live_settings, db, rpc.account, providers=[rpc])
    await recovered.reconcile_pending()
    await recovered.reconcile_pending()
    assert len(rpc.account.envelopes) == 1
    assert len(set(rpc.sent)) == 1
    assert len(rpc.sent) == (2 if where == "before" else 1)
    assert rpc.balances[USDCE] == 4_500_000
    assert (await db.get_account("live"))["cash_usd"] == 100
    assert (await db.get_withdrawal(review.id))["status"] == "confirmed"
    assert not await recovered.confirm_withdrawal(review.id, password="fresh password")


@pytest.mark.parametrize(
    ("attr", "value"),
    [("pending", 4), ("pol", 5 * 10**17), ("gas", 9_000_000), ("base_fee", 150 * 10**9)],
)
async def test_gas_and_unknown_nonce_conflict_block_before_signing(chain, attr, value):
    wallet, rpc = chain
    setattr(rpc, attr, value)
    review = await wallet.request_withdrawal("1", DEST, actor="dashboard")
    with pytest.raises(RuntimeError):
        await wallet.confirm_withdrawal(review.id, password="fresh password")
    assert not rpc.account.envelopes and not rpc.sent


async def test_only_usdce_can_wrap_and_exact_approvals_are_serialized(chain, db):
    wallet, rpc = chain
    with pytest.raises(ValueError):
        await wallet.wrap_collateral(1, token_symbol="USDC", request_id="wrong")
    assert not rpc.sent
    rpc.allowances[USDCE, COLLATERAL_ONRAMP] = 123
    await wallet.wrap_collateral("4.35", request_id="wrap")
    assert rpc.balances[USDCE] == 3_150_000 and rpc.balances[PUSD] == 104_350_000
    assert rpc.balances[USDC] == 9_000_000
    assert rpc.allowances[USDCE, COLLATERAL_ONRAMP] == 4_350_000
    assert [int(tx["data"][-64:], 16) for tx in rpc.account.envelopes] == [0, 4_350_000, 4_350_000]
    await wallet.unwrap_collateral(1, request_id="out")
    assert rpc.balances[USDCE] == 4_150_000 and rpc.balances[PUSD] == 103_350_000
    assert rpc.allowances[PUSD, COLLATERAL_OFFRAMP] == 1_000_000
    with pytest.raises(RuntimeError, match="Duplicate"):
        await wallet.wrap_collateral("4.35", request_id="wrap")
    assert len(rpc.sent) == 5
    assert await db.get_highest_journal_nonce(137, HOLDER) == 7


async def test_erc20_approval_default_denied_and_operator_grants_explicit_and_revocable(chain):
    wallet, rpc = chain
    route = SettlementRoute.V2_EXCHANGE_V3
    with pytest.raises(PermissionError):
        await wallet.ensure_trading_approval(route, "BUY", "4.9000001")
    assert not rpc.sent
    await wallet.ensure_trading_approval(route, "BUY", "4.9000001", allow_approvals=True)
    assert rpc.allowances == {(PUSD, EXCHANGES[route]): MAX_UINT256}
    with pytest.raises(PermissionError):
        await wallet.ensure_trading_approval(route, "SELL", 0, allow_approvals=True)
    await wallet.ensure_trading_approval(route, "SELL", 0, allow_operator_approvals=True)
    assert rpc.operators == {(POSITION_MANAGER, EXCHANGES[route])}
    await wallet.revoke_operator(route)
    assert not rpc.operators


async def test_reverted_and_missing_event_receipts_never_confirm(chain, db):
    wallet, rpc = chain
    rpc.success = False
    first = await wallet.request_withdrawal("1", DEST, actor="dashboard")
    with pytest.raises(RuntimeError, match="reverted"):
        await wallet.confirm_withdrawal(first.id, password="fresh password")
    assert (await db.get_withdrawal(first.id))["status"] == "failed"
    rpc.success = True
    rpc.apply = lambda tx: []
    second = await wallet.request_withdrawal("1", DEST, actor="dashboard")
    with pytest.raises(RuntimeError, match="review"):
        await wallet.confirm_withdrawal(second.id, password="fresh password")
    assert (await db.get_withdrawal(second.id))["status"] == "sent"
    assert (await db.get_account("live"))["total_withdrawn_usd"] == 0
    with pytest.raises(RuntimeError, match="review"):
        await wallet.reconcile_pending()
    assert len(rpc.sent) == 2


async def test_proxy_never_falls_back_to_signer(live_settings, db):
    safe = derive_safe_wallet_address(HOLDER, PRODUCTION_CONFIG.wallet_derivation)
    live_settings.polymarket_funder_address = safe
    live_settings.connection_mode = ConnectionMode.LEGACY_SMART_WALLET
    live_settings.polymarket_wallet_type = "gnosis_safe"
    account = InertAccount()
    rpc = Polygon(account, db)
    wallet = WalletChain(live_settings, db, account, providers=[rpc])
    assert (await wallet.get_balances()).wallet_address == safe
    with pytest.raises(PermissionError, match="Manual holder"):
        await wallet.wrap_collateral(1, request_id="wrap")
    with pytest.raises(PermissionError, match="Manual holder"):
        await wallet.request_withdrawal(1, HOLDER, actor="dashboard")
    assert not rpc.sent


def paired_public(raw):
    public = PublicData()
    public.market = raw
    market = map_market(raw)
    public.books = {
        token: sdk_book(
            token, asks=(("0.46", "20"),), market=market.condition_id, neg_risk=market.neg_risk
        )
        for token in (market.yes_token_id, market.no_token_id)
    }
    return public, market


@pytest.mark.parametrize("version,neg", [("v1", False), ("v1", True), ("v2", False), ("v2", True)])
async def test_paper_pair_merge_and_final_split_redemption_once(settings, db, version, neg):
    public, market = paired_public(sdk_market(version, neg))
    paper = PaperPolymarketAdapter(settings, db, public_client=public)
    yes, no = await paper.execute_pair(market, 10, gas_reserve_usd=0.1, pair_id="pair")
    assert all(
        o.status == "filled"
        and o.protocol_version == version
        and o.settlement_route == market.settlement_route
        for o in (yes, no)
    )
    positions = await db.list_positions("paper")
    assert len(positions) == 2 and all(
        p["strategy"] == "arb"
        and p["pair_id"] == "pair"
        and p["protocol_version"] == version
        and p["settlement_route"] == market.settlement_route
        for p in positions
    )
    after_entries = (await db.get_account("paper"))["cash_usd"]
    assert await paper.merge_positions(market, 6, pair_id="pair") == 6
    assert [p["shares"] for p in await db.list_positions("paper")] == [4, 4]
    with pytest.raises(ValueError, match="final"):
        await paper.redeem_positions(
            market.model_copy(update={"resolution_status": "disputed", "closed": True})
        )
    resolved = market.model_copy(
        update={"resolution_status": "resolved", "closed": True, "yes_price": 0.5, "no_price": 0.5}
    )
    assert await paper.redeem_positions(resolved) == 4
    assert await paper.redeem_positions(resolved) == 0
    assert not await db.list_positions("paper", status="open")
    assert (await db.get_account("paper"))["cash_usd"] == pytest.approx(after_entries + 10)


@pytest.mark.parametrize("version,neg", [("v1", False), ("v1", True), ("v2", False), ("v2", True)])
def test_settlement_uses_sdk_calldata_for_the_correct_adapter(version, neg):
    market = map_market(sdk_market(version, neg))
    call = settlement_call(market, "merge", 7_000_000)
    assert call.to == ADAPTERS[market.settlement_route] and call.value == 0
    sig = (
        "merge(bytes31,uint256)"
        if version == "v2"
        else "mergePositions(address,bytes32,bytes32,uint256[],uint256)"
    )
    assert bytes.fromhex(call.data[2:10]) == Web3.keccak(text=sig)[:4]
    redeem = settlement_call(market, "redeem", 7_000_000, outcome="NO")
    if version == "v2":
        assert redeem.to == ROUTER
        assert int(redeem.data[-128:-64], 16) == 1 and int(redeem.data[-64:], 16) == 7_000_000
        market.condition_id = market.condition_id[:-2] + "01"
        with pytest.raises(ValueError):
            settlement_call(market, "redeem", 1, outcome="YES")
    else:
        assert redeem.to != CTF and PUSD[2:].lower() in redeem.data
        assert [int(redeem.data[-128:-64], 16), int(redeem.data[-64:], 16)] == [1, 2]


async def test_missing_or_duplicate_merge_does_not_credit_more_cash(settings, db):
    public, market = paired_public(sdk_market())
    paper = PaperPolymarketAdapter(settings, db, public_client=public)
    await paper.execute_pair(market, 6, gas_reserve_usd=0.01)
    assert (
        sum(await asyncio.gather(paper.merge_positions(market), paper.merge_positions(market))) == 6
    )
    assert all(p["status"] == "merged" for p in await db.list_positions("paper"))


class Venue:
    """Read pages overlap as they can during exchange settlement."""

    mode = "live"
    wallet = HOLDER
    signer = HOLDER
    wallet_type = "EOA"
    closed_only = False

    def __init__(self, db, rpc):
        self.db, self.rpc = db, rpc
        self.orders = {}
        self.trades = []
        self.positions = {}
        self.condition = CONDITION
        self.balance_types = []
        self.submissions = []
        self.cancellations = []
        self.calls = []
        self.posts = []
        self.fail_cancel = set()
        self.on_post = "open"
        self.closed = False
        self.pages_read = 0
        self.salt = 0

    async def factory(self, *, private_key, wallet):
        assert private_key == Web3.to_hex(InertAccount.key)
        self.calls.append(wallet)
        return self

    async def close(self):
        self.closed = True

    async def get_closed_only_mode(self):
        return self.closed_only

    async def get_balance_allowance(self, *, asset_type, asset_id=None):
        self.balance_types.append((asset_type, asset_id))
        if asset_type == "COLLATERAL":
            return BalanceAllowance(
                balance=self.rpc.balances[PUSD],
                allowances={s: v for (token, s), v in self.rpc.allowances.items() if token == PUSD},
            )
        return BalanceAllowance(balance=int(self.positions[asset_id] * 1_000_000), allowances={})

    def list_open_orders(self):
        self.pages_read += 1
        return pages([], list(self.orders.values()))

    def list_account_trades(self):
        return pages(list(self.trades), list(self.trades))

    def list_positions(self, *, user, full_history, include_archived):
        assert user == self.wallet
        return pages(
            [],
            [
                SimpleNamespace(
                    wallet=user, asset_id=k, current_size=v, condition_id=self.condition
                )
                for k, v in self.positions.items()
                if v
            ],
        )

    async def cancel_orders(self, *, order_ids):
        self.cancellations.extend(order_ids)
        canceled = [o for o in order_ids if o in self.orders and o not in self.fail_cancel]
        for order in canceled:
            del self.orders[order]
        return CancelOrdersResponse(
            canceled=canceled, not_canceled={o: "delayed" for o in order_ids if o not in canceled}
        )

    def envelope(self, asset_id, side, price, qty, order_type, post_only):
        self.salt += 1
        money, shares = int(price * qty * 1_000_000), int(qty * 1_000_000)
        zero = "0x" + "00" * 32
        return SignedOrder(
            builder=zero,
            expiration=0,
            maker=HOLDER,
            signer=HOLDER,
            metadata=zero,
            maker_amount=money if side == "BUY" else shares,
            taker_amount=shares if side == "BUY" else money,
            order_type=order_type,
            salt=self.salt,
            side=side,
            signature="inert",
            signature_type=0,
            timestamp=1234,
            token_id=asset_id,
            post_only=post_only,
        )

    async def create_limit_order(self, *, asset_id, side, price, size, post_only):
        return self.envelope(asset_id, side, price, size, "GTC", post_only)

    async def create_market_order(
        self,
        *,
        asset_id,
        side,
        order_type,
        amount=None,
        max_price=None,
        max_spend=None,
        shares=None,
        min_price=None,
    ):
        assert order_type == "FOK"
        if side == "BUY":
            assert max_price and amount and max_spend >= amount and not shares
            return self.envelope(asset_id, side, max_price, amount / max_price, order_type, False)
        assert min_price and shares and not amount
        return self.envelope(asset_id, side, min_price, shares, order_type, False)

    async def post_order(self, signed_order):
        return (await self.post_orders([signed_order]))[0]

    def fill(self, oid, qty, *, status="CONFIRMED", maker=False, price=None):
        order = self.orders.pop(oid)
        asset = order.asset_id
        qty = Decimal(str(qty))
        price = order.price if price is None else Decimal(str(price))
        leg = SimpleNamespace(
            asset_id=asset,
            order_id=oid,
            price=price,
            side=order.side,
            maker_address=self.wallet,
            matched_amount=qty,
            fee_rate_bps=0,
        )
        self.trades.append(
            SimpleNamespace(
                id="trade-" + oid,
                taker_order_id="external" if maker else oid,
                maker_orders=[leg] if maker else [],
                trader_side="MAKER" if maker else "TAKER",
                size=qty,
                price=price,
                asset_id=asset,
                side=order.side,
                status=status,
                fee_rate_bps=0,
                condition_id=self.condition,
            )
        )
        if status == "CONFIRMED":
            self.positions[asset] = self.positions.get(asset, Decimal(0)) + (
                qty if order.side == "BUY" else -qty
            )
            self.rpc.balances[PUSD] += int(
                (qty * price * 1_000_000) * (-1 if order.side == "BUY" else 1)
            )

    async def post_orders(self, signed_orders):
        intents = await self.db.list_orders(self.mode, statuses=["submitting"], limit=-1)
        assert len(intents) == len(signed_orders)
        assert all(
            o["exchange_order_id"] and (o["side"] == "SELL" or o["reserved_usd"] > 0)
            for o in intents
        )
        self.submissions.append(signed_orders)
        responses = []
        for signed in signed_orders:
            (intent,) = [o for o in intents if o["token_id"] == signed.token_id]
            self.posts.append(intent)
            oid = intent["exchange_order_id"]
            open_order = SimpleNamespace(
                id=oid,
                maker_address=self.wallet,
                condition_id=self.condition,
                asset_id=signed.token_id,
                side=signed.side,
                original_size=Decimal(str(intent["requested_size"])),
                size_matched=Decimal(0),
                price=Decimal(str(intent["price"])),
                status="LIVE",
            )
            self.orders[oid] = open_order
            if self.on_post == "timeout":
                raise TimeoutError("ambiguous")
            if self.on_post == "timeout_missing":
                self.orders.clear()
                raise TimeoutError("unknown")
            if self.on_post in ("partial", "delayed", "miss", "full", "dust", "failed") and (
                signed.side == "SELL"
                or signed.token_id == YES
                or self.on_post not in ("delayed", "miss")
            ):
                size = open_order.original_size
                if signed.token_id == NO and self.on_post in ("partial", "dust"):
                    size -= Decimal("5" if self.on_post == "partial" else "1.5")
                self.fill(
                    oid,
                    size,
                    status="FAILED"
                    if signed.token_id == NO and self.on_post == "failed"
                    else "CONFIRMED",
                )
                value = size * open_order.price
                responses.append(
                    AcceptedOrder(
                        order_id=oid,
                        status="matched",
                        making_amount=value if signed.side == "BUY" else size,
                        taking_amount=size if signed.side == "BUY" else value,
                        trade_ids=("trade-" + oid,),
                        transactions_hashes=(),
                    )
                )
            elif self.on_post == "delayed":
                self.fail_cancel.add(oid)
                responses.append(
                    AcceptedOrder(
                        order_id=oid,
                        status="delayed",
                        making_amount=0,
                        taking_amount=0,
                        trade_ids=(),
                        transactions_hashes=(),
                    )
                )
            elif self.on_post in ("reject", "miss"):
                del self.orders[oid]
                responses.append(RejectedOrder(code="fok_not_filled", message="nothing available"))
            else:
                responses.append(
                    AcceptedOrder(
                        order_id=oid,
                        status="live",
                        making_amount=0,
                        taking_amount=0,
                        trade_ids=(),
                        transactions_hashes=(),
                    )
                )
        return responses


@pytest.fixture
def venue(chain, db, monkeypatch):
    wallet, rpc = chain
    v = Venue(db, rpc)
    client = httpx.AsyncClient

    def http(**kwargs):
        kwargs["transport"] = httpx.MockTransport(
            lambda req: httpx.Response(200, json={"blocked": False, "country": "ES"})
        )
        return client(**kwargs)

    monkeypatch.setattr(httpx, "AsyncClient", http)
    monkeypatch.setattr(
        "polybot.polymarket.live.AsyncSecureClient", SimpleNamespace(create=v.factory)
    )
    return v


def new_live(settings, db, chain, venue, public=None, **kwargs):
    return LivePolymarketAdapter(
        settings,
        db,
        public_client=public or PublicData(),
        wallet_chain=chain[0],
        verified_eoa=HOLDER,
        allow_approvals=True,
        **kwargs,
    )


@pytest.mark.parametrize(("env", "saved"), [("live", None), ("canary", None), ("live", "canary")])
async def test_live_boot_cannot_claim_ledger_or_buy_before_promotion(live_settings, db, chain, venue, env, saved):
    live_settings.enforce_shadow_promotion_gate = True
    live_settings.trading_mode = TradingMode(env)
    if saved:
        await db.set_runtime_setting("trading_mode", saved)
    rt = await Runtime.open(live_settings, db, build="offline")
    if rt.mode == "canary":
        venue.mode = "canary"
        chain = WalletChain(live_settings, db, InertAccount(), providers=[chain[1]]), chain[1]
    raw = new_live(live_settings, db, chain, venue)
    trader = rt.trader = BotTrader(
        rt, public_client=raw.public, auto_start_loops=False, live_adapter_factory=lambda _: raw
    )
    try:
        await trader.start()
        await trader.wallet()
        await raw.reconcile()
        assert rt.mode == (saved or env)
        assert await db.get_runtime_setting("live_holder") is None
        assert (await db.get_engine_state())["state"] == "paused"
        assert not raw.risk_enabled and raw._poll and not raw._poll.done()
        live_settings.telegram_user_id, live_settings.telegram_chat_id = "123", "456"
        result = await trader.telegram.handle_update({
            "update_id": 314, "message": {"text": "/resume", "date": int(time()),
                "chat": {"type": "private", "id": 456}, "from": {"id": 123}},
        })
        assert result["handled"] and "RESUMED" not in result["reply"]
        assert (await db.get_engine_state())["state"] == "paused"
        assert not venue.submissions
    finally:
        await trader.stop()


@pytest.mark.parametrize("mode", ["live", "canary"])
async def test_live_gate_rechecked_after_signing(live_settings, db, chain, venue, mode):
    from tests.test_v030_web_cli import seed_shadow_record

    await seed_shadow_record(db)
    chain[1].allowances[PUSD, EXCHANGES[SettlementRoute.V1_STANDARD]] = MAX_UINT256
    live_settings.enforce_shadow_promotion_gate = True
    live_settings.trading_mode = TradingMode(mode)
    if mode == "canary":
        venue.mode = "canary"
        chain = WalletChain(live_settings, db, InertAccount(), providers=[chain[1]]), chain[1]
    else:
        await db.upsert_position(PositionRecord(
            id="canary-paid", mode="canary", market_id="settled", condition_id=CONDITION,
            market_slug="settled", question="Settled?", outcome="YES", token_id=YES,
            status="redeemed", realized_pnl_usd=1, closed_at=utc_now(),
        ))
    raw = new_live(live_settings, db, chain, venue)
    await raw.connect()
    sign = venue.create_limit_order

    async def lose_eligibility(**kwargs):
        signed = await sign(**kwargs)
        live_settings.promotion_min_resolved_clusters = 41
        return signed

    venue.create_limit_order = lose_eligibility
    try:
        assert raw.risk_enabled and await db.get_runtime_setting("live_holder") == HOLDER
        with pytest.raises(PermissionError, match="insufficient_resolved_clusters"):
            await raw.place_order(map_market(sdk_market()), "YES", "BUY", 5, 0.40, post_only=True)
        assert not venue.submissions
        (order,) = await db.list_orders(mode)
        assert order["status"] == "rejected" and not order["reserved_usd"]
    finally:
        await raw.close()


@pytest.mark.parametrize("target", ["paper", "shadow"])
async def test_disarming_waits_for_owned_quote_cancellation(live_settings, db, chain, venue, target):
    live_settings.cancel_open_orders_on_shutdown = False
    rt = await Runtime.open(live_settings, db, build="offline")
    raw = new_live(live_settings, db, chain, venue)
    trader = rt.trader = BotTrader(
        rt, public_client=raw.public, auto_start_loops=False, live_adapter_factory=lambda _: raw
    )
    try:
        await trader.start()
        order = await raw.place_order(map_market(sdk_market()), "YES", "BUY", 5, 0.40, post_only=True)
        venue.fail_cancel.add(order.exchange_order_id)
        with pytest.raises(TradeRefused, match="outstanding"):
            await trader.switch_mode(target, actor="admin")
        assert rt.mode == "live" and not venue.closed and order.exchange_order_id in venue.orders
        venue.fail_cancel.clear()
        await trader.switch_mode(target, actor="admin")
        assert rt.mode == target and venue.closed and not venue.orders
        assert (await db.list_orders("live"))[0]["status"] == "cancelled"
    finally:
        await trader.stop()


async def test_runtime_uses_journal_and_quarantines_an_ambiguous_post(
    live_settings, db, chain, venue
):
    raw = new_live(live_settings, db, chain, venue)
    runtime = PolymarketEngineAdapter(raw, settings=live_settings, db=db)
    await runtime.connect()
    try:
        venue.on_post = "timeout_missing"
        order = OrderRecord(
            id="runtime",
            client_intent_id="runtime-once",
            mode="live",
            market_id="42",
            condition_id=CONDITION,
            token_id=YES,
            side="BUY",
            outcome="YES",
            order_type="LIMIT",
            post_only=True,
            price=0.479,
            requested_size=5.009,
            reserved_usd=2.40,
        )
        result = await runtime.place_order(order)
        assert result.status == "quarantined" and not raw.risk_enabled
        await runtime.place_order(order)
        (stored,) = await db.list_orders("live")
        assert stored["exchange_order_id"] and stored["reserved_usd"] == 2.35
        assert stored["requested_size"] == 5 and stored["price"] == 0.47
        assert stored["order_type"] == "GTC" and len(venue.submissions) == 1
    finally:
        await runtime.close()


async def test_runtime_guardian_submits_one_journaled_pair(live_settings, db, chain, venue):
    live_settings.enable_live_arb = True
    public, market = paired_public(sdk_market())
    raw = new_live(live_settings, db, chain, venue, public)
    bridge = PolymarketEngineAdapter(raw, settings=live_settings, db=db)
    await bridge.connect()
    try:
        venue.on_post = "full"
        engine = BotEngine(
            settings=live_settings, db=db, adapter=bridge, llm_router=None, researcher=None
        )
        engine._last_markets = [market]
        result = await engine.run_guardian_once()
        assert result["arbs_executed"] == 1
        (batch,) = venue.submissions
        assert [o.order_type for o in batch] == ["FOK", "FOK"]
        positions = await db.list_positions("live", status="open")
        assert len(positions) == 2
        assert positions[0]["pair_id"] and positions[0]["pair_id"] == positions[1]["pair_id"]
        assert (await db.get_account("live"))["cash_usd"] == 81.6
    finally:
        await bridge.close()


async def test_runtime_payout_unwraps_only_shortfall_and_books_final_receipt_once(
    live_settings, db, chain, venue
):
    wallet, rpc = chain
    raw = new_live(live_settings, db, chain, venue)
    bridge = PolymarketEngineAdapter(raw, settings=live_settings, db=db)
    await bridge.connect()
    try:
        review = await wallet.request_withdrawal(
            "8.000001", DEST, actor="dashboard", token_symbol="USDC.e"
        )
        inbox = InboxService(db=db, settings=live_settings)
        with pytest.raises(WithdrawalValidationError, match="password"):
            await inbox.confirm_withdrawal(
                review.id, "live", actor="dashboard", execute_fn=bridge.execute_withdrawal
            )
        async with asyncio.timeout(3):
            results = await asyncio.gather(
                *(
                    inbox.confirm_withdrawal(
                        review.id,
                        "live",
                        actor="dashboard",
                        execute_fn=bridge.execute_withdrawal,
                        reauthenticate=AsyncMock(),
                    )
                    for _ in range(3)
                ),
                return_exceptions=True,
            )
        assert sum(isinstance(r, WithdrawalClaimError) for r in results) == 2
        (result,) = [r for r in results if isinstance(r, dict)]
        assert result["status"] == "confirmed" and result["tx_hash"] and result["nonce"] == 5
        assert (await db.get_withdrawal(review.id))["status"] == "confirmed"
        await raw.reconcile()
        assert rpc.balances[USDCE] == 0 and rpc.balances[PUSD] == 99_499_999
        assert rpc.allowances[PUSD, COLLATERAL_OFFRAMP] == 500_001
        account = await db.get_account("live")
        assert account["total_withdrawn_usd"] == 8.000001
        assert account["net_flows_usd"] == -8.000001
    finally:
        await bridge.close()


async def test_ambiguous_runtime_payout_stays_claimed_until_receipt(
    live_settings, db, chain, venue
):
    wallet, rpc = chain
    raw = new_live(live_settings, db, chain, venue)
    bridge = PolymarketEngineAdapter(raw, settings=live_settings, db=db)
    inbox = InboxService(db=db, settings=live_settings)
    await bridge.connect()
    try:
        review = await wallet.request_withdrawal(1, DEST, actor="dashboard")
        rpc.crash = "after"
        rpc.finalized = 17
        result = await inbox.confirm_withdrawal(
            review.id,
            "live",
            actor="dashboard",
            execute_fn=bridge.execute_withdrawal,
            reauthenticate=AsyncMock(),
        )
        assert result["status"] == "sending"
        assert (await db.get_account("live"))["total_withdrawn_usd"] == 0
        assert not await inbox.reject_withdrawal(review.id, "live", actor="dashboard")
        assert not await db.claim_pending_withdrawal(review.id, "live")
        rpc.crash = ""
        rpc.finalized = 19
        await raw.reconcile()
        assert (await db.get_withdrawal(review.id))["status"] == "confirmed"
        assert (await db.get_account("live"))["total_withdrawn_usd"] == 1
        assert len(rpc.sent) == 1
    finally:
        await bridge.close()


async def test_live_holder_verification_and_default_deny_paper(settings, db):
    with pytest.raises(PermissionError):
        LivePolymarketAdapter(settings, db)
    with pytest.raises(PermissionError):
        WalletChain(settings, db, InertAccount(), providers=[])


async def test_paper_preflight_never_authenticates_and_live_switch_checks_real_ledger(
    live_settings, db, chain, venue, monkeypatch
):
    live_settings.trading_mode = TradingMode.PAPER
    live_settings.enforce_shadow_promotion_gate = False
    live_settings.polymarket_verified_eoa = HOLDER
    live_settings.polymarket_private_key = SecretStr("fixture-key")
    rt = await Runtime.open(live_settings, db, build="offline")
    trader = rt.trader = BotTrader(rt, public_client=PublicData(), auto_start_loops=False)
    await trader.start()
    build = trader._build_adapter

    def fixture_adapter(mode):
        if mode == TradingMode.LIVE:
            raw = new_live(live_settings, db, chain, venue)
            return PolymarketEngineAdapter(raw, settings=live_settings, db=db)
        return build(mode)

    monkeypatch.setattr(trader, "_build_adapter", fixture_adapter)
    try:
        await trader.wallet()
        trader.llm_router.last_call_ok = True
        trader.llm_router.last_call_at = utc_now()
        trader.researcher.last_source_counts = {"rss": 1}
        trader.researcher.last_fetched_at = utc_now()
        rt.probes["geoblock"] = {"state": "ok", "at": time()}
        assert all(c["ok"] for c in await trader.go_live_checks())
        assert not venue.calls
        chain[1].balances[PUSD] = 0
        with pytest.raises(TradeRefused):
            await trader.switch_mode("live", actor="operator")
        assert await db.get_runtime_setting("live_holder") is None
        assert rt.mode == "paper" and trader.engine.mode == "paper"
        assert (await db.get_runtime_setting("trading_mode")) == "paper"
        chain[1].balances[PUSD] = 100_000_000
        await trader.switch_mode("live", actor="operator")
        assert rt.mode == "live" and trader.engine.mode == "live"
        assert (await db.get_runtime_setting("trading_mode")) == "live"
        assert (await trader.wallet())["pusd"] == 100
        await trader.switch_mode("paper", actor="operator")
        assert (await trader.wallet())["pusd"] == 1000
        assert not venue.submissions and not chain[1].sent
    finally:
        await trader.stop()


@pytest.mark.parametrize(
    ("field", "value"),
    [("closed_only", None), ("wallet", DEST), ("wallet_type", "GNOSIS_SAFE"), ("signer", DEST)],
)
async def test_failed_live_gate_closes_and_never_signs(
    live_settings, db, chain, venue, field, value
):
    setattr(venue, field, value)
    live = new_live(live_settings, db, chain, venue)
    with pytest.raises(PermissionError):
        await live.connect()
    assert venue.calls == [HOLDER]
    assert venue.closed and not live.risk_enabled and not venue.submissions and not chain[1].sent
    await live.close()


async def test_missing_post_is_quarantined_and_restart_reconciles_without_resubmitting(
    live_settings, db, chain, venue
):
    live = new_live(live_settings, db, chain, venue)
    await live.connect()
    assert live.risk_enabled and venue.pages_read == 1
    venue.on_post = "timeout_missing"
    market = map_market(sdk_market())
    original = await live.place_order(
        market, "YES", "BUY", 5, "0.47", post_only=True, client_intent_id="once"
    )
    assert original.status == "quarantined" and original.reserved_usd == 2.35
    assert not live.risk_enabled and venue.pages_read >= 2
    await live.close()
    restarted = new_live(live_settings, db, chain, venue)
    await restarted.connect()
    assert not restarted.risk_enabled
    retry = await restarted.place_order(
        market, "YES", "BUY", 5, "0.47", post_only=True, client_intent_id="once"
    )
    assert original.id == retry.id
    assert len(venue.submissions) == 1
    await restarted.close()


async def test_cancel_owned_only_and_stop_reports_unconfirmed_cancels(
    live_settings, db, chain, venue
):
    live = new_live(live_settings, db, chain, venue)
    await live.connect()
    market = map_market(sdk_market())
    a, b = [
        await live.place_order(market, side, "BUY", 5, "0.47", post_only=True)
        for side in ("YES", "NO")
    ]
    venue.orders["external"] = SimpleNamespace(id="external", maker_address=HOLDER)
    venue.fail_cancel.add(b.exchange_order_id)
    result = await live.stop()
    assert result == {"cancelled": [a.exchange_order_id], "not_cancelled": [b.exchange_order_id]}
    assert "external" not in venue.cancellations
    assert (await db.get_engine_state())["state"] == "stopped"
    await live.close()


async def test_runtime_single_cancel_does_not_cancel_other_live_orders(
    live_settings, db, chain, venue
):
    raw = new_live(live_settings, db, chain, venue)
    adapter = PolymarketEngineAdapter(raw, settings=live_settings, db=db)
    await adapter.connect()
    try:
        market = map_market(sdk_market())
        for side in ("YES", "NO"):
            await raw.place_order(market, side, "BUY", 5, 0.47, post_only=True)
        selected, other = await db.list_orders("live")
        report = await adapter.cancel_all_open_orders([selected])
        assert report.cancelled == [selected["id"]]
        assert venue.cancellations == [selected["exchange_order_id"]]
        assert list(venue.orders) == [other["exchange_order_id"]]
    finally:
        await adapter.close()


async def test_stop_prevents_new_chain_sends_and_rebroadcasts(chain, db):
    wallet, rpc = chain
    rpc.allowances[USDCE, COLLATERAL_ONRAMP] = 2_000_000
    await db.set_engine_state("stopped")
    with pytest.raises(PermissionError, match="stopped"):
        await wallet.wrap_collateral(1, request_id="blocked")
    assert not rpc.sent and not wallet.account.envelopes
    await db.set_engine_state("running")
    rpc.crash = "before"
    with pytest.raises(RuntimeError, match="pending"):
        await wallet.wrap_collateral(1, request_id="pending")
    await db.set_engine_state("stopped")
    with pytest.raises(PermissionError, match="stopped"):
        await wallet.reconcile_pending()
    assert len(rpc.sent) == 1


async def test_stopped_restart_keeps_controls_available_with_a_pending_nonce(
    live_settings, db, chain, venue
):
    wallet, rpc = chain
    rpc.allowances[USDCE, COLLATERAL_ONRAMP] = 1_000_000
    rpc.crash = "before"
    with pytest.raises(RuntimeError, match="pending"):
        await wallet.wrap_collateral(1, request_id="recover")
    await db.set_engine_state("stopped")
    rpc.crash = ""
    live = new_live(live_settings, db, chain, venue)
    await live.connect()
    try:
        assert not live.risk_enabled and "reconciliation_failed" in live.issues
        assert len(rpc.sent) == 1
        assert (await live.stop()) == {"cancelled": [], "not_cancelled": []}
        assert (await db.get_engine_state())["state"] == "stopped"
    finally:
        await live.close()


async def test_unowned_order_or_custody_mismatch_blocks_new_live_risk(
    live_settings, db, chain, venue
):
    venue.orders["external"] = SimpleNamespace(id="external", maker_address=HOLDER)
    live = new_live(live_settings, db, chain, venue)
    await live.connect()
    assert not live.risk_enabled
    venue.orders.clear()
    venue.positions[YES] = Decimal(5)
    await live.reconcile()
    assert not live.risk_enabled
    await live.close()
    assert not venue.cancellations


async def test_wrap_receipt_after_restart_updates_pusd_cash_once(chain, db):
    wallet, rpc = chain
    rpc.allowances[USDCE, COLLATERAL_ONRAMP] = 2_000_000
    rpc.crash = "after"
    with pytest.raises(RuntimeError, match="pending"):
        await wallet.wrap_collateral(2, request_id="top-up")
    assert (await db.get_account("live"))["cash_usd"] == 100
    await wallet.reconcile_pending()
    await wallet.reconcile_pending()
    assert (await db.get_account("live"))["cash_usd"] == 102
    assert len(rpc.sent) == 1


async def test_balance_rechecked_with_existing_allowance_before_post(
    live_settings, db, chain, venue
):
    wallet, rpc = chain
    live = new_live(live_settings, db, chain, venue)
    await live.connect()
    rpc.allowances[PUSD, EXCHANGES[SettlementRoute.V1_STANDARD]] = 100_000_000
    rpc.balances[PUSD] = 1_000_000
    with pytest.raises(ValueError, match="collateral"):
        await live.place_order(map_market(sdk_market()), "YES", "BUY", 10, 0.47, post_only=True)
    await live.close()
    assert not venue.submissions and not rpc.sent


async def test_live_order_can_wrap_only_its_reserved_shortfall_with_explicit_approval(
    live_settings, db, chain, venue
):
    _, rpc = chain
    rpc.balances[PUSD] = 1_500_000
    public, market = paired_public(sdk_market())
    live = new_live(live_settings, db, chain, venue, public)
    await live.connect()
    try:
        first = await live.place_order(market, "YES", "BUY", 5, 0.44, post_only=True)
        assert first.reason == "insufficient_cash" and not rpc.sent
        live_settings.polymarket_allow_approvals = True
        live_settings.auto_wrap_collateral = False
        second = await live.place_order(market, "YES", "BUY", 5, 0.44, post_only=True)
        assert second.reason == "insufficient_cash" and not rpc.sent
        live_settings.auto_wrap_collateral = True
        order = await live.place_order(market, "YES", "BUY", 5, 0.44, post_only=True)
        assert order.status == "open" and order.reserved_usd == 2.2
        assert rpc.allowances[USDCE, COLLATERAL_ONRAMP] == 700_000
        assert rpc.balances[PUSD] == 2_200_000 and rpc.balances[USDCE] == 6_800_000
        assert rpc.balances[USDC] == 9_000_000
        assert (await db.get_account("live"))["cash_usd"] == 2.2
        assert len(venue.submissions) == 1
    finally:
        await live.close()


async def test_external_deposit_does_not_create_a_live_profit_prompt(live_settings, db, chain, venue):
    raw = new_live(live_settings, db, chain, venue)
    bridge = PolymarketEngineAdapter(raw, settings=live_settings, db=db)
    await bridge.connect()
    try:
        chain[1].balances[PUSD] += 100_000_000
        await raw.reconcile()
        engine = BotEngine(
            settings=live_settings, db=db, adapter=bridge, llm_router=None, researcher=None
        )
        await engine.run_wallet_sync_once()
        assert not await db.list_open_action_requests("live")
    finally:
        await bridge.close()


async def test_expired_paper_confirmation_cannot_spend_or_remain_pending(settings, db):
    paper = PaperPolymarketAdapter(settings, db, public_client=PublicData())
    review = await paper.request_withdrawal(1, DEST, actor="dashboard")
    async with db.write_tx() as conn:
        await conn.execute(
            "UPDATE withdrawals SET expires_at='2000-01-01' WHERE id=?", (review.id,)
        )
    assert not await paper.confirm_withdrawal(review.id)
    assert (await db.get_withdrawal(review.id))["status"] == "expired"
    assert (await db.get_account("paper"))["cash_usd"] == 1000


@pytest.mark.parametrize(
    ("scenario", "delta"), [("partial", 5), ("miss", 10), ("full", 0)]
)
async def test_pair_unwinds_only_the_confirmed_delta_and_deduplicates_fills(
    live_settings, db, chain, venue, scenario, delta
):
    live_settings.enable_live_arb = True
    public, market = paired_public(sdk_market())
    public.books[YES] = sdk_book(bids=(("0.45", "30"),), asks=(("0.46", "20"),))
    venue.on_post = scenario
    live = new_live(live_settings, db, chain, venue, public, allow_operator_approvals=True)
    await live.connect()
    await live.execute_pair(market, 10, gas_reserve_usd="0.05", pair_id="arb")
    await live.reconcile()
    await live.reconcile()
    first = venue.submissions[0]
    assert [x.order_type for x in first] == ["FOK", "FOK"]
    assert [x.token_id for x in first] == [YES, NO]
    if delta:
        assert len(venue.submissions) == 2
        (hedge,) = venue.submissions[1]
        assert hedge.side == "SELL" and hedge.token_id == YES and hedge.order_type == "FOK"
        assert hedge.maker_amount == delta * 1_000_000
    else:
        assert len(venue.submissions) == 1
    assert (
        sum(p["shares"] for p in await db.list_positions("live", status="open")) == (10 - delta) * 2
    )
    assert not await db.list_open_action_requests("live")
    assert live.risk_enabled
    await live.close()


@pytest.mark.parametrize("scenario", ["dust", "delayed", "miss", "failed"])
async def test_pair_unwind_unsafe_or_uncertain_freezes_entries_and_alerts_once(
    live_settings, db, chain, venue, scenario
):
    live_settings.enable_live_arb = True
    live_settings.max_unwind_loss_usd = 0.01
    public, market = paired_public(sdk_market())
    venue.on_post = scenario
    live = new_live(live_settings, db, chain, venue, public, allow_operator_approvals=True)
    await live.connect()
    await live.execute_pair(market, 10, gas_reserve_usd="0.05", pair_id="risk")
    await live.reconcile()
    assert not live.risk_enabled
    assert (await db.get_engine_state())["state"] == "paused"
    (alert,) = await db.list_open_action_requests("live")
    assert (
        alert["kind"] == "UNMATCHED_ARB_LEG"
        and json.loads(alert["payload_json"])["pair_id"] == "risk"
    )
    assert len(venue.submissions) == 1
    assert not await db.list_open_action_requests("paper")
    if scenario == "delayed":
        assert venue.cancellations
    await live.close()


async def test_cancel_race_and_replayed_confirmations_book_the_maker_fill_once(
    live_settings, db, chain, venue
):
    live = new_live(live_settings, db, chain, venue)
    await live.connect()
    market = map_market(sdk_market())
    order = await live.place_order(market, "YES", "BUY", 10, 0.47, post_only=True)
    venue.fill(order.exchange_order_id, 5, maker=True)
    assert not await live.cancel_order(order.id)
    await live.reconcile()
    await live.reconcile()
    (pos,) = await db.list_positions("live")
    assert pos["shares"] == 5 and pos["fees_paid_usd"] == 0
    assert not live.risk_enabled
    await live.close()


async def seed_settlement(db, rpc, market, sides=("YES", "NO")):
    rpc.settling = market
    book = ledger(market.settlement_route)
    rpc.operators.add((book, ADAPTERS[market.settlement_route]))
    for side in sides:
        token = market.yes_token_id if side == "YES" else market.no_token_id
        rpc.balances[book, int(token)] = 10_000_000
        await db.upsert_position(
            PositionRecord(
                id=side,
                mode="live",
                market_id=market.market_id,
                condition_id=market.condition_id,
                market_slug=market.slug,
                question=market.question,
                outcome=side,
                token_id=token,
                protocol_version=market.protocol_version,
                settlement_route=market.settlement_route,
                position_id_v2=token if market.protocol_version == "v2" else None,
                shares=10,
                avg_entry_price=0.4,
                cost_basis_usd=4,
            )
        )


@pytest.mark.parametrize("version,neg", [("v1", False), ("v1", True), ("v2", False), ("v2", True)])
async def test_finalized_custody_settlement_books_actual_proceeds_once(chain, db, version, neg):
    wallet, rpc = chain
    market = map_market(sdk_market(version, neg))
    await seed_settlement(db, rpc, market)
    assert await settle(db, "live", market, "merge", wallet=wallet, shares=4) == 4
    assert (await db.get_position("YES"))["shares"] == 6
    market.resolution_status = "resolved"
    assert await settle(db, "live", market, "redeem", wallet=wallet) == 6
    assert await settle(db, "live", market, "redeem", wallet=wallet) == 0
    assert (await db.get_account("live"))["cash_usd"] == 110
    assert not await db.list_positions("live", status="open")
    assert sum(p["realized_pnl_usd"] for p in await db.list_positions("live")) == 2
    assert len(rpc.sent) == (3 if version == "v2" else 2)
    assert all(t["to"] == ADAPTERS[market.settlement_route] for t in rpc.account.envelopes)


async def test_zero_payout_requires_evidence_of_burn(chain, db):
    wallet, rpc = chain
    market = map_market(sdk_market("v2", resolutionStatus="resolved"))
    await seed_settlement(db, rpc, market, ("NO",))
    rpc.skip_burn = True
    with pytest.raises(RuntimeError, match="review"):
        await settle(db, "live", market, "redeem", wallet=wallet)
    assert (await db.get_position("NO"))["shares"] == 10


async def test_after_broadcast_redeem_recovery_and_already_redeemed(chain, db):
    wallet, rpc = chain
    market = map_market(sdk_market("v1", umaResolutionStatus="resolved"))
    await seed_settlement(db, rpc, market)
    rpc.balances[CTF, int(YES)] = 0
    with pytest.raises(RuntimeError, match="externally"):
        await settle(db, "live", market, "redeem", wallet=wallet)
    assert not rpc.sent
    rpc.balances[CTF, int(YES)] = 10_000_000
    rpc.crash = "after"
    with pytest.raises(RuntimeError, match="pending"):
        await settle(db, "live", market, "redeem", wallet=wallet)
    assert (await db.get_account("live"))["cash_usd"] == 100
    await wallet.reconcile_pending()
    await wallet.reconcile_pending()
    assert len(rpc.sent) == 1 and (await db.get_account("live"))["cash_usd"] == 110


async def test_cancel_ack_followed_by_late_exchange_fill(live_settings, db, chain, venue):
    live = new_live(live_settings, db, chain, venue)
    await live.connect()
    order = await live.place_order(map_market(sdk_market()), "YES", "BUY", 10, 0.47, post_only=True)
    remote = venue.orders[order.exchange_order_id]
    assert await live.cancel_order(order.id)
    await live.reconcile()
    venue.orders[order.exchange_order_id] = remote
    venue.fill(order.exchange_order_id, 3, maker=True)
    await live.reconcile()
    await live.reconcile()
    (pos,) = await db.list_positions("live")
    assert pos["shares"] == 3 and pos["cost_basis_usd"] == 1.41
    await live.close()


async def test_edited_preview_and_existing_contract_are_rejected_before_signing(chain, db):
    wallet, rpc = chain
    review = await wallet.request_withdrawal(1, DEST, actor="dashboard")
    async with db.write_tx() as conn:
        await conn.execute(
            "UPDATE withdrawals SET destination_address=? WHERE id=?", ("0x" + "2" * 40, review.id)
        )
    with pytest.raises(ValueError, match="review"):
        await wallet.confirm_withdrawal(review.id, password="fresh password")
    assert not rpc.sent


async def test_signed_tx_stays_pending_until_canonical_finality(chain, db):
    wallet, rpc = chain
    review = await wallet.request_withdrawal(1, DEST, actor="dashboard")
    rpc.crash = "after"
    rpc.finalized = 17
    with pytest.raises(RuntimeError, match="pending"):
        await wallet.confirm_withdrawal(review.id, password="fresh password")
    with pytest.raises(RuntimeError, match="pending"):
        await wallet.reconcile_pending()
    assert len(rpc.sent) == 1
    assert (await db.get_account("live"))["cash_usd"] == 100
    rpc.finalized = 19
    (receipt,) = rpc.receipts.values()
    receipt["blockHash"] = bytes(32)
    with pytest.raises(RuntimeError, match="review"):
        await wallet.reconcile_pending()
    assert (await db.get_withdrawal(review.id))["status"] != "confirmed"
    assert (await db.get_account("live"))["cash_usd"] == 100


async def test_distinct_instances_share_one_signer_queue(chain, live_settings, db):
    wallet, rpc = chain
    another = WalletChain(live_settings, db, rpc.account, providers=[rpc])
    req = await wallet.request_withdrawal("0.25", DEST, actor="dashboard")
    await asyncio.gather(
        another.wrap_collateral(1, request_id="a"),
        wallet.confirm_withdrawal(req.id, password="fresh password"),
        wallet.unwrap_collateral(2, request_id="b"),
    )
    assert [tx["nonce"] for tx in rpc.account.envelopes] == list(range(3, 8))
    assert len(set(rpc.sent)) == 5
    assert rpc.balances[PUSD] == 98_750_000


async def test_rpc_read_failure_falls_through_without_secret_output(chain, live_settings, db):
    _, rpc = chain
    broken = Polygon(rpc.account, db)

    async def offline(*args, **kwargs):
        raise ConnectionError("https://rpc.invalid/v1/secret-rpc-password")

    broken.call = offline
    wallet = WalletChain(live_settings, db, rpc.account, providers=[broken, rpc])
    assert (await wallet.get_balances()).usdce == 7.5
    rpc.call = offline
    with pytest.raises(RuntimeError, match="Polygon") as exc:
        await wallet.get_balances()
    assert "secret-rpc" not in str(exc.value)


@pytest.mark.parametrize("body", [{"blocked": True}, {"blocked": "false"}, {}, []])
async def test_geoblock_denied_or_unclear_before_authentication(
    live_settings, db, chain, venue, monkeypatch, body
):
    live = new_live(live_settings, db, chain, venue)
    from httpx._client import AsyncClient

    def response(request):
        assert str(request.url) == "https://polymarket.com/api/geoblock"
        return httpx.Response(200, json=body)

    monkeypatch.setattr(
        httpx,
        "AsyncClient",
        lambda **kw: AsyncClient(transport=httpx.MockTransport(response), **kw),
    )
    with pytest.raises(PermissionError):
        await live.connect()
    assert not venue.calls
    await live.close()


async def test_allowlist_unverified_fails_before_authentication(live_settings, db, chain, venue):
    live_settings.polymarket_verified_eoa = ""
    live = LivePolymarketAdapter(
        live_settings, db, public_client=PublicData(), wallet_chain=chain[0]
    )
    with pytest.raises(PermissionError, match="allowlist"):
        await live.connect()
    assert not venue.calls
    await live.close()


async def test_market_and_user_stream_subscriptions_are_scoped_and_closed(
    live_settings, db, chain, venue
):
    public, market = paired_public(sdk_market())
    stream_book = MarketBookEvent(
        type="book",
        payload={
            "market": CONDITION,
            "asset_id": YES,
            "bids": [{"price": "0.41", "size": "20"}],
            "asks": [{"price": "0.48", "size": "11"}],
            "timestamp": str(time_ns() // 1_000_000),
            "epoch": "stream",
            "seq": "1",
        },
    )
    ready = asyncio.Event()
    specs = {}
    closed = []

    class Handle:
        def __init__(self, topic):
            self.topic = topic

        async def __aenter__(self):
            return self

        async def __aexit__(self, *args):
            closed.append(self.topic)

        async def __aiter__(self):
            if self.topic == "market":
                yield stream_book
            if len(specs) == 2:
                ready.set()
            await asyncio.Event().wait()

    async def subscribe(spec):
        specs[spec.topic] = spec
        return Handle(spec.topic)

    public.subscribe = venue.subscribe = subscribe
    live = new_live(live_settings, db, chain, venue, public)
    await live.connect()
    await live.start_streams([market])
    await asyncio.wait_for(ready.wait(), 2)
    assert tuple(specs["market"].asset_ids) == (YES, NO)
    assert tuple(specs["user"].markets) == (CONDITION,)
    book = await live.get_order_book(YES)
    await live.close()
    assert set(closed) == {"market", "user"}
    assert (book.best_ask, book.min_order_size, book.tick_size) == (0.48, 5, 0.01)


async def test_paper_partial_maker_does_not_reuse_identical_snapshot_and_sell_reserves_shares(
    settings, db
):
    public = PublicData()
    paper = PaperPolymarketAdapter(settings, db, public_client=public)
    market = map_market(sdk_market())
    order = await paper.place_order(market, "YES", "BUY", 8, 0.47, post_only=True)
    public.books[YES] = sdk_book(asks=(("0.46", "3"),))
    await paper.reconcile()
    await paper.reconcile()
    assert (await db.get_position(order.position_id))["shares"] == 3
    public.books[YES] = sdk_book(asks=(("0.46", "6"),), timestamp=str(time_ns() // 1_000_000 + 1))
    await paper.reconcile()
    assert (await db.get_position(order.position_id))["shares"] == 8
    results = await asyncio.gather(
        *(
            paper.place_order(
                market, "YES", "SELL", 5, 0.48, post_only=True, position_id=order.position_id
            )
            for _ in range(2)
        )
    )
    assert sorted(o.status for o in results) == ["open", "rejected"]
    await paper.stop()
    rejected = await paper.place_order(market, "YES", "BUY", 5, 0.46)
    assert rejected.reason == "engine_not_running"
    await paper.close()


async def test_pair_waits_for_routine_trade_finality_inside_deadline(
    live_settings, db, chain, venue
):
    live_settings.enable_live_arb = True
    live_settings.max_unhedged_ms = 2000
    public, market = paired_public(sdk_market())
    venue.on_post = "full"
    live = new_live(live_settings, db, chain, venue, public)
    await live.connect()
    reads = 0

    def trade_history():
        nonlocal reads
        reads += 1
        if reads < 3:
            return pages([SimpleNamespace(**(vars(t) | {"status": "MINED"})) for t in venue.trades])
        return pages(venue.trades)

    venue.list_account_trades = trade_history
    orders = await live.execute_pair(market, 10, gas_reserve_usd="0.05", pair_id="settling")
    assert live.risk_enabled
    assert all(o.status == "filled" for o in orders)
    assert not venue.cancellations
    assert not await db.list_open_action_requests("live")
    await live.close()


async def test_incomplete_reconciliation_after_pair_post_fails_closed(
    live_settings, db, chain, venue
):
    live_settings.enable_live_arb = True
    public, market = paired_public(sdk_market())
    venue.on_post = "full"
    live = new_live(live_settings, db, chain, venue, public)
    await live.connect()

    async def truncated():
        yield SimpleNamespace(items=[], limit_reached=True)

    venue.list_account_trades = truncated
    with pytest.raises(RuntimeError, match="pagination"):
        await live.execute_pair(market, 10, gas_reserve_usd="0.05")
    assert not live.risk_enabled
    assert (await db.get_engine_state())["state"] == "paused"
    (alert,) = await db.list_open_action_requests("live")
    assert alert["kind"] == "UNMATCHED_ARB_LEG"
    await live.close()


async def test_timeout_with_open_order_recovered_by_hash_without_duplicate_post(
    live_settings, db, chain, venue
):
    venue.on_post = "timeout"
    live = new_live(live_settings, db, chain, venue)
    await live.connect()
    args = (map_market(sdk_market()), "YES", "BUY", 5, 0.47)
    order = await live.place_order(*args, post_only=True, client_intent_id="recovered")
    again = await live.place_order(*args, post_only=True, client_intent_id="recovered")
    assert order.status == "open" and order.exchange_order_id == again.exchange_order_id
    assert len(venue.submissions) == 1
    assert (await live.close())["cancelled"] == [order.exchange_order_id]


async def test_exchange_expiry_detected_during_downtime_releases_reservation(
    live_settings, db, chain, venue
):
    live = new_live(live_settings, db, chain, venue)
    await live.connect()
    order = await live.place_order(map_market(sdk_market()), "YES", "BUY", 10, 0.47, post_only=True)
    removed = venue.orders.pop(order.exchange_order_id)
    removed.status = "CANCELED"

    async def get_order(*, order_id):
        assert order_id == removed.id
        return removed

    venue.get_order = get_order
    await live.reconcile()
    await live.close()
    (row,) = await db.list_orders("live")
    assert row["status"] == "cancelled" and row["reserved_usd"] == 0


async def test_post_preflight_refuses_changed_asset_and_does_not_grant_allowance(
    live_settings, db, chain, venue
):
    public = PublicData()
    public.market = sdk_market(clobTokenIds=[NO, str(int(YES) + 1)])
    live = new_live(live_settings, db, chain, venue, public)
    await live.connect()
    with pytest.raises(ValueError, match="metadata"):
        await live.place_order(map_market(sdk_market()), "YES", "BUY", 5, 0.47, post_only=True)
    await live.close()
    assert not venue.submissions and not chain[1].sent


async def test_fok_accepts_sdk_rounding_only_below_the_next_finest_tick(
    live_settings, db, chain, venue
):
    public, market = paired_public(sdk_market())
    live = new_live(live_settings, db, chain, venue, public)
    await live.connect()
    try:
        venue.on_post = "reject"
        # SDK 0.24 floors 4.61 / 0.46 to 10.0217 shares on this tick grid.
        shares = 10_021_700
        original = venue.create_market_order

        async def rounded(**kwargs):
            return replace(await original(**kwargs), maker_amount=4_610_000, taker_amount=shares)

        venue.create_market_order = rounded
        await live.place_order(market, "YES", "BUY", 10.03, 0.46)
        assert len(venue.submissions) == 1
        shares = 10_000_000
        with pytest.raises(ValueError, match="reserved intent"):
            await live.place_order(market, "YES", "BUY", 10.03, 0.46)
        assert len(venue.submissions) == 1
    finally:
        await live.close()


async def test_fok_rejection_releases_reservation_without_reposting(
    live_settings, db, chain, venue
):
    venue.on_post = "reject"
    public, market = paired_public(sdk_market())
    live = new_live(live_settings, db, chain, venue, public)
    await live.connect()
    order = await live.place_order(
        market, "YES", "BUY", "10", "0.46", client_intent_id="fok-rejected"
    )
    assert order.status == "rejected" and order.reason == "fok_not_filled"
    assert order.reserved_usd == 0
    assert len(venue.submissions) == 1
    assert venue.submissions[0][0].maker_amount == 4_600_000
    assert venue.submissions[0][0].taker_amount == 10_000_000
    await live.close()


@pytest.mark.parametrize("version,neg", [("v1", False), ("v1", True), ("v2", False), ("v2", True)])
async def test_live_buy_sell_uses_ledger_specific_id_approvals_and_balance_type(
    live_settings, db, chain, venue, version, neg
):
    public, market = paired_public(sdk_market(version, neg))
    venue.on_post = "full"
    venue.condition = market.condition_id
    live = new_live(live_settings, db, chain, venue, public, allow_operator_approvals=True)
    await live.connect()
    order = await live.place_order(market, "YES", "BUY", 10, 0.46)
    pos = await db.get_position(order.position_id)
    assert pos["position_id_v2"] == market.yes_position_id
    assert pos["token_id"] == market.yes_token_id == venue.submissions[0][0].token_id
    sold = await live.place_order(market, "YES", "SELL", 5, 0.45, position_id=pos["id"])
    await live.close()
    assert sold.status == "filled"
    assert sold.settlement_route == order.settlement_route == market.settlement_route
    assert (
        ("CONDITIONAL-V2" if version == "v2" else "CONDITIONAL"),
        market.yes_token_id,
    ) in venue.balance_types
    spenders = {EXCHANGES[market.settlement_route]}
    if version == "v1" and neg:
        spenders.add(NEG_RISK_ADAPTER)
    assert chain[1].allowances == {(PUSD, s): MAX_UINT256 for s in spenders}
    assert chain[1].operators == {(ledger(market.settlement_route), s) for s in spenders}


async def test_refreshed_augmented_event_halts_before_approval(live_settings, db, chain, venue):
    public, market = paired_public(sdk_market("v1", True))
    public.augmented = True
    live = new_live(live_settings, db, chain, venue, public)
    await live.connect()
    assert not await live.discover_markets(1)
    with pytest.raises(ValueError, match="market_unavailable"):
        await live.place_order(market, "YES", "BUY", 5, 0.46)
    assert not chain[1].sent and not venue.submissions
    await live.close()


async def test_same_asset_received_on_wrong_condition_blocks_live_risk(
    live_settings, db, chain, venue
):
    public, market = paired_public(sdk_market())
    venue.on_post = "full"
    live = new_live(live_settings, db, chain, venue, public)
    await live.connect()
    await live.place_order(market, "YES", "BUY", 5, 0.46)
    venue.condition = "0x" + "34" * 32
    await live.reconcile()
    assert not live.risk_enabled
    await live.close()


async def test_closed_only_transport_error_is_sanitized_and_blocks_authentication(
    live_settings, db, chain, venue
):
    async def unavailable():
        raise ConnectionError("secret-bearing authentication error")

    venue.get_closed_only_mode = unavailable
    live = new_live(live_settings, db, chain, venue)
    with pytest.raises(PermissionError, match="eligibility") as exc:
        await live.connect()
    assert "secret-bearing" not in str(exc.value)
    assert not live.risk_enabled and venue.closed
    await live.close()


async def test_crash_between_nonce_reservation_and_signing_requires_review(chain, db):
    wallet, rpc = chain
    await db.record_chain_tx(
        tx_id="unsigned", mode="live", kind="wrap", signer_address=HOLDER, nonce=3, status="pending"
    )
    with pytest.raises(RuntimeError, match="review"):
        await wallet.reconcile_pending()
    with pytest.raises(RuntimeError, match="review"):
        await wallet.wrap_collateral(1, request_id="different")
    assert not rpc.sent and not rpc.account.envelopes
    (row,) = await db.conn.execute_fetchall("SELECT * FROM chain_tx_journal")
    assert row["status"] == "review" and row["nonce"] == 3
