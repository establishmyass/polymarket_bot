"""Comprehensive unit tests for polybot core foundation (models, config, security, db)."""

from __future__ import annotations

import asyncio
import logging
import sqlite3
import sys
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace

import pytest
from pydantic import SecretStr

from polybot.config import RedactingLogFilter, Settings, sanitize_url
from polybot.db import Database
from polybot.models import (
    ActionRequestKind,
    ActionRequestRecord,
    DecisionRecord,
    EngineStateName,
    FeeScheduleModel,
    OrderBookSnapshot,
    OutcomeSide,
    PositionRecord,
    SettlementRoute,
    TradingMode,
    WalletBalances,
    WalletType,
    WithdrawalRecord,
    WithdrawalStatus,
)
from polybot.security import (
    DEFAULT_PBKDF2_ITERATIONS,
    LoginRateLimiter,
    SessionManager,
    hash_password,
    load_or_create_session_secret,
    mask_secret,
    resolve_password_verifier,
    verify_password,
    verify_password_async,
)

# ---------------------------------------------------------------------------
# 1. FeeScheduleModel & OrderBookSnapshot Tests
# ---------------------------------------------------------------------------


def test_fee_schedule_nonlinear_exact_math() -> None:
    sched = FeeScheduleModel(rate=0.05, exponent=1, taker_only=True)
    # 10 shares at $0.49 => 10 * 0.05 * (0.49 * 0.51) = 0.12495
    fee_per_share = sched.taker_fee_per_share_decimal("0.49")
    total_10 = sched.total_taker_fee_decimal(10, "0.49")
    assert fee_per_share == Decimal("0.012495")
    assert total_10 == Decimal("0.124950")
    assert sched.total_taker_fee(10.0, 0.49) == pytest.approx(0.12495, rel=1e-12)

    # Confirm the 49c/49c binary arb loss example: 10 pairs cost $9.80 + 2*$0.12495 = $10.04990
    net_arb = Decimal("10") - (Decimal("10") * Decimal("0.98")) - (Decimal("2") * total_10)
    assert net_arb == Decimal("-0.049900")

    # Makers pay 0 when taker_only=True
    assert sched.maker_fee_per_share(0.49) == 0.0

    # Boundary prices return 0
    assert sched.taker_fee_per_share(0.0) == 0.0
    assert sched.taker_fee_per_share(1.0) == 0.0

    # Higher exponent check
    sched2 = FeeScheduleModel(rate=0.10, exponent=2, taker_only=False)
    assert sched2.taker_fee_per_share_decimal("0.50") == Decimal("0.006250")
    assert sched2.maker_fee_per_share(0.50) == pytest.approx(0.00625)


def test_orderbook_normalizes_reversed_sdk_levels_and_walks_depth() -> None:
    # Simulate SDK 0.24.0 ordering: bids ascending, asks descending
    raw_bids = [
        {"price": "0.48", "size": "20"},
        {"price": "0.50", "size": "15"},
        SimpleNamespace(price="0.52", size="10"),
        {"price": "0.45", "size": "0"},  # zero-size filtered out
    ]
    raw_asks = [
        {"price": "0.60", "size": "30"},
        ("0.56", "10"),
        SimpleNamespace(price="0.54", size="10"),
    ]
    book = OrderBookSnapshot.from_levels(
        token_id="tok-yes",
        raw_bids=raw_bids,
        raw_asks=raw_asks,
        min_order_size=5.0,
        tick_size=0.01,
    )

    assert book.best_bid == pytest.approx(0.52)
    assert book.best_ask == pytest.approx(0.54)
    assert book.mid_price == pytest.approx(0.53)
    assert book.spread == pytest.approx(0.02)
    assert [lvl.price for lvl in book.bids] == [0.52, 0.50, 0.48]
    assert [lvl.price for lvl in book.asks] == [0.54, 0.56, 0.60]

    # Walk BUY 15 shares across 0.54 (10) and 0.56 (5) => notional = 5.40 + 2.80 = 8.20, vwap = 8.20/15
    sched = FeeScheduleModel(rate=0.05, exponent=1, taker_only=True)
    buy_quote = book.walk_buy_vwap(15.0, fee_schedule=sched)
    assert buy_quote.feasible is True
    assert buy_quote.reject_reason is None
    assert buy_quote.filled_shares == pytest.approx(15.0)
    assert buy_quote.notional_usd == pytest.approx(8.20)
    assert buy_quote.vwap_price == pytest.approx(8.20 / 15.0)
    assert buy_quote.worst_price == pytest.approx(0.56)
    expected_fee = sched.total_taker_fee(10.0, 0.54) + sched.total_taker_fee(5.0, 0.56)
    assert buy_quote.fee_usd == pytest.approx(expected_fee, rel=1e-12)
    expected_slippage_bps = ((8.20 / 15.0) - 0.54) / 0.54 * 10_000
    assert buy_quote.slippage_bps == pytest.approx(expected_slippage_bps, rel=1e-9)

    # Walk SELL 20 shares across 0.52 (10) and 0.50 (10) => notional = 5.20 + 5.00 = 10.20, vwap = 0.51
    sell_quote = book.walk_sell_vwap(20.0, fee_schedule=sched)
    assert sell_quote.feasible is True
    assert sell_quote.notional_usd == pytest.approx(10.20)
    assert sell_quote.vwap_price == pytest.approx(0.51)
    assert sell_quote.worst_price == pytest.approx(0.50)
    assert sell_quote.slippage_bps == pytest.approx((0.52 - 0.51) / 0.52 * 10_000, rel=1e-9)

    # Below min_order_size rejected
    small_buy = book.walk_buy_vwap(4.0, fee_schedule=sched)
    assert small_buy.feasible is False
    assert small_buy.reject_reason == "below_min_order_size"

    small_sell = book.walk_sell_vwap(2.0)
    assert small_sell.feasible is False
    assert small_sell.reject_reason == "below_min_order_size"

    # Insufficient depth rejected
    huge_buy = book.walk_buy_vwap(100.0)
    assert huge_buy.feasible is False
    assert huge_buy.reject_reason == "insufficient_ask_depth"

    # Walk BUY by notional reserves fees within max_usd budget
    notional_quote = book.walk_buy_notional(6.0, fee_schedule=sched)
    assert notional_quote.feasible is True
    assert notional_quote.notional_usd + notional_quote.fee_usd <= 6.0 + 1e-9
    assert notional_quote.filled_shares >= 5.0

    tiny_budget = book.walk_buy_notional(1.0, fee_schedule=sched)
    assert tiny_budget.feasible is False
    assert tiny_budget.reject_reason == "below_min_order_size"


def test_wallet_balances_proxy_detection() -> None:
    eoa = WalletBalances(
        wallet_address="0x1111111111111111111111111111111111111111",
        signer_address="0x1111111111111111111111111111111111111111",
        wallet_type=WalletType.EOA,
        pusd=100.0,
        usdce=50.5,
        usdc_native=25.25,
        pol=1.5,
    )
    assert eoa.is_proxy is False
    assert eoa.total_stablecoins_usd == pytest.approx(175.75)

    safe = WalletBalances(
        wallet_address="0x2222222222222222222222222222222222222222",
        signer_address="0x1111111111111111111111111111111111111111",
        wallet_type=WalletType.GNOSIS_SAFE,
    )
    assert safe.is_proxy is True


# ---------------------------------------------------------------------------
# 2. Security Tests (PBKDF2, Sessions, CSRF, Trusted-Proxy Rate Limiting)
# ---------------------------------------------------------------------------


async def test_pbkdf2_password_hashing_and_verification(tmp_path: Path) -> None:
    verifier = hash_password("SuperSecret!2026")
    parts = verifier.split("$")
    assert parts[0] == "pbkdf2_sha256"
    assert int(parts[1]) == DEFAULT_PBKDF2_ITERATIONS
    assert len(parts) == 4

    assert verify_password("SuperSecret!2026", verifier) is True
    assert await verify_password_async("SuperSecret!2026", verifier) is True
    assert verify_password("wrong-password", verifier) is False
    assert verify_password("SuperSecret!2026", "bad$format") is False
    assert verify_password("", verifier) is False
    with pytest.raises(ValueError):
        hash_password("shortcuts", iterations=599999)
    with pytest.raises(ValueError):
        resolve_password_verifier(verifier.replace("$600000$", "$599999$"), None)
    assert not verify_password("SuperSecret!2026", verifier.replace("$600000$", "$999999999999$"))

    # Ephemeral verifier resolution from plaintext
    ephemeral = resolve_password_verifier(None, "temp-pass-123")
    assert verify_password("temp-pass-123", ephemeral) is True

    # Session secret file created with 0600 permissions
    secret_file = tmp_path / "session.secret"
    secret = load_or_create_session_secret(secret_file)
    assert len(secret) == 64
    assert (secret_file.stat().st_mode & 0o777) == 0o600
    assert load_or_create_session_secret(secret_file) == secret

    assert mask_secret("short") == "****"
    assert mask_secret("sk-proj-1234567890abcd") == "****abcd"


def test_session_manager_rotation_revocation_ttl_and_csrf() -> None:
    mgr = SessionManager(
        b"test-session-secret-key-32-bytes!!",
        idle_ttl_seconds=60,
        absolute_ttl_seconds=180,
        secure_cookie=True,
    )

    rec1, cookie1 = mgr.create_session("admin", now=1000.0)
    assert mgr.verify_session_cookie(cookie1, now=1010.0) is not None
    # Tampered signature rejected
    assert mgr.verify_session_cookie(cookie1[:-1] + ("0" if cookie1[-1] != "0" else "1")) is None

    # CSRF token bound to session_id
    csrf1 = mgr.generate_csrf_token(rec1.session_id)
    assert mgr.verify_csrf_token(rec1.session_id, csrf1, now=1020.0) is True
    assert mgr.verify_csrf_token(rec1.session_id, "forged-token", now=1020.0) is False

    # Rotation on re-login invalidates previous session
    rec2, cookie2 = mgr.create_session("admin", previous_session_id=rec1.session_id, now=1020.0)
    assert rec2.session_id != rec1.session_id
    assert mgr.verify_session_cookie(cookie1, now=1025.0) is None
    assert mgr.verify_csrf_token(rec1.session_id, csrf1, now=1020.0) is False
    assert mgr.verify_csrf_token(rec2.session_id, csrf1, now=1020.0) is False
    csrf2 = mgr.generate_csrf_token(rec2.session_id)
    assert mgr.verify_csrf_token(rec2.session_id, csrf2, now=1020.0) is True

    assert not mgr.verify_csrf_token(rec2.session_id, "é", now=1020.0)
    assert not mgr.verify_session_cookie("é." + "a" * 64, now=1020.0)
    assert not mgr.verify_csrf_token(rec2.session_id, csrf2, now=1080.0)

    # Idle expiry enforced
    assert mgr.verify_session_cookie(cookie2, now=1020.0 + 61.0) is None

    # Explicit revocation
    rec3, cookie3 = mgr.create_session("admin", now=2000.0)
    assert mgr.revoke_session(rec3.session_id) is True
    assert mgr.verify_session_cookie(cookie3, now=2001.0) is None

    # Cookie flags
    flags = mgr.cookie_kwargs()
    assert flags["httponly"] is True
    assert flags["samesite"] == "strict"
    assert flags["secure"] is True
    assert flags["path"] == "/"


def test_session_secret_rejects_links_permissive_or_truncated_files(tmp_path: Path) -> None:
    path = tmp_path / "session.secret"
    path.write_text("a" * 64)
    path.chmod(0o644)
    with pytest.raises(PermissionError):
        load_or_create_session_secret(path)
    path.chmod(0o600)
    linked = tmp_path / "another.secret"
    linked.hardlink_to(path)
    with pytest.raises(PermissionError):
        load_or_create_session_secret(linked)
    linked.unlink()
    path.write_text("")
    with pytest.raises(ValueError):
        load_or_create_session_secret(path)
    assert not path.read_bytes()


def test_redaction_covers_fresh_exception_chain_http_queries_and_stack_info() -> None:
    secret = "actual-private-credential"
    try:
        try:
            raise ValueError(f"https://user:pass@test.invalid/key/{secret}")
        except ValueError as cause:
            raise RuntimeError("Bearer UnconfiguredToken9876") from cause
    except RuntimeError:
        record = logging.LogRecord(
            "uvicorn.access", logging.ERROR, __file__, 1, '%s - "%s %s HTTP/%s" %d',
            ("peer", "GET", "/api/log?key=private-query", "1.1", 500),
            sys.exc_info(), sinfo=f"stack {secret}",
        )
    assert RedactingLogFilter([secret]).filter(record)
    output = logging.Formatter().format(record)
    for value in (secret, "UnconfiguredToken9876", "private-query", "user:pass"):
        assert value not in output
    assert "RuntimeError" in output
    assert "short-token" not in sanitize_url("https://example.test/hook/short-token")
    assert "password" not in sanitize_url("https://login:password@example.test:bad/token")


async def test_login_rate_limiter_trusted_proxy_and_lockout() -> None:
    limiter = LoginRateLimiter(
        trusted_proxies=("127.0.0.1", "::1", "*"),  # wildcard must be ignored
        max_failures=3,
        window_seconds=60.0,
        lockout_seconds=120.0,
        max_concurrent_auth=2,
    )
    assert "*" not in limiter.trusted_proxies

    # Untrusted direct client spoofing X-Forwarded-For -> ignored!
    assert limiter.resolve_ip("203.0.113.9", "198.51.100.1") == "203.0.113.9"

    # Trusted proxy forwarding client IP -> honored!
    assert limiter.resolve_ip("127.0.0.1", "198.51.100.42") == "198.51.100.42"

    # Trusted proxy with spoofed left-hand header -> rightmost non-trusted IP selected!
    assert limiter.resolve_ip("127.0.0.1", "1.2.3.4, 198.51.100.42") == "198.51.100.42"

    # Sliding-window lockout
    ip = "198.51.100.42"
    assert limiter.check_allowed(ip, now=100.0) == (True, 0.0)
    limiter.record_failure(ip, now=100.0)
    limiter.record_failure(ip, now=110.0)
    assert limiter.check_allowed(ip, now=115.0)[0] is True
    limiter.record_failure(ip, now=120.0)

    allowed, retry_after = limiter.check_allowed(ip, now=130.0)
    assert allowed is False
    assert retry_after == pytest.approx(110.0)

    # Unlocks after lockout window expires
    assert limiter.check_allowed(ip, now=241.0) == (True, 0.0)

    # Concurrency guard works
    async with limiter.guard():
        pass


# ---------------------------------------------------------------------------
# 3. Config & Secret Redaction Tests
# ---------------------------------------------------------------------------


def test_config_secret_redaction_and_public_export(tmp_path: Path) -> None:
    priv_key = "0x" + "ab" * 32
    api_key = "sk-live-supersecret-api-token-9876"
    tg_token = "123456789:AAH_super_secret_telegram_token_xyz"
    rpc_url = "https://polygon-mainnet.g.alchemy.com/v2/my_secret_alchemy_key_12345"
    webhook = "https://discord.com/api/webhooks/999999/very_secret_webhook_token_abcdef"

    settings = Settings(
        _env_file=None,  # type: ignore[call-arg]
        data_dir=str(tmp_path),
        polymarket_private_key=SecretStr(priv_key),
        llm_primary_api_key=SecretStr(api_key),
        telegram_bot_token=SecretStr(tg_token),
        polygon_rpc_url=rpc_url,
        webhook_url=SecretStr(webhook),
    )

    assert settings.db_path == tmp_path / "polybot.sqlite3"
    assert settings.keystore_path == tmp_path / "wallet.json"

    # Public dict never exposes raw secrets or URL tokens
    pub = settings.to_public_dict()
    serialized = str(pub)
    assert priv_key not in serialized
    assert api_key not in serialized
    assert tg_token not in serialized
    assert "my_secret_alchemy_key_12345" not in serialized
    assert "very_secret_webhook_token_abcdef" not in serialized
    assert pub["readonly"]["llm_primary_api_key_masked"] == "****9876"

    # RedactingLogFilter scrubs formatted log messages, URLs, private keys, bearer headers
    unknown_priv_key = "0x" + "cd" * 32
    log_filter = RedactingLogFilter(settings.collect_secret_values())
    rec = logging.LogRecord(
        name="httpx",
        level=logging.INFO,
        pathname=__file__,
        lineno=1,
        msg="HTTP Request: POST %s key=%s raw_key=%s auth=%s tg=%s",
        args=(
            "https://polygon-mainnet.g.alchemy.com/v2/another_secret_rpc_token?api_key=xyz",
            priv_key,
            unknown_priv_key,
            f"Bearer {api_key}",
            f"https://api.telegram.org/bot{tg_token}/sendMessage",
        ),
        exc_info=None,
    )
    assert log_filter.filter(rec) is True
    final_msg = rec.getMessage()
    assert priv_key not in final_msg
    assert unknown_priv_key not in final_msg
    assert api_key not in final_msg
    assert tg_token not in final_msg
    assert "another_secret_rpc_token" not in final_msg
    assert "api_key=xyz" not in final_msg
    assert "[REDACTED]" in final_msg
    assert "[REDACTED_KEY]" in final_msg

    assert sanitize_url(rpc_url) == "https://polygon-mainnet.g.alchemy.com/v2/[REDACTED]"


# ---------------------------------------------------------------------------
# 4. Database Tests (WAL, Engine State Persistence, Atomic Withdrawals, Isolation)
# ---------------------------------------------------------------------------


async def test_database_pragmas_and_engine_state_persistence(tmp_path: Path) -> None:
    db_file = tmp_path / "polybot.sqlite3"
    db = Database(db_file, paper_starting_balance_usd=1250.0)
    await db.connect()

    pragmas = await db.get_pragmas()
    assert str(pragmas["journal_mode"]).lower() == "wal"
    assert int(pragmas["synchronous"]) == 2  # FULL
    assert int(pragmas["foreign_keys"]) == 1
    assert int(pragmas["busy_timeout"]) == 5000

    # Default seeded accounts isolated by mode
    paper_acct = await db.get_account(TradingMode.PAPER)
    live_acct = await db.get_account(TradingMode.LIVE)
    assert paper_acct["cash_usd"] == pytest.approx(1250.0)
    assert live_acct["cash_usd"] == pytest.approx(0.0)

    # Persist STOPPED state, close DB, reopen, verify STOPPED survives restart!
    await db.set_engine_state(EngineStateName.STOPPED, reason="Operator pressed Stop")
    await db.close()

    db2 = Database(db_file, paper_starting_balance_usd=1250.0)
    await db2.connect()
    try:
        state = await db2.get_engine_state()
        assert state["state"] == EngineStateName.STOPPED.value
        assert state["reason"] == "Operator pressed Stop"
        assert state["resumes_at"] is None
    finally:
        await db2.close()


async def test_old_event_log_is_preserved_outside_mode_scoped_views(tmp_path: Path) -> None:
    path = tmp_path / "old.sqlite3"
    with sqlite3.connect(path) as connection:
        connection.execute(
            """CREATE TABLE event_log(id INTEGER PRIMARY KEY, at TEXT, level TEXT,
               source TEXT, actor TEXT, message TEXT, data_json TEXT)"""
        )
        connection.execute("INSERT INTO event_log(id, message) VALUES(1, 'legacy')")
    connection.close()
    async with Database(path) as db:
        await db.log_event("info", "engine", "current", mode="paper")
        assert [r["message"] for r in await db.list_events()] == ["current", "legacy"]
        assert [r["message"] for r in await db.list_events(mode="paper")] == ["current"]
        assert not await db.list_events(mode="live")


async def test_other_tasks_never_read_an_uncommitted_resume(tmp_path: Path) -> None:
    async with Database(tmp_path / "polybot.sqlite3") as db:
        await db.set_engine_state("stopped")
        with pytest.raises(asyncio.CancelledError):
            async with db.write_tx() as conn:
                await conn.execute(
                    """UPDATE runtime_settings SET value_json='{"state":"running"}'
                       WHERE key='engine_state'"""
                )
                assert (await db.get_engine_state())["state"] == "running"
                observer = asyncio.create_task(db.get_engine_state())
                assert (await observer)["state"] == "stopped"
                raise asyncio.CancelledError
        assert (await db.get_engine_state())["state"] == "stopped"
        await db.set_engine_state("running")
        assert (await db.get_engine_state())["state"] == "running"


async def test_database_atomic_single_winner_withdrawal_claim(tmp_path: Path) -> None:
    async with Database(tmp_path / "polybot.sqlite3") as db:
        now = datetime.now(UTC)
        w = WithdrawalRecord(
            id="wd-001",
            mode=TradingMode.LIVE,
            token_symbol="USDC.e",
            token_address="0x2791Bca1f2de4661ED88A30C99A7a9449Aa84174",
            amount_usd=62.40,
            amount_raw="62400000",
            destination_address="0x3333333333333333333333333333333333333333",
            checks={"checksum_valid": True},
            status=WithdrawalStatus.PENDING,
            actor="admin",
            expires_at=now + timedelta(minutes=10),
        )
        await db.create_withdrawal(w)

        # Cross-mode claim must fail
        assert await db.claim_pending_withdrawal("wd-001", TradingMode.PAPER) is False

        # Three simultaneous confirms in the right mode -> exactly 1 succeeds!
        results = await asyncio.gather(
            db.claim_pending_withdrawal("wd-001", TradingMode.LIVE),
            db.claim_pending_withdrawal("wd-001", TradingMode.LIVE),
            db.claim_pending_withdrawal("wd-001", TradingMode.LIVE),
        )
        assert results.count(True) == 1
        assert results.count(False) == 2

        row = await db.get_withdrawal("wd-001")
        assert row is not None
        assert row["status"] == WithdrawalStatus.SENDING.value
        assert row["confirmed_at"] is not None

        # Expired withdrawal cannot be claimed
        w_exp = WithdrawalRecord(
            id="wd-expired",
            mode=TradingMode.LIVE,
            token_symbol="USDC.e",
            token_address="0x2791Bca1f2de4661ED88A30C99A7a9449Aa84174",
            amount_usd=10.0,
            amount_raw="10000000",
            destination_address="0x3333333333333333333333333333333333333333",
            checks={},
            status=WithdrawalStatus.PENDING,
            actor="admin",
            expires_at=now - timedelta(seconds=5),
        )
        await db.create_withdrawal(w_exp)
        assert await db.claim_pending_withdrawal("wd-expired", TradingMode.LIVE) is False


async def test_database_mode_isolation_llm_spend_exposure_and_tx_journal(tmp_path: Path) -> None:
    async with Database(tmp_path / "polybot.sqlite3") as db:
        # Mode-isolated action requests + mode switch closes old mode requests
        await db.create_action_request(
            ActionRequestRecord(
                id="req-paper-1",
                mode=TradingMode.PAPER,
                kind=ActionRequestKind.PROFIT_AVAILABLE,
                title="Paper profit ready",
                amount_usd=75.0,
            )
        )
        await db.create_action_request(
            ActionRequestRecord(
                id="req-live-1",
                mode=TradingMode.LIVE,
                kind=ActionRequestKind.ADD_GAS,
                title="Low POL",
            )
        )
        assert len(await db.list_open_action_requests(TradingMode.PAPER)) == 1
        assert len(await db.list_open_action_requests(TradingMode.LIVE)) == 1

        closed = await db.close_open_requests_for_mode_switch(TradingMode.PAPER)
        assert closed == 1
        assert len(await db.list_open_action_requests(TradingMode.PAPER)) == 0
        assert len(await db.list_open_action_requests(TradingMode.LIVE)) == 1

        # Exposure queries by event & category
        await db.upsert_position(
            PositionRecord(
                id="pos-1",
                mode=TradingMode.PAPER,
                market_id="m1",
                condition_id="c1",
                event_id="evt-election",
                category="politics",
                market_slug="m1-slug",
                question="Will X happen?",
                outcome=OutcomeSide.YES,
                token_id="t1",
                settlement_route=SettlementRoute.V2_EXCHANGE_V3,
                shares=50.0,
                avg_entry_price=0.50,
                current_bid=0.52,
                cost_basis_usd=25.0,
            )
        )
        await db.upsert_position(
            PositionRecord(
                id="pos-2",
                mode=TradingMode.PAPER,
                market_id="m2",
                condition_id="c2",
                event_id="evt-election",
                category="politics",
                market_slug="m2-slug",
                question="Will Y happen?",
                outcome=OutcomeSide.NO,
                token_id="t2",
                shares=40.0,
                avg_entry_price=0.50,
                current_bid=0.49,
                cost_basis_usd=20.0,
            )
        )
        assert await db.get_event_exposure_usd(TradingMode.PAPER, "evt-election") == pytest.approx(45.0)
        assert await db.get_category_exposure_usd(TradingMode.PAPER, "politics") == pytest.approx(45.0)
        assert await db.get_event_exposure_usd(TradingMode.LIVE, "evt-election") == pytest.approx(0.0)

        # Daily LLM spend & call accounting
        today = datetime.now(UTC).strftime("%Y-%m-%d")
        await db.insert_ai_decision(
            DecisionRecord(
                mode=TradingMode.PAPER,
                market_id="m1",
                question="Will X happen?",
                market_price_yes=0.50,
                raw_ai_prob_yes=0.65,
                calibrated_ai_prob_yes=0.60,
                confidence=0.80,
                net_edge=0.08,
                recommended_action="BUY_YES",
                provider_name="openai_compat",
                model_name="gpt-4o-mini",
                prompt_tokens=1200,
                completion_tokens=200,
                estimated_cost_usd=0.015,
            )
        )
        await db.insert_ai_decision(
            DecisionRecord(
                mode=TradingMode.PAPER,
                market_id="m2",
                question="Will Y happen?",
                market_price_yes=0.40,
                recommended_action="SKIP",
                skip_code="low_edge",
                provider_name="openai_compat",
                model_name="gpt-4o-mini",
                prompt_tokens=1000,
                completion_tokens=150,
                estimated_cost_usd=0.010,
            )
        )
        spend, calls = await db.get_daily_llm_spend_and_calls(TradingMode.PAPER, day_utc=today)
        assert spend == pytest.approx(0.025)
        assert calls == 2

        # chain_tx_journal enforces UNIQUE(chain_id, signer_address, nonce)
        signer = "0x1111111111111111111111111111111111111111"
        await db.record_chain_tx(
            tx_id="tx-1",
            mode=TradingMode.LIVE,
            kind="withdraw",
            chain_id=137,
            signer_address=signer,
            nonce=7,
            status="signed",
        )
        with pytest.raises(sqlite3.IntegrityError):
            await db.record_chain_tx(
                tx_id="tx-2-dup-nonce",
                mode=TradingMode.LIVE,
                kind="withdraw",
                chain_id=137,
                signer_address=signer,
                nonce=7,
                status="reserved",
            )
        assert await db.get_highest_journal_nonce(137, signer) == 7

        # Telegram update deduplication
        assert await db.mark_telegram_update_processed(10001) is True
        assert await db.mark_telegram_update_processed(10001) is False

        # Equity curve downsampling & event_log pruning
        base_time = datetime.now(UTC) - timedelta(hours=1)
        for i in range(10):
            await db.record_equity_snapshot(
                TradingMode.PAPER,
                cash_usd=1000.0 + i,
                positions_usd=0.0,
                total_equity_usd=1000.0 + i,
                created_at=base_time + timedelta(minutes=i),
            )
        curve = await db.get_equity_curve(TradingMode.PAPER, range_key="24h", max_points=5)
        assert len(curve) == 5
        assert curve[0]["total_equity_usd"] == pytest.approx(1000.0)
        assert curve[-1]["total_equity_usd"] == pytest.approx(1009.0)

        await db.log_event("INFO", "engine", "recent event")
        await db.log_event(
            "INFO",
            "engine",
            "ancient event",
            at=datetime.now(UTC) - timedelta(days=45),
        )
        pruned = await db.prune_old_events(retention_days=30)
        assert pruned == 1
        assert len(await db.list_events()) == 1
