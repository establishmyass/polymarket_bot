"""Stage 1 contracts, additive upgrades and risk accounting. No live credentials or trades."""

import json
import logging
import sqlite3
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from pydantic import ValidationError

from polybot.config import SLOTS, RedactingLogFilter, Settings
from polybot.db import Database
from polybot.models import (
    AccountReadiness,
    ConnectionMode,
    DecisionRecord,
    EnsembleForecastSummary,
    EnsembleRoleVote,
    GeoblockMode,
    MarketCandidate,
    OrderRecord,
    PositionRecord,
    PromotionGateReport,
    TradingMode,
)
from polybot.runtime_settings import changes_for
from polybot.strategy.quant import compute_brier_scores, is_daily_loss_breached
from tests.test_web_cli_deploy import FRIEND, FUNDER, make_settings, running, sign_in

MIDNIGHT = datetime(2026, 12, 16, tzinfo=UTC)


def lot(**changes) -> PositionRecord:
    return PositionRecord(**({
        "id": "lot", "mode": "paper", "market_id": "m1", "condition_id": "c1",
        "market_slug": "btc", "question": "Above the threshold?", "risk_factor": "BTC",
        "outcome": "YES", "token_id": "token", "shares": 200, "current_bid": 0.80,
        "cost_basis_usd": 80, "opened_at": MIDNIGHT - timedelta(days=2),
    } | changes))


async def test_carried_lot_uses_midnight_mark_and_in_transaction_latest_bid(tmp_path: Path):
    path = tmp_path / "ledger.db"
    before = MIDNIGHT - timedelta(seconds=1)
    async with Database(path) as db:
        await db.update_account_balances("paper", cash_usd=920)
        await db.upsert_position(lot())
        assert await db.daily_pnl_usd("paper", now=before) == 80  # legacy fallback
        await db.record_equity_snapshot(
            "paper", cash_usd=920, positions_usd=160, total_equity_usd=1080, created_at=before,
        )
    async with Database(path) as db:
        await db.upsert_position(lot(current_bid=0.49))
        async with db.write_tx():
            # Reservation checks run before the next wallet snapshot, inside an existing transaction.
            loss = await db.daily_pnl_usd("paper", now=MIDNIGHT)
            assert loss == -62
            assert is_daily_loss_breached(loss, Settings())[0]
        await db.record_equity_snapshot(
            "paper", cash_usd=920, positions_usd=98, total_equity_usd=1018, created_at=MIDNIGHT,
        )
        assert (await db.get_equity_curve("paper", range_key="all"))[-1]["daily_pnl_usd"] == -62
        assert await db.get_daily_pnl_usd("paper", now=before) == 0
        assert await db.get_daily_pnl_usd("paper", now=MIDNIGHT) == -62
        assert await db.get_daily_pnl_usd("live", now=MIDNIGHT) == 0
        tomorrow = MIDNIGHT + timedelta(days=1)
        await db.record_nav_checkpoint("paper", 1018, now=tomorrow)
        metrics = await db.get_daily_nav_risk_metrics("paper", now=tomorrow)
        assert metrics["daily_pnl_usd"] == 0
        assert metrics["peak_drawdown_usd"] == 62


async def test_external_flows_shift_peak_and_never_count_as_profit():
    async with Database(":memory:") as db:
        # Midnight UTC is still the previous calendar day in Chicago.
        local = datetime.fromisoformat("2026-12-15T18:00:00-06:00")
        await db.record_nav_checkpoint("canary", 80, 80, now=local)
        await db.record_nav_checkpoint("canary", 84, now=MIDNIGHT)
        await db.record_nav_checkpoint("canary", 99, 15, now=MIDNIGHT)
        await db.record_nav_checkpoint("canary", 76, -20, now=MIDNIGHT)
        m = await db.get_daily_nav_risk_metrics("canary", now=MIDNIGHT)
        assert m["utc_date"] == "2026-12-16" and m["opening_nav_usd"] == 0
        assert m["net_external_flows_usd"] == 75
        assert m["daily_pnl_usd"] == 1 and m["peak_drawdown_usd"] == 3
        m = await db.get_daily_nav_risk_metrics("canary", 74, now=MIDNIGHT)
        assert m["daily_pnl_usd"] == -1 and m["peak_drawdown_usd"] == 5
        assert await db.get_daily_pnl_usd(mode="canary", now=MIDNIGHT) == 1
        tomorrow = MIDNIGHT + timedelta(days=1)
        await db.record_nav_checkpoint("canary", 81, 5, now=tomorrow)
        m = await db.get_daily_nav_risk_metrics("canary", now=tomorrow)
        assert m["opening_nav_usd"] == 76 and m["daily_pnl_usd"] == 0
        assert m["peak_drawdown_usd"] == 3
        with pytest.raises(ValueError):
            await db.record_nav_checkpoint("canary", 90, now=MIDNIGHT)
        with pytest.raises(ValueError):
            await db.record_nav_checkpoint("canary", float("inf"), now=tomorrow)


async def test_wallet_snapshots_reconcile_pending_and_cumulative_flows_once():
    async with Database(":memory:") as db:
        for index, (cash, flows, pnl) in enumerate([(1000, 0, 0), (1040, 50, -10), (1020, 30, -10)]):
            now = MIDNIGHT + timedelta(seconds=index)
            await db.update_account_balances("paper", cash_usd=cash, net_flows_usd=flows)
            assert await db.daily_pnl_usd("paper", now=now) == pnl
            await db.record_equity_snapshot(
                "paper", cash_usd=cash, positions_usd=0, total_equity_usd=cash,
                net_flows_usd=flows, created_at=now,
            )
            assert await db.daily_pnl_usd("paper", now=now) == pnl
        assert (await db.get_daily_nav_risk_metrics("paper", now=now))["peak_drawdown_usd"] == 10


async def test_paper_balance_change_is_a_flow_after_wallet_sync(tmp_path: Path):
    async with running(make_settings(tmp_path)) as (app, _):
        rt = app.state.rt
        await rt.db.record_equity_snapshot(
            "paper", cash_usd=1000, positions_usd=0, total_equity_usd=1000,
        )
        await rt.store.save(changes_for(rt.settings, {"paper_starting_balance_usd": 500}))
        metrics = await rt.db.get_daily_nav_risk_metrics("paper")
        assert metrics["current_nav_usd"] == 500
        assert metrics["daily_pnl_usd"] == metrics["peak_drawdown_usd"] == 0


async def test_label_trades_skips_and_fractional_payouts_without_rewriting_scores():
    vote = EnsembleRoleVote(
        role="reviewer", provider="claude_oauth", model="test", p_raw=0.6, confidence=0.7,
        cited_source_ids=[2], rule_veto=True,
    )
    panel = EnsembleForecastSummary(
        rules_hash="rev", p_extremized=0.62, p_market_mid=0.5, p_blended=0.536,
        disagreement_std=0, role_votes=[vote], abstain_code="rule_veto",
    )
    async with Database(":memory:") as db:
        decision = DecisionRecord(
            mode="shadow", market_id="m1", condition_id="c1", question="Yes?",
            market_price_yes=0.5, calibrated_ai_prob_yes=0.536, ensemble=panel,
        )
        skipped = await db.insert_ai_decision(decision)
        traded = await db.insert_ai_decision(decision.model_copy(update={
            "mode": TradingMode.PAPER, "recommended_action": "BUY_YES", "condition_id": "",
        }))
        other = await db.insert_ai_decision(decision.model_copy(update={"condition_id": "c2"}))
        existing = await db.insert_ai_decision(decision.model_copy(update={"resolved_yes": 0}))
        count = await db.update_decision_resolution(
            market_id="m1", condition_id="c1", resolved_yes=True, payout_ratio=1.0,
            uma_state="resolved", resolved_at=MIDNIGHT,
        )
        assert count == 2
        for key in (traded, skipped):
            row = await db.get_ai_decision(key)
            assert row["resolved_yes"] == row["payout_ratio"] == 1
            assert row["uma_state"] == "resolved" and row["resolved_at"] == MIDNIGHT.isoformat()
            assert row["rules_hash"] == "rev" and row["p_blended"] == 0.536
            assert row["disagreement_std"] == 0 and row["abstain_code"] == "rule_veto"
            assert json.loads(row["ensemble_json"])["role_votes"][0]["cited_source_ids"] == [2]
        assert (await db.get_ai_decision(existing))["resolved_yes"] == 0
        assert (await db.get_ai_decision(other))["resolved_at"] is None
        assert await db.update_decision_resolution(condition_id="c2", payout_ratio=0.5) == 1
        assert await db.update_decision_resolution(market_id="m1", resolved_yes=0) == 0
        fractional = await db.get_ai_decision(other)
        assert fractional["resolved_yes"] is None and fractional["payout_ratio"] == 0.5
        assert compute_brier_scores([fractional])["resolved_count"] == 0
        for invalid in ({"resolved_yes": 0}, {"market_id": "m1", "payout_ratio": 1.5},
                        {"market_id": "m1", "resolved_yes": 1, "payout_ratio": 0}):
            with pytest.raises(ValueError):
                await db.update_decision_resolution(**invalid)


async def test_factor_includes_only_open_lots_and_buy_reservations():
    async with Database(":memory:") as db:
        await db.upsert_position(lot())
        await db.upsert_position(lot(id="sold", status="closed"))
        await db.upsert_position(lot(id="other", risk_factor="FED"))
        for status, side in (("partial", "BUY"), ("cancelled", "BUY"), ("open", "SELL")):
            await db.create_order(OrderRecord(
                id=status, client_intent_id=status, mode="paper", market_id="m2",
                token_id="42", outcome="NO", side=side, price=0.4, requested_size=20,
                status=status, reserved_usd=4, risk_factor="BTC",
            ))
        assert await db.get_factor_exposure_usd("BTC", mode="paper") == 84
        assert await db.get_factor_exposure_usd("BTC", mode="shadow") == 0


async def test_additive_migration_preserves_legacy_rows_and_can_reopen(tmp_path: Path):
    path = tmp_path / "v020.db"
    with sqlite3.connect(path) as conn:
        conn.executescript("""
            CREATE TABLE ai_decisions(id INTEGER PRIMARY KEY, mode TEXT, market_id TEXT,
                                      created_at TEXT, resolved_yes INTEGER);
            INSERT INTO ai_decisions VALUES(1, 'paper', 'legacy', '2026-12-10', NULL);
            CREATE TABLE positions(id TEXT PRIMARY KEY, mode TEXT, status TEXT, event_id TEXT, market_id TEXT);
            INSERT INTO positions VALUES('p', 'paper', 'open', 'e', 'm');
            CREATE TABLE orders(id TEXT PRIMARY KEY, mode TEXT, status TEXT, exchange_order_id TEXT, decision_id INTEGER, created_at TEXT);
            INSERT INTO orders VALUES('o', 'paper', 'open', NULL, 1, NULL);
        """)
    conn.close()
    async with Database(path) as db:
        assert (await db.get_position("p"))["risk_factor"] == "uncategorized"
        assert (await db.list_orders("paper"))[0]["risk_factor"] == "uncategorized"
        assert await db.update_decision_resolution(market_id="legacy", resolved_yes=0) == 1
    async with Database(path) as db:
        assert (await db.get_ai_decision(1))["payout_ratio"] == 0
        tables = await db.conn.execute_fetchall("SELECT name FROM sqlite_master WHERE type='table'")
        assert {r[0] for r in tables} >= {
            "account_profiles", "session_grants", "market_rule_versions", "nav_checkpoints",
            "order_markouts", "promotion_gate_runs",
        }
        for table in ("account_profiles", "session_grants"):
            columns = await db.conn.execute_fetchall(f"PRAGMA table_info({table})")
            assert not any("secret" in r["name"] or "private_key" in r["name"] for r in columns)
        for mode in TradingMode:
            assert (await db.get_account(mode))["cash_usd"] == (0 if mode.uses_real_funds else 1000)


def test_paper_defaults_and_three_independent_provider_slots():
    s = Settings()
    assert s.trading_mode == TradingMode.PAPER and s.connection_mode == ConnectionMode.OBSERVE
    assert s.enforce_shadow_promotion_gate and not s.enable_ensemble_panel
    assert (s.promotion_min_shadow_days, s.promotion_min_resolved_clusters) == (7, 30)
    assert s.platt_extremize_alpha == 1.25 and s.market_blend_weight_ai == 0.30
    assert not s.ai_provider("tertiary").enabled
    assert not AccountReadiness().can_buy and AccountReadiness().geoblock_mode == GeoblockMode.UNKNOWN
    assert not PromotionGateReport().eligible_for_canary
    market = MarketCandidate(
        market_id="m", condition_id="c", question="Yes?", slug="m",
        yes_token_id="1", no_token_id="2", yes_price=0.5, no_price=0.5,
    )
    assert market.risk_factor == "uncategorized" and market.dispute_hazard == 0.01
    assert not market.rules_hash and not market.description and not market.itode_enabled
    providers = ["codex_oauth", "claude_oauth", "antigravity_oauth"]
    s = Settings(
        llm_provider=providers[0], llm_fallback_provider=providers[1],
        tertiary_llm_provider=providers[2], enable_ensemble_panel=True,
    )
    assert [s.ai_provider(slot).provider for slot in SLOTS] == providers
    assert not any(s.ai_configured(slot) for slot in SLOTS)
    s._signed_in.update(providers)
    assert all(s.ai_configured(slot) for slot in SLOTS)
    api = Settings(tertiary_llm_provider="gemini", tertiary_llm_api_key="third-model-key")
    assert api.ai_configured("tertiary") and not api.ai_configured("primary")
    saved = changes_for(s, {
        "tertiary_llm_provider": "openai_compat", "tertiary_llm_model": "other",
        "tertiary_llm_base_url": "https://example.org/v1", "tertiary_llm_api_key": "custom-key",
    })
    third = saved["tertiary"]
    assert third.model == "other" and third.api_key.get_secret_value() == "custom-key"
    with pytest.raises(ValueError, match="re-enter"):
        changes_for(Settings(tertiary=third), {"tertiary_llm_base_url": "https://example.com/v1"})


async def test_v2_and_third_model_secrets_stay_encrypted_and_redacted(tmp_path: Path):
    credentials = {
        "session_private_key": "0x" + "3a" * 32,
        "relayer_api_key": "relayer-value-1111",
        "builder_api_key": "builder-key-2222",
        "builder_api_secret": "builder-secret-3333",
        "builder_api_passphrase": "builder-pass-4444",
        "tertiary_llm_api_key": "third-key-5555",
    }
    changes = credentials | {
        "connection_mode": "session_key", "holder_address": FUNDER,
        "owner_address": FRIEND, "relayer_api_key_address": FRIEND, "builder_code": "test",
        "enable_ensemble_panel": True, "market_blend_weight_ai": 0.25,
        "enable_structural_scanner": True, "enable_endgame_data_bonds": True,
        "canary_max_bankroll_usd": 75, "promotion_min_resolved_clusters": 40,
    }
    nested = "third-saved-provider-6666"
    async with running(make_settings(tmp_path)) as (app, client):
        csrf = await sign_in(client)
        saved = await client.put("/api/settings", headers=csrf, json={"changes": changes})
        assert saved.status_code == 200, saved.text
        third = await client.put("/api/settings", headers=csrf, json={"changes": {
            "tertiary": {"provider": "gemini", "enabled": True, "api_key": nested},
        }})
        assert third.status_code == 200
        db = app.state.rt.db
        values = [*credentials.values(), nested]
        text = " ".join(values)
        record = logging.LogRecord("test", logging.INFO, "", 0, "keys %s", (text,), None)
        assert db.redactor.filter(record)
        await db.log_event("warning", "test", text)
        shown = await client.get("/api/settings")
        assert shown.json()["providers"]["tertiary"]["configured"]
        assert shown.json()["providers"]["tertiary"]["api_key"] == {"configured": True}
        assert shown.json()["secrets"]["tertiary_llm_api_key"] == {"configured": True}
        assert shown.json()["secrets"]["session_private_key"] == {"configured": True}
        events = await client.get("/api/log")
        public = saved.text + third.text + shown.text + events.text + record.getMessage()
        envelopes = await db.conn.execute_fetchall("SELECT key, envelope FROM runtime_secrets")
        assert {row["key"] for row in envelopes} >= {*credentials, "tertiary"}
        for raw in values:
            assert raw not in public
            for file in app.state.rt.settings.data_path.glob("polybot.sqlite3*"):
                assert raw.encode() not in file.read_bytes()
        for field, raw in credentials.items():
            assert raw not in RedactingLogFilter().scrub_text(f"{field.upper()}={raw}")
    async with running(make_settings(tmp_path)) as (app, _):
        s = app.state.rt.settings
        for field, raw in credentials.items():
            assert getattr(s, field).get_secret_value() == raw
        assert s.ai_provider("tertiary").api_key.get_secret_value() == nested
        assert s.connection_mode == ConnectionMode.SESSION_KEY
        assert s.owner_address == FRIEND and s.holder_address == FUNDER
        assert s.enable_ensemble_panel and s.enable_structural_scanner and s.enable_endgame_data_bonds
        assert s.market_blend_weight_ai == 0.25 and s.canary_max_bankroll_usd == 75
        assert s.promotion_min_resolved_clusters == 40


def test_canary_risk_ceilings_and_wallet_permissions():
    s = Settings(trading_mode="canary")
    limits = {
        "canary_max_bankroll_usd": 100, "canary_max_order_risk_usd": 5,
        "canary_daily_loss_limit_usd": 2, "canary_max_drawdown_usd": 5,
        "canary_max_open_positions": 1,
    }
    for name, cap in limits.items():
        assert getattr(s, name) == cap
        for invalid in (0, cap + 1):
            with pytest.raises(ValidationError):
                Settings(**{name: invalid})
            with pytest.raises(ValidationError):
                changes_for(s, {name: invalid})
    assert s.daily_loss_limit(100) == 2
    assert Settings(trading_mode="canary", max_daily_loss_pct=0.01).daily_loss_limit(100) == 1
    state = dict(current_nav_usd=100, daily_pnl_usd=0, peak_drawdown_usd=0,
                 open_positions=0, working_orders=0)
    assert s.canary_order_risk_limit(**state) == 2
    assert s.canary_order_risk_limit(**(state | {"daily_pnl_usd": 4})) == 5
    assert s.canary_order_risk_limit(**(state | {"peak_drawdown_usd": 4.5})) == 0.5
    for key, value in (("current_nav_usd", 101), ("daily_pnl_usd", -2), ("open_positions", 1),
                       ("working_orders", 1), ("peak_drawdown_usd", 5), ("daily_pnl_usd", float("nan"))):
        assert s.canary_order_risk_limit(**(state | {key: value})) == 0
    for mode in ("canary", "live"):
        with pytest.raises(ValueError, match="Switch to paper"):
            changes_for(Settings(trading_mode=mode), {"session_private_key": "new-secret-key"})
    with pytest.raises(ValueError):
        changes_for(Settings(), {"holder_address": "wrong"})
