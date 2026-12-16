"""Stage 2C: V2 account wizard, Universal Bridge card, three-model panel, promotion gate and CLI.

Everything runs against the web layer's own fallbacks or a fake engine. Nothing signs or trades.
"""

from __future__ import annotations

import contextlib
import fcntl
import json
import os
import re
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest
from eth_account import Account
from eth_utils import to_checksum_address
from polymarket._internal.environment import PRODUCTION_CONFIG
from polymarket._internal.wallet import derive_beacon_deposit_wallet_address

from polybot.config import RedactingLogFilter, Settings
from polybot.db import Database
from polybot.models import (
    ConnectionMode,
    GeoblockMode,
    PromotionGateReport,
    SessionGrantEvidence,
    WalletType,
    utc_now,
)
from polybot.runtime_settings import RuntimeStore
from polybot.security import load_or_create_session_secret
from polybot.web.account import (
    REGION_WORDS,
    SESSION_ONLY,
    fallback_readiness,
    region,
    signer_address,
)
from polybot.web.api import TradeRefused, startup_mode
from polybot.web.app import STATIC, create_app
from polybot.web.promotion import evaluate_gate
from tests.test_web_cli_deploy import (
    FRIEND,
    PASSWORD,
    PEER,
    FakeTrader,
    first_event,
    make_settings,
    run_cli,
    sign_in,
)

OWNER = to_checksum_address("0x" + "4e" * 20)
HOLDER = derive_beacon_deposit_wallet_address(OWNER, PRODUCTION_CONFIG.wallet_derivation)
BRIDGED = to_checksum_address("0x" + "b1" * 20)
SIGNER_KEY = "0x" + "11" * 32
SIGNER = Account.from_key(SIGNER_KEY).address


@contextlib.asynccontextmanager
async def serve(settings: Settings, trader: type | None = None) -> AsyncIterator[tuple[Any, httpx.AsyncClient]]:
    app = create_app(settings, trader_factory=trader)
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app, client=PEER)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as client:
            yield app, client


def evidence(holder: str, signer: str, *, days: int = 30, verified: bool = True) -> dict[str, Any]:
    now = utc_now()
    return SessionGrantEvidence(
        holder_address=holder, signer_address=signer, owner_address=OWNER, scopes=("CLOB",),
        valid_until=now + timedelta(days=days), verified_at=now if verified else None, registry_active=verified,
    ).model_dump(mode="json")


class V2Trader(FakeTrader):
    """The optional hooks Stage 3 wires to BotTrader: grant checks and the Universal Bridge."""

    async def wallet(self) -> dict[str, Any]:
        return await super().wallet() | {"address": self.rt.settings.holder_address, "wallet_type": "deposit_wallet"}

    async def verify_session_grant(self, holder: str, signer: str, owner: str) -> dict[str, Any]:
        return evidence(holder, signer)

    async def authorize_session(self, *, owner_credential: Any, holder: str, signer: str, verify_only: bool) -> dict[str, Any]:
        self.credential = owner_credential.get_secret_value()
        return evidence(holder, signer, days=7)

    async def get_bridge_deposit_instructions(self, holder: str, chain_id: str, token_address: str) -> dict[str, Any]:
        return {"holder_address": holder, "addresses": {"evm": BRIDGED}, "note": "Arrives as pUSD."}


class SignerBridge(V2Trader):
    async def get_bridge_deposit_instructions(self, holder: str, chain_id: str, token_address: str) -> dict[str, Any]:
        return {"holder_address": holder, "addresses": {"evm": signer_address(self.rt.settings)}}


class ArmingTrader(FakeTrader):
    async def arm_canary(self, report: PromotionGateReport, *, actor: str) -> int:
        self.armed = (report, actor)
        return await self.switch_mode("canary", actor=actor)


async def assert_no_leak(app: Any, client: httpx.AsyncClient, secrets: list[str]) -> None:
    """GET bodies, the event stream and the log: none of them may carry a secret."""
    _, event = await first_event(app, client.cookies["polybot_session"])
    paths = ("/api/settings", "/api/account", "/api/overview", "/api/log", "/api/promotion/status", "/api/account/bridge/assets")
    bodies = [json.dumps(event), *[(await client.get(p)).text for p in paths]]
    for secret in secrets:
        assert all(secret not in body for body in bodies), "a secret reached the browser"


async def test_provider_echoes_are_scrubbed_in_error_decisions_sse_and_logs(tmp_path: Path, monkeypatch) -> None:
    secrets = {
        "session_private_key": SIGNER_KEY, "relayer_api_key": "dummy-relay-1111",
        "builder_api_key": "dummy-builder-2222", "builder_api_secret": 'dummy-"secret-3333',
        "builder_api_passphrase": "dummy-pass-4444", "tertiary_llm_api_key": "dummy-third-5555",
    }
    monkeypatch.setenv("WALLET_KEYSTORE_PASSWORD", "dummy-wallet-6666")
    monkeypatch.setenv("ADMIN_PASSWORD_HASH", "dummy-admin-7777")
    settings = make_settings(tmp_path, **secrets)
    values = [*secrets.values(), SIGNER_KEY[2:], "dummy-wallet-6666", "dummy-admin-7777",
              settings.dashboard_password_hash.get_secret_value()]
    echo = "external provider echoed " + " ".join(values)
    async with serve(settings, FakeTrader) as (app, client):
        csrf = await sign_in(client)
        rt = app.state.rt
        did = await rt.db.insert_ai_decision({
            "mode": "paper", "market_id": "m1", "question": echo, "market_price_yes": 0.5,
            "rationale": {"why_bullets": [{"text": echo, "sources": []}]},
        })
        await rt.db.log_event("ERROR", "fixture", echo, data={"error": echo})
        async def refused(_name):
            raise TradeRefused(echo)
        rt.trader.test_connection = refused
        err = await client.post("/api/health/test", headers=csrf, json={"name": "fixture"})
        assert err.status_code == 409
        detail = (await client.get(f"/api/decisions/{did}")).json()
        _, event = await first_event(app, client.cookies["polybot_session"])
        for result in (detail, event, err.json(), await rt.db.list_events()):
            for value in values:
                assert value not in str(result), "credential echoed in client response or event log"
        await assert_no_leak(app, client, values)
    for name in ("wallet_keystore_password", "admin_password_hash", "dashboard_password_hash", "owner_credential"):
        assert "must-stay-private" not in RedactingLogFilter().scrub_text(f"{name}=must-stay-private")
    env = {k.upper(): v for k, v in secrets.items()}
    env.update(DATA_DIR=str(tmp_path / "data"), DASHBOARD_PASSWORD_HASH=values[-1])
    for cmd in ("account-status", "doctor"):
        run = run_cli(cmd, "--offline", "--json", cwd=tmp_path, env=env)
        assert run.returncode == 0
        assert all(s not in str(json.loads(run.stdout)) + run.stderr for s in values)


async def seed_shadow_record(db: Database, clusters: int = 40, *, profit: float = 100.0) -> None:
    """Ten days of resolved shadow forecasts that beat the market, and a profitable shadow account."""
    start = datetime(2026, 11, 1, tzinfo=UTC)
    for i in range(clusters):
        await db.insert_ai_decision({
            "mode": "shadow", "market_id": f"m{i}", "event_id": f"e{i}", "question": f"Question {i}?",
            "market_price_yes": 0.5, "calibrated_ai_prob_yes": 0.8 + (i % 3) * 0.05, "resolved_yes": 1,
            "created_at": start + timedelta(days=i % 10),
        })
    async with db.write_tx() as conn:
        await conn.execute("UPDATE accounts SET cash_usd = cash_usd + ? WHERE mode = 'shadow'", (profit,))


# --- Session signer, wizard and secrets ------------------------------------------------------


async def test_session_signer_is_encrypted_and_only_its_address_leaves(tmp_path: Path) -> None:
    async with serve(make_settings(tmp_path)) as (app, client):
        csrf = await sign_in(client)
        r = await client.post("/api/account/session-signer", headers=csrf)
        assert r.status_code == 200 and set(r.json()) == {"address", "created"} and r.json()["created"] is True
        address = r.json()["address"]
        key = app.state.rt.settings.session_private_key.get_secret_value()
        assert Account.from_key(key).address == address == to_checksum_address(address)
        assert (await client.post("/api/account/session-signer", headers=csrf)).json() == {"address": address, "created": False}
        rows = await app.state.rt.db.conn.execute_fetchall("SELECT envelope FROM runtime_secrets WHERE key = 'session_private_key'")
        assert len(rows) == 1 and key.removeprefix("0x").encode() not in bytes(rows[0]["envelope"])
        assert (await client.get("/api/settings")).json()["secrets"]["session_private_key"] == {"configured": True}
        assert (await client.get("/api/account")).json()["signer_address"] == address
        await assert_no_leak(app, client, [key, key.removeprefix("0x")])
    async with serve(make_settings(tmp_path)) as (app, client):  # a restart decrypts the same signer
        csrf = await sign_in(client)
        assert (await client.post("/api/account/session-signer", headers=csrf)).json() == {"address": address, "created": False}


async def test_relayer_and_builder_credentials_are_write_only(tmp_path: Path) -> None:
    secrets = {
        "relayer_api_key": "relayer-" + "k" * 24, "builder_api_key": "builder-key-" + "b" * 16,
        "builder_api_secret": "builder-secret-" + "s" * 16, "builder_api_passphrase": "builder-pass-" + "p" * 16,
    }
    async with serve(make_settings(tmp_path)) as (app, client):
        csrf = await sign_in(client)
        changes = {"connection_mode": "relayer_account", "holder_address": HOLDER, "relayer_api_key_address": OWNER, **secrets}
        r = await client.put("/api/settings", headers=csrf, json={"changes": changes})
        assert r.status_code == 200, r.text
        assert all(v not in r.text for v in secrets.values())
        view = (await client.get("/api/account")).json()
        assert view["configured"] == dict.fromkeys(["builder_api_key", "builder_api_passphrase", "builder_api_secret", "relayer_api_key"], True) | {"session_private_key": False}
        assert view["connection_mode"] == "relayer_account" and view["relayer_api_key_address"] == OWNER
        own = await client.post("/api/withdrawals", headers=csrf, json={"to": HOLDER, "amount": "1"})
        assert own.status_code == 422 and "own address" in own.json()["detail"]
        await assert_no_leak(app, client, list(secrets.values()))
        # Builder provisioning needs the engine; the web layer never invents a Deposit Wallet.
        await client.put("/api/settings", headers=csrf, json={"changes": {"connection_mode": "builder_bot"}})
        assert (await client.post("/api/account/provision", headers=csrf)).status_code == 503


async def test_session_key_wizard_records_then_the_engine_verifies_the_holder(tmp_path: Path) -> None:
    async with serve(make_settings(tmp_path)) as (app, client):  # no engine: evidence is recorded, never trusted
        csrf = await sign_in(client)
        assert (await client.post("/api/account/verify", headers=csrf, json={"holder_address": HOLDER})).status_code == 409
        signer = (await client.post("/api/account/session-signer", headers=csrf)).json()["address"]
        assert (await client.post("/api/account/verify", headers=csrf, json={"holder_address": signer})).status_code == 422
        assert (await client.post("/api/account/verify", headers=csrf, json={"holder_address": "nope"})).status_code == 422
        assert (await client.put("/api/settings", headers=csrf, json={"changes": {"connection_mode": "session_key"}})).status_code == 200
        view = (await client.post("/api/account/verify", headers=csrf, json={"holder_address": HOLDER.lower(), "owner_address": OWNER})).json()
        assert view["holder_address"] == HOLDER and view["owner_address"] == OWNER and view["verified"] is False
        grant = view["readiness"]["session_grant"]
        assert grant["scopes"] == ["clob"] and grant["verified_at"] is None
        assert not view["readiness"]["can_buy"] and view["deposit_address"] is None
        assert view["withdraw_blocked"] == SESSION_ONLY
        assets = (await client.get("/api/account/bridge/assets")).json()
        assert assets["source"] == "built-in" and assets["holder_address"] is None
        polygon = {"chain_id": "137", "token_address": assets["assets"][0]["token_address"]}
        assert (await client.post("/api/account/bridge/deposit", headers=csrf, json=polygon)).status_code == 409
        assert (await client.get(f"/api/wallet/qr.svg?for={HOLDER}")).status_code != 200
        body = {"owner_credential": "owner-secret", "password": PASSWORD}
        assert (await client.post("/api/account/authorize-session", headers=csrf, json=body)).status_code == 503

    async with serve(make_settings(tmp_path), V2Trader) as (app, client):
        csrf = await sign_in(client)
        app.state.rt.probes["geoblock"] = {"blocked": False, "country": "CH"}
        view = (await client.post("/api/account/verify", headers=csrf, json={"holder_address": HOLDER, "owner_address": OWNER})).json()
        r = view["readiness"]
        assert view["deposit_address"] == HOLDER and r["session_grant"]["registry_active"]
        assert (r["can_buy"], r["can_sell"], r["can_merge"], r["can_redeem"], r["can_withdraw"]) == (True, True, False, False, False)
        assert r["gas_sponsored"] and r["wallet_type"] == "deposit_wallet"
        # Paper mode, verified holder: the deposit code, Polygon instructions and the bridge all work.
        assert (await client.get(f"/api/wallet/qr.svg?for={HOLDER}")).status_code == 200
        direct = (await client.post("/api/account/bridge/deposit", headers=csrf, json=polygon)).json()
        assert direct["holder_address"] == HOLDER and direct["addresses"] == {"137": HOLDER}
        bridged = (await client.post("/api/account/bridge/deposit", headers=csrf, json={"chain_id": "8453", "token_address": FRIEND})).json()
        assert bridged["addresses"] == {"evm": BRIDGED}
        # Withdrawals are refused on both routes, and the wallet slice hides Send.
        for path in ("/api/withdrawals", "/api/wallet/withdraw"):
            refused = await client.post(path, headers=csrf, json={"to": FRIEND, "amount": "1"})
            assert refused.status_code == 403 and refused.json()["detail"] == SESSION_ONLY
        _, event = await first_event(app, client.cookies["polybot_session"])
        wallet = event["wallet"]
        assert wallet["withdraw_blocked"] == SESSION_ONLY and wallet["address"] == HOLDER and wallet["signer"] == signer
        assert wallet["gas_sponsored"] and wallet["connection_mode"] == "session_key"


async def test_bridge_never_shows_the_signer_as_a_destination(tmp_path: Path) -> None:
    async with serve(make_settings(tmp_path), SignerBridge) as (app, client):
        csrf = await sign_in(client)
        signer = (await client.post("/api/account/session-signer", headers=csrf)).json()["address"]
        await client.put("/api/settings", headers=csrf, json={"changes": {"connection_mode": "session_key"}})
        await client.post("/api/account/verify", headers=csrf, json={"holder_address": HOLDER, "owner_address": OWNER})
        r = await client.post("/api/account/bridge/deposit", headers=csrf, json={"chain_id": "8453", "token_address": FRIEND})
        assert r.status_code == 502 and signer not in r.text


async def test_one_step_grant_uses_the_owner_credential_once(tmp_path: Path) -> None:
    credential = "owner-credential-" + "q" * 24
    async with serve(make_settings(tmp_path), V2Trader) as (app, client):
        csrf = await sign_in(client)
        await client.post("/api/account/session-signer", headers=csrf)
        body = {"owner_credential": credential, "password": PASSWORD}
        assert (await client.post("/api/account/authorize-session", headers=csrf, json=body)).status_code == 409  # no holder yet
        await client.put("/api/settings", headers=csrf, json={"changes": {"connection_mode": "session_key", "holder_address": HOLDER, "owner_address": OWNER}})
        assert (await client.post("/api/account/authorize-session", headers=csrf, json=body | {"valid_days": 7})).status_code == 422
        assert (await client.post("/api/account/authorize-session", headers=csrf, json=body | {"password": "wrong"})).status_code == 403
        r = await client.post("/api/account/authorize-session", headers=csrf, json=body)
        assert r.status_code == 200 and credential not in r.text
        assert app.state.rt.trader.credential == credential
        until = datetime.fromisoformat(r.json()["readiness"]["session_grant"]["valid_until"])
        assert timedelta(days=6) < until - utc_now() <= timedelta(days=7)
        await assert_no_leak(app, client, [credential])
        rows = await app.state.rt.db.conn.execute_fetchall("SELECT * FROM runtime_secrets")
        assert all(credential.encode() not in bytes(row["envelope"]) for row in rows)


async def test_a_draft_cannot_be_sent_after_switching_to_a_session_key(tmp_path: Path) -> None:
    async with serve(make_settings(tmp_path)) as (_, client):
        csrf = await sign_in(client)
        draft = await client.post("/api/withdrawals", headers=csrf, json={"to": FRIEND, "amount": "1"})
        assert draft.status_code == 200, draft.text
        await client.put("/api/settings", headers=csrf, json={"changes": {"connection_mode": "session_key"}})
        r = await client.post(f"/api/withdrawals/{draft.json()['id']}/confirm", headers=csrf, json={"password": PASSWORD})
        assert r.status_code == 403 and r.json()["detail"] == SESSION_ONLY


async def test_shadow_mode_moves_no_money(tmp_path: Path) -> None:
    async with serve(make_settings(tmp_path)) as (app, client):
        csrf = await sign_in(client)
        assert (await client.post("/api/mode", headers=csrf, json={"mode": "shadow", "password": PASSWORD})).json()["mode"] == "shadow"
        r = await client.post("/api/withdrawals", headers=csrf, json={"to": FRIEND, "amount": "1"})
        assert r.status_code == 403 and "Shadow" in r.json()["detail"]
        assert (await client.get("/api/overview")).json()["wallet"]["withdraw_blocked"]
    async with serve(make_settings(tmp_path)) as (app, _):  # shadow risks nothing, so a restart keeps it
        assert app.state.rt.mode == "shadow"


# --- Three-model panel -------------------------------------------------------------------


async def test_third_ai_slot_takes_api_keys_and_plan_oauth(tmp_path: Path) -> None:
    key = "sk-ant-" + "t" * 40
    async with serve(make_settings(tmp_path)) as (app, client):
        csrf = await sign_in(client)
        s = (await client.get("/api/settings")).json()
        assert set(s["providers"]) == {"primary", "fallback", "tertiary"}
        tertiary = {"enabled": True, "provider": "anthropic", "auth_mode": "api_key", "model": s["models"]["anthropic"][0], "api_key": key}
        r = await client.put("/api/settings", headers=csrf, json={"changes": {"tertiary": tertiary}})
        assert r.status_code == 200 and key not in r.text, r.text
        saved = r.json()["settings"]["providers"]["tertiary"]
        assert saved["provider"] == "anthropic" and saved["api_key"]["configured"] and saved["configured"]
        await assert_no_leak(app, client, [key])
        oauth = {"enabled": True, "provider": "claude_oauth", "auth_mode": "oauth", "model": s["models"]["claude_oauth"][0], "effort": "high"}
        r = await client.put("/api/settings", headers=csrf, json={"changes": {"tertiary": oauth}})
        assert r.json()["settings"]["providers"]["tertiary"]["provider"] == "claude_oauth"
        assert (await client.post("/api/ai/test", headers=csrf, json={"slot": "tertiary"})).status_code == 409  # not signed in
        panel = {"enable_ensemble_panel": True, "market_blend_weight_ai": 0.35, "enable_endgame_data_bonds": True, "enable_structural_scanner": True}
        mutable = (await client.put("/api/settings", headers=csrf, json={"changes": panel})).json()["settings"]["mutable"]
        assert {k: mutable[k] for k in panel} == panel
        assert (await client.put("/api/settings", headers=csrf, json={"changes": {"market_blend_weight_ai": 1.5}})).status_code in (400, 409, 422)


# --- Mode lifecycle and the promotion gate ------------------------------------------------


@pytest.mark.parametrize(("env", "saved", "expected"), [
    ("paper", None, "paper"), ("live", None, "live"), ("paper", "shadow", "shadow"), ("shadow", "paper", "paper"),
    ("paper", "canary", "paper"), ("paper", "live", "paper"), ("canary", "live", "paper"), ("live", "canary", "canary"),
])
def test_a_restart_never_raises_the_risk(env: str, saved: str | None, expected: str) -> None:
    assert startup_mode(env, saved) == expected


async def test_canary_and_live_need_the_shadow_promotion_gate(tmp_path: Path) -> None:
    async with serve(make_settings(tmp_path, connection_mode="allowlisted_eoa"), FakeTrader) as (app, client):
        csrf = await sign_in(client)
        status = (await client.get("/api/promotion/status")).json()
        assert status["enforced"] and not status["report"]["eligible_for_canary"] and not status["can_arm"]
        assert status["targets"] == {"clusters": 30, "days": 7} and status["nav"]["loss_cap"] == 2.0
        for mode in ("canary", "live"):
            r = await client.post("/api/mode", headers=csrf, json={"mode": mode, "password": PASSWORD})
            assert r.status_code == 409 and "promotion gate" in r.json()["detail"]
        assert (await client.post("/api/promotion/arm-canary", headers=csrf, json={"password": "nope"})).status_code == 403
        assert (await client.post("/api/promotion/arm-canary", headers=csrf, json={"password": PASSWORD})).status_code == 409
        runs = await app.state.rt.db.conn.execute_fetchall("SELECT eligible_for_canary FROM promotion_gate_runs")
        assert len(runs) == 3 and not any(row[0] for row in runs) and app.state.rt.mode == "paper"

        await seed_shadow_record(app.state.rt.db)
        status = (await client.get("/api/promotion/status")).json()
        assert status["report"]["eligible_for_canary"] and status["can_arm"], status["report"]["blocking_reasons"]
        app.state.rt.trader.ready = False  # the go-live checklist still applies after the gate
        assert "Not ready for canary" in (await client.post("/api/promotion/arm-canary", headers=csrf, json={"password": PASSWORD})).json()["detail"]
        app.state.rt.trader.ready = True
        r = await client.post("/api/promotion/arm-canary", headers=csrf, json={"password": PASSWORD})
        assert r.status_code == 200 and r.json()["mode"] == "canary"
        assert (await client.get("/api/overview")).json()["engine"]["mode"] == "canary"
    async with serve(make_settings(tmp_path)) as (app, _):  # TRADING_MODE=paper in .env: real money never resumes by itself
        assert app.state.rt.mode == "paper"


async def test_switching_the_gate_off_still_arms_through_the_engine(tmp_path: Path) -> None:
    async with serve(make_settings(tmp_path, enforce_shadow_promotion_gate=False, connection_mode="allowlisted_eoa"), ArmingTrader) as (app, client):
        csrf = await sign_in(client)
        assert (await client.get("/api/promotion/status")).json()["can_arm"]
        assert (await client.post("/api/promotion/arm-canary", headers=csrf, json={"password": PASSWORD})).json()["mode"] == "canary"
        report, actor = app.state.rt.trader.armed
        assert actor == "admin" and report.eligible_for_canary


async def test_real_money_modes_need_a_dashboard_password(tmp_path: Path) -> None:
    with pytest.raises(RuntimeError, match="canary"):
        async with serve(make_settings(tmp_path, trading_mode="canary", dashboard_password_hash=None)):
            pass


async def test_gate_counts_event_clusters_and_needs_profit(tmp_path: Path) -> None:
    settings = make_settings(tmp_path)
    db = Database(tmp_path / "gate.sqlite3")
    await db.connect()
    try:
        await seed_shadow_record(db, profit=0.0)
        report = await evaluate_gate(db, settings)
        assert report.resolved_clusters == 40 and report.cohort_days == 10
        assert report.paired_brier_upper_95 < 0 < report.brier_skill_score
        assert not report.eligible_for_canary and report.blocking_reasons == ["shadow_net_pnl_non_positive:0.0"]
        for i in range(3):  # more markets in one event are one more cluster, not three
            await db.insert_ai_decision({"mode": "shadow", "market_id": f"x{i}", "event_id": "same", "question": "?",
                                         "market_price_yes": 0.5, "calibrated_ai_prob_yes": 0.9, "resolved_yes": 1})
        assert (await evaluate_gate(db, settings)).resolved_clusters == 41
    finally:
        await db.close()


# --- Readiness and region ------------------------------------------------------------------


def test_region_words_and_classification() -> None:
    assert region(None) == (GeoblockMode.UNKNOWN, "") and region({"blocked": "yes"}) == (GeoblockMode.UNKNOWN, "")
    assert region({"blocked": False, "country": "de"}) == (GeoblockMode.CLOSE_ONLY, "DE")
    assert region({"blocked": True, "country": "NL"})[0] == GeoblockMode.FRONTEND_CLOSE_ONLY_API_OPEN
    assert region({"blocked": True, "country": "US"})[0] == GeoblockMode.CLOSE_ONLY
    assert region({"blocked": True, "country": "IR"})[0] == GeoblockMode.FULLY_BLOCKED
    assert REGION_WORDS[GeoblockMode.UNRESTRICTED] == "API Unrestricted"
    assert REGION_WORDS[GeoblockMode.FRONTEND_CLOSE_ONLY_API_OPEN] == "Frontend Close-Only / API Open (e.g. NL, IE, JP, KR)"
    assert REGION_WORDS[GeoblockMode.CLOSE_ONLY] == "Close-Only — New Orders Blocked (e.g. US, DE, GB, FR)"
    assert REGION_WORDS[GeoblockMode.FULLY_BLOCKED] == "Fully Blocked"


def test_readiness_matrix(tmp_path: Path) -> None:
    session = make_settings(tmp_path, connection_mode="session_key", holder_address=HOLDER, owner_address=OWNER, session_private_key=SIGNER_KEY)
    open_region = {"blocked": False, "country": "CH"}
    grant = SessionGrantEvidence.model_validate(evidence(HOLDER, SIGNER))

    def caps(settings: Settings, grant: SessionGrantEvidence | None = grant, probe: dict[str, Any] | None = open_region) -> tuple[bool, ...]:
        r = fallback_readiness(settings, grant=grant, probe=probe)
        return r.can_buy, r.can_sell, r.can_merge, r.can_redeem, r.can_withdraw

    r = fallback_readiness(session, grant=grant, probe=open_region)
    assert caps(session) == (True, True, False, False, False) and r.gas_sponsored and not r.blocking_reasons
    assert r.wallet_type == WalletType.DEPOSIT_WALLET and r.signer_address == SIGNER
    assert caps(session, grant=None)[:2] == (False, False)
    expired = SessionGrantEvidence.model_validate(evidence(HOLDER, SIGNER, days=-1))
    assert caps(session, grant=expired)[:2] == (False, False)
    stranger = SessionGrantEvidence.model_validate(evidence(HOLDER, FRIEND))
    assert caps(session, grant=stranger)[:2] == (False, False)
    unverified = SessionGrantEvidence.model_validate(evidence(HOLDER, SIGNER, verified=False))
    assert caps(session, grant=unverified)[:2] == (False, False)
    assert caps(session, probe={"blocked": True, "country": "US"})[:2] == (False, True)  # close-only: exits still work
    for country in ("US", "DE", "GB", "FR"):
        assert caps(session, probe={"blocked": False, "country": country})[:2] == (False, True)
    assert caps(session, probe=None)[:2] == (False, False)
    assert caps(session, probe={"blocked": True, "country": "IR"})[:2] == (False, False)
    assert caps(session, probe={"blocked": True, "country": "JP"})[:2] == (True, True)
    observe = fallback_readiness(make_settings(tmp_path), grant=None, probe=open_region)
    assert not any(caps(make_settings(tmp_path))) and observe.blocking_reasons
    assert observe.connection_mode == ConnectionMode.OBSERVE
    builder = {"builder_api_key": "bk-" + "1" * 16, "builder_api_secret": "bs-" + "2" * 16, "builder_api_passphrase": "bp-" + "3" * 16}
    assert not any(caps(make_settings(tmp_path, connection_mode="builder_bot", session_private_key=SIGNER_KEY, holder_address=HOLDER)))
    assert not any(caps(make_settings(tmp_path, connection_mode="builder_bot", session_private_key=SIGNER_KEY, holder_address=HOLDER, **builder)))
    assert all(caps(make_settings(tmp_path, connection_mode="builder_bot", owner_address=OWNER, polymarket_private_key=SIGNER_KEY, holder_address=HOLDER, **builder)))
    relayer = make_settings(tmp_path, connection_mode="relayer_account", session_private_key=SIGNER_KEY, holder_address=HOLDER,
                            relayer_api_key="relayer-" + "k" * 24, relayer_api_key_address=OWNER)
    assert not any(caps(relayer))
    assert all(caps(relayer.model_copy(update={"polymarket_private_key": session.session_private_key})))


# --- Decision inspector ------------------------------------------------------------------


async def test_inspector_shows_rules_votes_waterfall_and_the_veto(tmp_path: Path) -> None:
    async with serve(make_settings(tmp_path)) as (app, client):
        await sign_in(client)
        db = app.state.rt.db
        votes = [
            {"role": "blind_forecaster", "provider": "anthropic", "model": "m1", "p_raw": 0.25, "confidence": 0.7, "recommended_action": "BUY_NO"},
            {"role": "rule_lawyer", "provider": "gemini", "model": "m2", "p_raw": 0.5, "confidence": 0.6, "recommended_action": "SKIP", "rule_veto": True},
        ]
        did = await db.insert_ai_decision({
            "mode": "paper", "market_id": "m1", "question": "Will it rain?", "market_price_yes": 0.6,
            "calibrated_ai_prob_yes": 0.3, "recommended_action": "SKIP", "rules_hash": "abcdef0123456789",
            "p_extremized": 0.25, "p_blended": 0.4, "disagreement_std": 0.08, "abstain_code": "RULE_AMBIGUITY",
            "ensemble": {"p_market_mid": 0.6, "uncertainty_band": 0.1, "dispute_haircut": 0.02, "role_votes": votes},
            "trace": {"side": "NO", "llm_action": "BUY_NO", "book": {"bid": 0.38, "ask": 0.41}},
        })
        async with db.write_tx() as conn:
            await conn.execute(
                "INSERT INTO market_rule_versions (market_id, rules_hash, description, oracle_kind, dispute_hazard, observed_at) "
                "VALUES ('m1', 'abcdef0123456789', 'Rain at the airport', 'uma_optimistic', 0.05, ?)", (utc_now().isoformat(),))
        d = (await client.get(f"/api/decisions/{did}")).json()
        assert d["rules"] == {"hash": "abcdef0123456789", "oracle_kind": "uma_optimistic", "dispute_hazard": 0.05}
        assert [v["role"] for v in d["votes"]] == ["blind_forecaster", "rule_lawyer"] and d["votes"][1]["rule_veto"]
        assert d["waterfall"] == pytest.approx({"mid": 0.4, "extremized": 0.75, "blended": 0.6, "quote": 0.41})  # all for NO
        assert (d["llm_action"], d["engine_action"], d["abstain"]) == ("BUY_NO", "SKIP", "RULE_AMBIGUITY")
        assert d["ensemble"] == {"disagreement": 0.08, "uncertainty": 0.1, "haircut": 0.02} and d["maker_scoring"] is None
        listed = (await client.get("/api/decisions")).json()[0]
        assert listed["abstain"] == "RULE_AMBIGUITY" and "abstained" in listed["why"]


# --- Static console ------------------------------------------------------------------------


def test_console_ships_the_wizard_gate_and_three_roles() -> None:
    js = {p.name: p.read_text() for p in STATIC.rglob("*.js")}
    assert "CLOB-Only Session · Cannot Withdraw Funds" in js["account.js"]
    assert "Fund the Deposit Wallet holder address only — NEVER send funds to the Session Signer address" in js["account.js"]
    for mode in ("session_key", "relayer_account", "builder_bot", "observe", "legacy_smart_wallet", "allowlisted_eoa"):
        assert mode in js["account.js"]
    for role in ("Primary — Blind Forecaster", "Secondary — Rule Lawyer & Skeptic", "Tertiary — Disagreement Supervisor"):
        assert role in js["providers.js"]
    for route in ("/account/session-signer", "/account/verify", "/account/authorize-session", "/account/provision",
                  "/account/bridge/assets", "/account/bridge/deposit", "/promotion/status", "/promotion/arm-canary"):
        assert route in js["api.js"]
    for label in ("$100 CANARY", "SHADOW"):
        assert label in js["header.js"]
    assert not any("session_private_key" in code for code in js.values())  # the browser never handles the signer key
    assert '[data-mode="canary"] .band' in (STATIC / "css" / "app.css").read_text()


# --- CLI -------------------------------------------------------------------------------------


async def saved_signer_key(tmp_path: Path) -> str:
    settings = make_settings(tmp_path)
    db = Database(settings.db_path)
    await db.connect()
    try:
        await RuntimeStore(settings, db, load_or_create_session_secret(settings.session_secret_path)).load()
    finally:
        await db.close()
    return settings.session_private_key.get_secret_value()


async def test_init_session_signer_prints_only_the_address(tmp_path: Path) -> None:
    env = {"DATA_DIR": str(tmp_path / "data")}
    run = run_cli("init-session-signer", cwd=tmp_path, env=env)
    assert run.returncode == 0, run.stderr
    addresses = set(re.findall(r"0x[0-9a-fA-F]{40}", run.stdout))
    assert len(addresses) == 1
    address = addresses.pop()
    assert address == to_checksum_address(address) and "NEVER send funds to the Session Signer address" in run.stdout
    key = await saved_signer_key(tmp_path)
    assert Account.from_key(key).address == address and key.removeprefix("0x") not in run.stdout + run.stderr
    again = run_cli("init-session-signer", cwd=tmp_path, env=env)
    assert again.returncode == 0 and address in again.stdout and "already" in again.stdout
    lease = os.open(tmp_path / "data", os.O_DIRECTORY)
    try:  # while the bot holds the data directory, nothing else changes its secrets
        fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
        busy = run_cli("init-session-signer", cwd=tmp_path, env=env)
        assert busy.returncode == 1 and "already in use" in busy.stderr
    finally:
        os.close(lease)
    live = run_cli("init-session-signer", cwd=tmp_path, env={"DATA_DIR": str(tmp_path / "live"), "TRADING_MODE": "live"})
    assert live.returncode == 1 and "Switch to paper" in live.stderr


def test_init_wallet_cannot_print_a_private_key(tmp_path: Path) -> None:
    run = run_cli("init-wallet", "--keystore", str(tmp_path / "w.json"), "--print-private-key", cwd=tmp_path, env={"DATA_DIR": str(tmp_path / "data")})
    assert run.returncode == 2 and "unrecognized arguments" in run.stderr and not (tmp_path / "w.json").exists()


def test_builder_wallet_cli_never_offers_the_signer_as_the_funder(tmp_path: Path) -> None:
    env = {"DATA_DIR": str(tmp_path / "data"), "CONNECTION_MODE": "builder_bot"}
    run = run_cli("init-wallet", cwd=tmp_path, env=env)
    assert run.returncode == 0
    assert "OWNER_ADDRESS=" in run.stdout and "POLYMARKET_FUNDER_ADDRESS=" not in run.stdout


async def test_cli_account_status_and_evaluate(tmp_path: Path) -> None:
    env = {"DATA_DIR": str(tmp_path / "data")}
    status = run_cli("account-status", "--offline", "--json", cwd=tmp_path, env=env)
    assert status.returncode == 0, status.stderr
    data = json.loads(status.stdout)
    assert data["connection_mode"] == "observe" and data["region"] == "Region not checked" and data["can_buy"] is False
    assert not (tmp_path / "data").exists()  # read-only commands create nothing
    human = run_cli("account-status", "--offline", cwd=tmp_path, env=env | {"CONNECTION_MODE": "session_key", "HOLDER_ADDRESS": HOLDER})
    assert human.returncode == 0 and "BUY no" in human.stdout and "[block] Generate the session signer" in human.stdout
    eoa = run_cli("account-status", "--offline", cwd=tmp_path, env=env | {
        "CONNECTION_MODE": "allowlisted_eoa", "POLYMARKET_FUNDER_ADDRESS": OWNER, "POLYMARKET_VERIFIED_EOA": OWNER,
    })
    assert eoa.returncode == 0 and OWNER in eoa.stdout and "never fund this address" not in eoa.stdout

    report = PromotionGateReport.model_validate_json(run_cli("evaluate", "--json", cwd=tmp_path, env=env).stdout)
    assert not report.eligible_for_canary and report.resolved_clusters == 0
    strict = run_cli("replay", "--require-canary-eligible", cwd=tmp_path, env=env)
    assert strict.returncode == 1 and "Not eligible" in strict.stdout

    db = Database(make_settings(tmp_path).db_path)
    await db.connect()
    try:
        await seed_shadow_record(db)
    finally:
        await db.close()
    ok = run_cli("evaluate", "--require-canary-eligible", cwd=tmp_path, env=env)
    assert ok.returncode == 0 and "Eligible for the $100 canary" in ok.stdout
