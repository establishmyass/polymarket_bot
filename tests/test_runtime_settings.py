"""Panel settings cross the auth, SQLite, transport and running-engine boundaries."""

import asyncio
import json
from pathlib import Path

import httpx
import pytest
from pydantic import SecretStr

from polybot.endpoints import EndpointTransport, validate_endpoint
from polybot.notify.telegram import TelegramBotClient
from polybot.polymarket.wallet_chain import load_wallet
from polybot.strategy.quant import is_daily_loss_breached
from tests.test_e2e_lifecycle import (
    FakePublicClient,
    make_mock_llm_client,
    make_mock_rss_client,
    running_e2e_app,
)
from tests.test_web_cli_deploy import FRIEND, PASSWORD, make_settings, running, sign_in


async def test_credentials_are_masked_encrypted_and_kept_across_restart(tmp_path: Path) -> None:
    credentials = {
        "tavily_api_key": "tavily-test-value",
        "exa_api_key": "exa-test-value",
        "brave_api_key": "brave-test-value",
        "webhook_url": "https://hooks.example.net/service/secret-token?key=abcdef",
        "telegram_bot_token": "123456:telegram-test-credential",
    }
    key = "primary-test-credential"
    other = "fallback-test-credential"
    changes = {
        **credentials, "telegram_chat_id": "-1255", "telegram_user_id": "345",
        "enable_telegram_withdraw_confirm": True, "default_withdraw_address": FRIEND,
        "extra_rss_feeds": "https://news.example.net/feed", "searxng_base_url": "http://192.168.1.2:8080",
        "primary": {"api_key": key, "model": "custom/v2", "base_url": "https://ai.example.net/v1"},
        "fallback": {"provider": "gemini", "api_key": other, "enabled": True},
        "min_edge": 0.25, "max_position_usd": 10, "max_daily_loss_pct": 0.02,
    }
    settings = make_settings(tmp_path)
    async with running(settings) as (app, client):
        csrf = await sign_in(client)
        saved = await client.put("/api/settings", headers=csrf, json={"changes": changes})
        assert saved.status_code == 200, saved.text
        shown = await client.get("/api/settings")
        events = await client.get("/api/log")
        metadata = shown.json()
        assert metadata["providers"]["primary"]["api_key"] == {"configured": True, "masked": "****tial"}
        assert metadata["providers"]["fallback"]["provider"] == "gemini"
        for field in credentials:
            assert metadata["secrets"][field]["configured"]
        db = app.state.rt.db
        await db.log_event("warning", "test", f"Failed with {key}")
        log = await db.list_events()
        assert key not in str(log)
        assert len(await app.state.rt.rows("SELECT key FROM runtime_secrets")) == len(changes)
        for raw in [key, other, *credentials.values()]:
            assert raw not in saved.text + shown.text + events.text
            assert raw not in json.dumps(await db.get_all_runtime_settings())
            for p in settings.data_path.glob("polybot.sqlite3*"):
                assert raw.encode() not in p.read_bytes()
                assert not p.stat().st_mode & 0o077
    async with running(make_settings(tmp_path)) as (app, client):
        csrf = await sign_in(client)
        s = app.state.rt.settings
        assert s.ai_configured() and s.ai_configured("fallback")
        assert s.primary.api_key.get_secret_value() == key and s.primary.model == "custom/v2"
        assert s.fallback.api_key.get_secret_value() == other
        assert s.enable_telegram_withdrawals and s.default_withdraw_address == FRIEND
        assert s.min_edge == 0.25 and s.max_position_usd == 10
        assert is_daily_loss_breached(-20, s, bankroll_usd=1000) == (True, 20)
        for field, raw in credentials.items():
            assert getattr(s, field).get_secret_value() == raw
        result = await client.put("/api/settings", headers=csrf, json={"changes": {
            "telegram_bot_token": "", "enable_telegram_withdrawals": False,
            "tavily_api_key": None, "fallback": {"enabled": False},
        }})
        assert result.status_code == 200 and not result.json()["settings"]["secrets"]["tavily_api_key"]["configured"]
    async with running(make_settings(tmp_path, tavily_api_key=SecretStr("legacy-env-key"))) as (app, _):
        assert not app.state.rt.settings.tavily_api_key and not app.state.rt.settings.ai_configured("fallback")


async def test_tamper_or_wrong_key_never_reuses_env_secrets(tmp_path: Path) -> None:
    async with running(make_settings(tmp_path)) as (app, client):
        csrf = await sign_in(client)
        await client.put("/api/settings", headers=csrf, json={"changes": {"exa_api_key": "test-only-key"}})
        await app.state.rt.execute("UPDATE runtime_secrets SET key='brave_api_key'")
    with pytest.raises(RuntimeError, match="session secret"):
        async with running(make_settings(tmp_path)):
            pass


@pytest.mark.parametrize("url", [
    "http://example.com/v1", "https://169.254.169.254/latest", "https://169.254.1.30",
    "https://100.100.100.200", "http://[fd00:ec2::254]", "https://[fe80::abc]",
    "https://[::ffff:169.254.169.254]", "https://[::ffff:100.100.100.200]",
    "https://0xa9fea9fe", "https://2852039166", "https://metadata.google.internal",
    "https://u:p@example.com", "https://example.com:65536", "https://bad..test",
    "https://example.com/?key=abc", "file:///etc/passwd", "https://good.test\\@127.0.0.1",
    "http://localhost.example.com", "https://localhost%00.example.com",
])
def test_metadata_and_unsafe_endpoints_never_allowed(url: str) -> None:
    with pytest.raises(ValueError):
        validate_endpoint(url, allow_local=True)


async def test_dns_must_not_override_endpoint_policy(monkeypatch: pytest.MonkeyPatch) -> None:
    async def addresses(*args, **kwargs):
        return [(0, 0, 0, "", ("169.254.169.254", 443))]

    monkeypatch.setattr(asyncio.get_running_loop(), "getaddrinfo", addresses)
    async with httpx.AsyncClient(transport=EndpointTransport(allow_local=True)) as client:
        with pytest.raises(httpx.ConnectError, match="safely resolve"):
            await client.get("https://ai.example.net/v1")


async def test_endpoint_changes_cannot_redirect_an_existing_key(tmp_path: Path) -> None:
    async with running(make_settings(tmp_path, llm_api_key="keep-this-original-key")) as (app, client):
        csrf = await sign_in(client)
        s = app.state.rt.settings

        async def save(**values):
            return await client.put("/api/settings", headers=csrf, json={"changes": {
                "primary": values, "min_edge": 0.1,
            }})
        assert (await save(base_url="https://other.example.net/v1")).status_code == 422
        assert s.min_edge == 0.06 and s.primary is None
        assert (await save(base_url="https://100.100.100.200/", api_key="")).status_code == 422
        assert (await save(base_url="http://127.0.0.1:9001", api_key="")).status_code == 422
        assert (await save(base_url="http://127.0.0.1:9001", allow_local=True, api_key="")).status_code == 200
        assert not s.primary.api_key and s.ai_configured()
        assert (await save(base_url="https://other.example.net", api_key="new-host-key")).status_code == 200
        assert s.primary.api_key.get_secret_value() == "new-host-key"
        assert (await save(provider="anthropic", model="native")).status_code == 200
        assert not s.ai_configured() and not s.primary.api_key
        assert (await save(provider="codex_oauth", auth_mode="api_key")).status_code == 422
        assert (await save(provider="codex_oauth", model="--config")).status_code == 422
        assert (await save(model="name", api_key="****abcd")).status_code == 422
        assert (await save(provider="not-real")).status_code == 422


async def test_live_write_gates_and_atomic_errors(tmp_path: Path) -> None:
    async with running(make_settings(tmp_path, trading_mode="live"), trader=True) as (app, client):
        creds = {"changes": {"brave_api_key": "brave-fixture-key", "min_edge": 0.10}}
        assert (await client.put("/api/settings", json=creds)).status_code == 401
        csrf = await sign_in(client)
        assert (await client.put("/api/settings", json=creds)).status_code == 403
        assert (await client.put("/api/settings", headers=csrf, json=creds)).status_code == 403
        assert app.state.rt.settings.min_edge == 0.06
        assert (await client.put("/api/settings", headers=csrf, json=creds | {"password": PASSWORD})).status_code == 200
        for action in ("start", "logout", "complete"):
            r = await client.post(f"/api/oauth/codex_oauth/{action}", headers=csrf, json={})
            assert r.status_code == 403
        assert not app.state.rt.oauth.pending


async def test_init_wallet_and_no_replacement(tmp_path: Path) -> None:
    settings = make_settings(tmp_path, polymarket_funder_address="")
    async with running(settings) as (_, client):
        csrf = await sign_in(client)
        assert (await client.post("/api/wallet/init")).status_code == 403
        created = await client.post("/api/wallet/init", headers=csrf)
        assert created.status_code == 200, created.text
        address = created.json()["address"]
        assert address == settings.polymarket_funder_address
        assert not settings.polymarket_verified_eoa
        before = settings.keystore_path.read_bytes()
        assert (await client.post("/api/wallet/init", headers=csrf)).status_code == 409
        assert settings.keystore_path.read_bytes() == before
    async with running(make_settings(tmp_path, polymarket_funder_address="")) as (app, _):
        assert load_wallet(app.state.rt.settings).address == address


async def test_builder_wallet_creation_leaves_holder_for_provisioning(tmp_path: Path) -> None:
    settings = make_settings(tmp_path, polymarket_funder_address="", connection_mode="builder_bot")
    async with running(settings) as (_, client):
        csrf = await sign_in(client)
        created = await client.post("/api/wallet/init", headers=csrf)
        assert settings.owner_address == created.json()["address"]
        assert not (settings.holder_address or settings.polymarket_funder_address)


async def test_hot_reload_routes_real_test_and_quota(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    async def offline_poll(self):
        await asyncio.Event().wait()

    monkeypatch.setattr(TelegramBotClient, "_poll_loop", offline_poll)
    async with make_mock_llm_client() as llm, make_mock_rss_client() as rss, running_e2e_app(
        make_settings(tmp_path), public_client=FakePublicClient([], {}), llm_client=llm, rss_client=rss,
    ) as (_, rt, client):
        csrf = await sign_in(client)
        trader = rt.trader
        assert not trader.llm_router.configured
        assert (await trader.engine.run_scan_once())["reason"] == "ai_unconfigured"
        before = trader.llm_router
        assert (await client.post("/api/ai/test", headers=csrf, json={})).status_code == 409
        result = await client.put("/api/settings", headers=csrf, json={"changes": {
            "primary": {"model": "test-primary", "api_key": "key-primary"},
            "fallback": {"model": "backup", "enabled": True, "api_key": "key-fallback"},
            "webhook_url": "https://hooks.example.net/secret", "max_llm_calls_per_day": 1,
            "enable_rss_news": False, "exa_api_key": "exa-secret",
            "telegram_bot_token": "123:fixture", "telegram_user_id": "12", "telegram_chat_id": "34",
        }})
        assert result.status_code == 200, result.text
        assert trader.llm_router is not before
        assert trader.llm_router is trader.engine.llm_router is trader.health_diag.llm_router
        assert trader.engine.researcher is trader.health_diag.researcher
        assert [p.name for p in trader.researcher.providers] == ["exa"]
        assert trader.webhook.is_configured
        polling = trader.telegram._poll_task
        assert polling and not polling.done()
        stopped = await client.put("/api/settings", headers=csrf, json={"changes": {"telegram_bot_token": ""}})
        assert stopped.status_code == 200 and polling.done() and not trader.telegram.is_configured
        assert (await client.post("/api/ai/test", json={})).status_code == 403
        test = await client.post("/api/ai/test", headers=csrf, json={"slot": "fallback"})
        assert test.status_code == 200, test.text
        assert test.json()["model"] == "backup" and test.json()["probability_yes"] == 0.78
        assert (await client.post("/api/ai/test", headers=csrf, json={})).status_code == 429
        assert not await rt.rows("SELECT id FROM ai_decisions")


async def test_paper_starting_balance_only_before_activity(tmp_path: Path) -> None:
    async with running(make_settings(tmp_path)) as (app, client):
        csrf = await sign_in(client)
        db = app.state.rt.db
        first = await client.put("/api/settings", headers=csrf, json={"changes": {"paper_starting_balance_usd": 4000}})
        assert first.status_code == 200 and (await db.get_account("paper"))["cash_usd"] == 4000
        assert (await db.get_account("live"))["cash_usd"] == 0
        await db.update_account_balances("paper", cash_usd=3800)
        refused = await client.put("/api/settings", headers=csrf, json={"changes": {
            "paper_starting_balance_usd": 2000, "max_trade_usd": 99,
        }})
        assert refused.status_code == 409 and (await db.get_account("paper"))["cash_usd"] == 3800
        assert app.state.rt.settings.max_trade_usd == 25
    async with running(make_settings(tmp_path)) as (app, _):
        assert app.state.rt.settings.paper_starting_balance_usd == 4000
        assert (await app.state.rt.db.get_account("paper"))["cash_usd"] == 3800
