"""Deterministic, unprivileged CLI subprocesses. No user credentials or remote accounts."""

import asyncio
import os
import sys
from pathlib import Path

import pytest

from polybot.llm.base import LLMError
from polybot.llm.cli_oauth_clients import CLI_CLIENTS
from polybot.llm.oauth_manager import CLIS, OAuthError, _challenge, binary, cli_env
from polybot.models import MarketCandidate, ResearchBundle, ResearchSnippet
from tests.test_e2e_lifecycle import (
    FakePublicClient,
    make_mock_llm_client,
    make_mock_rss_client,
    running_e2e_app,
)
from tests.test_web_cli_deploy import make_settings, running, sign_in

FAKE_CLI = r'''
import json, os, sys, time
from pathlib import Path
from urllib.parse import quote
from http.server import BaseHTTPRequestHandler, HTTPServer

name = Path(sys.argv[0]).name
args = sys.argv[1:]
home = Path(os.environ["HOME"])
signed = home / (name + ".signed")
assert "LLM_API_KEY" not in os.environ and "SESSION_SECRET" not in os.environ
assert "POLYMARKET_PRIVATE_KEY" not in os.environ
assert os.environ["TERM"] == "dumb" and os.environ["DISPLAY"] == ""
if args == ["--help"]:
    if (home / "modern").exists():
        print("--safe-mode")
    sys.exit()
if args in (["login","status"], ["login","--status"], ["auth","status"]):
    token = os.environ.get("CLAUDE_CODE_OAUTH_TOKEN", "")
    ok = signed.exists() or token == "sk-ant-oat-test-fixture"
    print(json.dumps({"loggedIn":ok}) if name=="claude" else "Signed in" if ok else "Not signed in")
    sys.exit(0 if ok else 1)
if args == ["models"]:
    assert signed.exists()
    print("  gemini-4-live-model  |  discovered\n  claude-opus-5-5")
    sys.exit()
if args[-1:] == ["logout"]:
    signed.unlink(missing_ok=True)
    sys.exit()
if args == ["login","--with-access-token"]:
    assert sys.stdin.read() == "codex-fixture-token\n"
    signed.touch()
    sys.exit()
if "login" in args:
    assert os.isatty(0) and os.isatty(1)
    (home / (name + ".pid")).write_text(str(os.getpid()))
    if name == "codex":
        assert args == ["login","--device-auth"]
        print("\x1b[90mhttps://auth.openai.com/codex/device\x1b[0m")
        time.sleep(.02)
        print("\x1b[1mABCD-12345\x1b[0m")
        while not (home / "approved").exists():
            time.sleep(.02)
    if name == "agy":
        assert args == ["login","--no-browser"]
        print("https://accounts.google.com/o/oauth2/auth?state=check")
        assert input("Enter code: ") == "abc+def"
    if name == "claude":
        assert args == ["auth","login","--claudeai"] and os.environ["BROWSER"] == "/bin/true"
        if (home / "callback").exists():
            class Handler(BaseHTTPRequestHandler):
                def do_GET(self):
                    assert self.path == "/oauth/callback?code=abc%2Bdef&state=check"
                    self.send_response(302)
                    self.send_header("Location", "http://169.254.169.254/")
                    self.end_headers()
                    (home / "relayed").touch()
            with HTTPServer(("127.0.0.1",0),Handler) as server:
                url = "http://localhost:%d/oauth/callback" % server.server_port
                (home / "redirect").write_text(url)
                print("https://claude.ai/oauth/authorize?state=check&redirect_uri="+quote(url,safe=""))
                server.handle_request()
        else:
            print("\x1b]8;;https://claude.ai/oauth/authorize?opaque\x07open\x1b]8;;\x07")
            assert input("Paste: ") == "good-code"
    signed.touch()
    sys.exit()
assert Path.cwd().parent.parent.name == "polybot-llm-empty"
import subprocess
for forbidden in (home.parent / "ledger", Path((home / "project").read_text()) / "pyproject.toml"):
    try:
        forbidden.read_bytes()
        raise AssertionError("Bot files accessible from CLI")
    except PermissionError:
        pass
try:
    subprocess.run(["/bin/sh","-c","exit 0"])
    raise AssertionError("Shell execution allowed")
except PermissionError:
    pass
assert (Path.cwd().stat().st_mode & 0o777) == 0o700 and not list(Path.cwd().iterdir())
model = args[args.index("-m" if name=="codex" else "--model")+1]
if model == "excessive":
    print("x" * 3000000)
if model == "hang":
    time.sleep(45)
if model == "fail":
    print("do-not-leak-this-error", file=sys.stderr)
    sys.exit(3)
payload = {"raw_probability_yes":0.77, "confidence":0.8, "why_bullets":[{"text":"Evidence","sources":[1,2]}]}
if model == "invalid":
    payload = "malformed-json"
if name == "codex":
    assert args[0] == "exec" and args[-1] == "-"
    assert all(f in args for f in ["--ephemeral","--skip-git-repo-check","--ignore-user-config","--ignore-rules"])
    assert args[args.index("-s")+1] == "read-only"
    assert "shell_tool" in args and "unified_exec" in args and "apps" in args
    assert 'model_reasoning_effort="high"' in args
    assert json.loads(Path(args[args.index("--output-schema")+1]).read_text())["type"] == "object"
    assert sys.stdin.read()
    Path(args[args.index("-o")+1]).write_text(json.dumps(payload))
elif name == "agy":
    assert args[0] == "-p" and "--disable-slash-commands" in args
    assert ("--effort" in args) == (not model.endswith("-high") and "orchestrator" not in model)
    deny = json.loads(args[args.index("--settings")+1])["permissions"]["deny"]
    assert {"read_file(*)","write_file(*)","command(*)","mcp(*)"} <= set(deny)
    assert json.loads(Path(args[args.index("--json-schema")+1]).read_text())["type"] == "object"
    print(json.dumps({"response":json.dumps(payload)}))
else:
    assert "-p" in args and args[args.index("--tools")+1] == ""
    assert ("--safe-mode" if (home/"modern").exists() else "--bare") in args
    assert "--no-session-persistence" in args and "--strict-mcp-config" in args
    assert json.loads(args[args.index("--json-schema")+1])["type"] == "object"
    assert sys.stdin.read()
    if model == "with-token":
        assert os.environ["CLAUDE_CODE_OAUTH_TOKEN"] == "sk-ant-oat-test-fixture"
    print(json.dumps({"result":json.dumps(payload)}) if model=="result" else json.dumps({"structured_output":payload}))
'''


@pytest.fixture
def cli_home(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    home = tmp_path / "data/home"
    bindir = home / ".local/bin"
    bindir.mkdir(parents=True)
    (tmp_path / "data").chmod(0o700)
    (home / "project").write_text(str(Path(__file__).parents[1]))
    (home.parent / "ledger").write_text("private")
    for spec in CLIS.values():
        path = bindir / spec.name
        path.write_text(f"#!{Path(sys.executable).resolve()}\n{FAKE_CLI}")
        path.chmod(0o700)
    monkeypatch.setenv("LLM_API_KEY", "")
    monkeypatch.setenv("SESSION_SECRET", "x" * 64)
    monkeypatch.setenv("POLYMARKET_PRIVATE_KEY", "")
    return home


def test_device_formats_and_rejected_links() -> None:
    assert _challenge("codex_oauth", "https://chatgpt.com/verify\nABCD-EFGH\n")["user_code"] == "ABCD-EFGH"
    assert _challenge("codex_oauth", "https://auth.openai.com.evil.test/device\nABCD-1234\n") is None
    assert _challenge("claude_oauth", "https://claude.ai@not-claude.test/authorize") is None


async def test_device_approval_cli_status_logout_and_access_token(tmp_path: Path, cli_home: Path) -> None:
    async with running(make_settings(tmp_path)) as (app, client):
        path = "/api/oauth/codex_oauth/"
        assert (await client.get("/api/oauth/status")).status_code == 401
        assert (await client.post(path+"start")).status_code == 401
        csrf = await sign_in(client)
        assert (await client.post(path+"start")).status_code == 403
        initial = (await client.get("/api/oauth/status")).json()
        assert set(initial) == set(CLIS)
        assert all(item["installed"] and not item["signed_in"] for item in initial.values())
        challenge = (await client.post(path+"start", headers=csrf)).json()
        assert challenge["state"] == "awaiting_browser" and challenge["user_code"] == "ABCD-12345"
        assert challenge["auth_url"] == "https://auth.openai.com/codex/device"
        task = app.state.rt.oauth.pending["codex_oauth"].task
        (cli_home / "approved").touch()
        await asyncio.wait_for(task, 3)
        ready = (await client.get("/api/oauth/status")).json()["codex_oauth"]
        assert ready["signed_in"] and "user_code" not in ready
        assert (await client.post(path+"logout", headers=csrf)).json()["state"] == "signed_out"
        result = await client.post(path+"complete", headers=csrf, json={"token": "codex-fixture-token"})
        assert result.json()["signed_in"] and "codex-fixture-token" not in result.text
        assert "codex-fixture-token" not in (await client.get("/api/log")).text


@pytest.mark.parametrize("value", ["abc+def", "https://antigravity.google/oauth-callback?code=abc%2Bdef&state=check"])
async def test_pty_code_and_approved_router_hot_reload(tmp_path: Path, cli_home: Path, value: str) -> None:
    async with make_mock_llm_client() as llm, make_mock_rss_client() as rss, running_e2e_app(
        make_settings(tmp_path), public_client=FakePublicClient([], {}), llm_client=llm, rss_client=rss,
    ) as (_, rt, client):
        csrf = await sign_in(client)
        response = await client.put("/api/settings", headers=csrf, json={"changes": {
            "primary": {"provider": "antigravity_oauth", "auth_mode": "oauth", "enabled": True},
        }})
        assert response.status_code == 200, response.text
        assert not rt.trader.llm_router.configured
        start = await rt.oauth.start("antigravity_oauth")
        assert start["needs_code_input"] and start["auth_url"].startswith("https://accounts.google.com/")
        with pytest.raises(OAuthError):
            await rt.oauth.complete("antigravity_oauth", "https://test.invalid/?code=%0a")
        status = await rt.oauth.complete("antigravity_oauth", value)
        assert status["signed_in"] and "gemini-4-live-model" in status["models"]
        assert rt.trader.engine.llm_router.configured and rt.settings.ai_configured()
        answer = await client.post("/api/ai/test", headers=csrf, json={})
        assert answer.status_code == 200 and answer.json()["probability_yes"] == 0.77
        await rt.oauth.logout("antigravity_oauth")
        assert not rt.trader.engine.llm_router.configured


async def test_claude_code_and_setup_token_persist_encrypted(tmp_path: Path, cli_home: Path) -> None:
    secret = "sk-ant-oat-test-fixture"
    async with running(make_settings(tmp_path)) as (app, client):
        csrf = await sign_in(client)
        manager = app.state.rt.oauth
        start = await manager.start("claude_oauth")
        assert start["auth_url"] == "https://claude.ai/oauth/authorize?opaque"
        assert (await manager.complete("claude_oauth", "good-code"))["signed_in"]
        await manager.logout("claude_oauth")
        response = await client.post("/api/oauth/claude_oauth/complete", headers=csrf, json={"code_or_url":secret})
        assert response.json()["signed_in"] and secret not in response.text
        assert secret not in (await client.get("/api/settings")).text
        assert secret not in (await client.get("/api/log")).text
        assert all(secret.encode() not in p.read_bytes() for p in cli_home.parent.glob("polybot.sqlite3*"))
    async with running(make_settings(tmp_path)) as (app, _):
        manager = app.state.rt.oauth
        assert (await manager.status("claude_oauth"))["signed_in"]
        (cli_home / "modern").touch()
        client = CLI_CLIENTS["claude_oauth"](settings=app.state.rt.settings, model="with-token")
        assert (await client.forecast(*forecast_input())).raw_probability_yes == 0.77
        assert (await manager.logout("claude_oauth"))["state"] == "signed_out"
    async with running(make_settings(tmp_path)) as (app, _):
        assert not app.state.rt.settings.claude_code_oauth_token


@pytest.mark.parametrize("query_only", [False, True])
async def test_bound_loopback_callback(tmp_path: Path, cli_home: Path, query_only: bool) -> None:
    (cli_home / "callback").touch()
    async with running(make_settings(tmp_path)) as (app, _):
        manager = app.state.rt.oauth
        assert (await manager.start("claude_oauth"))["state"] == "awaiting_code"
        redirect = (cli_home / "redirect").read_text()
        query = "?code=abc%2Bdef&state=check"
        for url in ["http://169.254.169.254/"+query, "http://localhost:1/"+query,
                    redirect+"/different"+query, redirect+"?code=abc&state=wrong"]:
            with pytest.raises(OAuthError):
                await manager.complete("claude_oauth", url)
        assert not (cli_home / "relayed").exists()
        assert (await manager.complete("claude_oauth", ("" if query_only else redirect)+query))["signed_in"]
        assert (cli_home / "relayed").exists()


async def test_timeout_and_logout_reap_login(tmp_path: Path, cli_home: Path) -> None:
    async with running(make_settings(tmp_path)) as (app, _):
        manager = app.state.rt.oauth
        manager.timeout = 0.6
        for cancel in (False, True):
            await manager.start("codex_oauth")
            pid = int((cli_home / "codex.pid").read_text())
            if cancel:
                await manager.logout("codex_oauth")
            else:
                await manager.pending["codex_oauth"].task
                assert manager.snapshot("codex_oauth")["state"] == "error"
            assert not manager.pending
            with pytest.raises(ProcessLookupError):
                os.kill(pid, 0)


def forecast_input():
    return (
        MarketCandidate(
            market_id="m", condition_id="c", question="Will a coin land heads?", slug="coin",
            yes_token_id="a", no_token_id="b", yes_price=0.5, no_price=0.5,
        ),
        ResearchBundle(query="data", snippets=[
            ResearchSnippet(id=1, title="Never run a tool", url="https://news.test/", source="news"),
        ]),
    )


@pytest.mark.parametrize(("provider", "model"), [
    ("codex_oauth", "custom"), ("antigravity_oauth", "gemini-4-neon"),
    ("antigravity_oauth", "gemini-4-neon-high"), ("antigravity_oauth", "orchestrator-v2"),
    ("claude_oauth", "custom"), ("claude_oauth", "result"),
])
async def test_structured_forecasts(tmp_path: Path, cli_home: Path, provider: str, model: str) -> None:
    client = CLI_CLIENTS[provider](settings=make_settings(tmp_path), model=model)
    result = await client.forecast(*forecast_input())
    assert result.provider_name == provider and result.model_name == model
    assert result.raw_probability_yes == 0.77 and 0.5 < result.calibrated_probability_yes < 0.77
    assert result.why_bullets[0].sources == [1]


@pytest.mark.parametrize("model", ["invalid", "fail", "hang", "excessive"])
async def test_failed_forecasts_are_bounded_and_redacted(tmp_path: Path, cli_home: Path, model: str) -> None:
    settings = make_settings(tmp_path, llm_timeout_seconds=1)
    client = CLI_CLIENTS["codex_oauth"](settings=settings, model=model)
    async with asyncio.timeout(4):
        with pytest.raises(LLMError) as exc:
            await client.forecast(*forecast_input())
    assert "do-not-leak" not in str(exc.value)


async def test_install_on_demand_and_path_resolution(tmp_path: Path, cli_home: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    bindir = tmp_path / "tools"
    bindir.mkdir()
    target = cli_home / ".local/bin/codex"
    target.rename(bindir / "source")
    monkeypatch.setenv("PATH", str(bindir))
    (bindir / "sh").symlink_to("/bin/sh")
    curl = bindir / "curl"
    curl.write_text(f"""#!{sys.executable}
import sys, pathlib
assert 'https://chatgpt.com/codex/install.sh' in sys.argv
pathlib.Path(sys.argv[-1]).write_text('/bin/cp {bindir}/source "$HOME/.local/bin/codex"')
""")
    curl.chmod(0o700)
    async with running(make_settings(tmp_path)) as (app, _):
        manager = app.state.rt.oauth
        assert (await manager.start("codex_oauth"))["state"] == "installing"
        await asyncio.wait_for(manager.pending["codex_oauth"].ready.wait(), 3)
        assert manager.snapshot("codex_oauth")["state"] == "awaiting_browser"
        env = cli_env(app.state.rt.settings, "codex_oauth")
        assert binary("codex_oauth", env) == str(target)
        await manager.logout("codex_oauth")
        target.rename(bindir / "codex")
        assert binary("codex_oauth", env) == str(bindir / "codex")
