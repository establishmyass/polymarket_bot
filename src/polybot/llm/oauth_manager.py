"""Drive the operator's unmodified, first-party CLIs in a private persistent HOME."""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
import platform
import pty
import re
import shutil
import signal
import tarfile
import tempfile
import termios
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any
from urllib.parse import parse_qs, urlsplit

import httpx
from pydantic import SecretStr

from polybot.config import MODELS, Settings
from polybot.security import check_secret_path

if TYPE_CHECKING:
    from polybot.runtime_settings import RuntimeStore


@dataclass(frozen=True)
class CLI:
    name: str
    installer: str
    login: tuple[str, ...]
    status: tuple[str, ...]
    logout: tuple[str, ...]
    hosts: tuple[str, ...]


CLIS = {
    "codex_oauth": CLI(
        "codex", "https://chatgpt.com/codex/install.sh",
        ("login", "--device-auth"), ("login", "status"), ("logout",),
        ("auth.openai.com", "chatgpt.com"),
    ),
    "antigravity_oauth": CLI(
        "agy", "https://antigravity.google/cli/install.sh",
        ("login", "--no-browser"), ("login", "--status"), ("logout",),
        ("accounts.google.com",),
    ),
    "claude_oauth": CLI(
        "claude", "https://claude.ai/install.sh",
        ("auth", "login", "--claudeai"), ("auth", "status"), ("auth", "logout"),
        ("claude.ai", "www.claude.ai", "platform.claude.com"),
    ),
}
ANSI = re.compile(r"\x1b\[[0-?]*[ -/]*[@-~]")
DEFAULT_TIMEOUT = 600


class OAuthError(ValueError):
    """Only operator-safe messages, never child output, codes or callback URLs."""


def cli_env(settings: Settings, provider: str) -> dict[str, str]:
    home = settings.data_path.absolute() / "home"
    check_secret_path(home)
    home.mkdir(mode=0o700, parents=True, exist_ok=True)
    home.chmod(0o700)
    env = {
        "HOME": str(home), "PATH": f"{home}/.local/bin:{os.environ.get('PATH', os.defpath)}",
        "TERM": "dumb", "NO_COLOR": "1", "LANG": "C.UTF-8", "BROWSER": "/bin/true", "DISPLAY": "",
        "CODEX_NON_INTERACTIVE": "1", "DISABLE_AUTOUPDATER": "1",
    }
    if provider == "claude_oauth" and settings.claude_code_oauth_token:
        env["CLAUDE_CODE_OAUTH_TOKEN"] = settings.claude_code_oauth_token.get_secret_value()
    return env


def binary(provider: str, env: dict[str, str]) -> str | None:
    return shutil.which(CLIS[provider].name, path=env["PATH"])


async def stop_process(proc: asyncio.subprocess.Process) -> None:
    if proc.returncode is None or proc.stdout and not proc.stdout.at_eof():
        with contextlib.suppress(ProcessLookupError):
            os.killpg(proc.pid, signal.SIGKILL)
    if proc.stdout is not None:
        while await proc.stdout.read(65536):
            pass
    await proc.wait()


async def run_cli(
    *args: str, env: dict[str, str], timeout: float, cwd: str | Path | None = None,
    stdin: bytes = b"", combine: bool = False,
) -> tuple[int, bytes]:
    """Never invoke a shell on operator input. Bound output and reap children on cancellation."""
    proc = await asyncio.create_subprocess_exec(
        *args, env=env, cwd=cwd or env["HOME"], start_new_session=True,
        stdin=asyncio.subprocess.PIPE if stdin else asyncio.subprocess.DEVNULL,
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT if combine else asyncio.subprocess.DEVNULL,
    )
    try:
        async with asyncio.timeout(timeout):
            if proc.stdin:
                proc.stdin.write(stdin)
                proc.stdin.close()
            output = bytearray()
            while chunk := await proc.stdout.read(65536):
                output.extend(chunk)
                if len(output) > 2**20:
                    raise OAuthError("CLI output exceeded the size limit.")
            return await proc.wait(), bytes(output)
    finally:
        await stop_process(proc)


def _extract_codex(archive: Path, name: str, target: Path) -> None:
    with tarfile.open(archive, "r:gz") as package:
        item = next((m for m in package if m.isfile() and Path(m.name).name == name), None)
        if item is None or item.size > 512 * 1024 * 1024:
            raise OAuthError("Invalid Codex release archive.")
        with package.extractfile(item) as source, target.open("xb") as dest:
            shutil.copyfileobj(source, dest)
    target.chmod(0o700)


async def install_cli(provider: str, env: dict[str, str]) -> str:
    spec = CLIS[provider]
    home = Path(env["HOME"])
    bindir = home / ".local/bin"
    check_secret_path(bindir)
    bindir.mkdir(mode=0o700, parents=True, exist_ok=True)
    # Download completely before execution so a failed curl cannot run a partial script.
    curl = ("curl", "-fsSL", "--proto", "=https", "--proto-redir", "=https", "--max-time", "120")
    with tempfile.TemporaryDirectory(dir=home) as work:
        script = Path(work) / "install.sh"
        code, _ = await run_cli(*curl, spec.installer, "-o", str(script), env=env, timeout=125)
        if not code:
            shell = "sh" if provider == "codex_oauth" else "bash"
            code, _ = await run_cli(shell, str(script), env=env, timeout=300)
        if not code and (found := binary(provider, env)):
            return found
        arch = platform.machine()
        if provider == "codex_oauth" and arch in ("x86_64", "aarch64"):
            name = f"codex-{arch}-unknown-linux-musl"
            url = f"https://github.com/openai/codex/releases/latest/download/{name}.tar.gz"
            archive = Path(work) / "codex.tar.gz"
            code, _ = await run_cli(*curl, url, "-o", str(archive), env=env, timeout=125)
            if not code:
                target = Path(work) / "codex"
                await asyncio.to_thread(_extract_codex, archive, name, target)
                target.replace(bindir / "codex")
                return str(bindir / "codex")
    raise OAuthError(f"Could not install {spec.name}. Check outbound HTTPS and disk space.")


def _challenge(provider: str, output: str) -> dict[str, Any] | None:
    text = ANSI.sub("", output)
    for url in re.findall(r"https://[^\s\x00-\x1f<>\"']+(?=[\s\x00-\x1f<>\"'])", text):
        parts = urlsplit(url)
        if parts.netloc.lower() not in CLIS[provider].hosts:
            continue
        if provider == "codex_oauth":
            match = re.search(r"\b[A-Z0-9]{4,5}-[A-Z0-9]{4,5}\b", text)
            if match:
                return {
                    "state": "awaiting_browser", "auth_url": url, "user_code": match[0],
                    "instructions": "Open the verification page and enter this one-time code.",
                }
        else:
            return {
                "state": "awaiting_code", "auth_url": url, "needs_code_input": True,
                "instructions": "Open the sign-in page, then paste the code or callback URL here.",
            }
    return None


@dataclass
class Login:
    state: dict[str, Any]
    ready: asyncio.Event = field(default_factory=asyncio.Event)
    task: asyncio.Task[None] | None = None
    master: int | None = None


class OAuthManager:
    def __init__(
        self, settings: Settings, store: RuntimeStore, on_change: Callable[[], Awaitable[None]],
        *, timeout: float = DEFAULT_TIMEOUT,
    ) -> None:
        self.settings = settings
        self.store = store
        self.on_change = on_change
        self.timeout = timeout
        self.pending: dict[str, Login] = {}
        self.errors: dict[str, str] = {}
        self.checked: dict[str, float] = {}
        self.models = {name: list(MODELS[name]) for name in CLIS}
        self._locks = {name: asyncio.Lock() for name in CLIS}

    def snapshot(self, provider: str) -> dict[str, Any]:
        env = cli_env(self.settings, provider)
        installed = bool(binary(provider, env))
        signed_in = installed and provider in self.settings._signed_in
        result = {
            "installed": installed, "signed_in": signed_in, "models": self.models[provider],
            "state": "signed_in" if signed_in else "signed_out" if installed else "not_installed",
        }
        if provider in self.pending:
            result.update(self.pending[provider].state)
        elif provider in self.errors:
            result.update(state="error", error=self.errors[provider])
        return result

    async def _authenticated(self, provider: str, env: dict[str, str]) -> bool:
        exe = binary(provider, env)
        if not exe:
            return False
        code, output = await run_cli(exe, *CLIS[provider].status, env=env, timeout=12, combine=True)
        if code:
            return False
        if provider == "claude_oauth":
            with contextlib.suppress(ValueError):
                info = json.loads(output)
                if isinstance(info, dict):
                    return bool(info.get("loggedIn")) and info.get("authMethod") not in ("api_key", "apiKey")
        return not re.search(rb"not (logged|signed) in|logged out|(?:with|using) an API key", output, re.I)

    async def _update(self, provider: str, signed_in: bool, *, force: bool = False) -> None:
        before = provider in self.settings._signed_in
        self.checked[provider] = time.monotonic()
        if signed_in:
            self.settings._signed_in.add(provider)
        else:
            self.settings._signed_in.discard(provider)
            self.models[provider] = list(MODELS[provider])
        if force or before != signed_in:
            await self.on_change()
        if signed_in and provider == "antigravity_oauth":
            env = cli_env(self.settings, provider)
            with contextlib.suppress(OSError, TimeoutError, OAuthError):
                code, output = await run_cli(binary(provider, env), "models", env=env, timeout=10)
                if not code:
                    text = ANSI.sub("", output.decode(errors="replace"))
                    found = re.findall(r"(?i)\b(?:gemini|claude|gpt|orchestrator)-[a-z0-9_.:-]+", text)
                    self.models[provider] = list(dict.fromkeys([*MODELS[provider], *found[:100]]))

    async def status(self, provider: str) -> dict[str, Any]:
        if provider not in self.pending and time.monotonic() - self.checked.get(provider, -60) > 30:
            async with self._locks[provider]:
                if provider not in self.pending and time.monotonic() - self.checked.get(provider, -60) > 30:
                    try:
                        valid = await self._authenticated(provider, cli_env(self.settings, provider))
                    except (OSError, OAuthError):
                        valid = False
                    await self._update(provider, valid)
        return self.snapshot(provider)

    async def _cancel(self, provider: str) -> None:
        login = self.pending.get(provider)
        if login and login.task:
            login.task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await login.task
        self.pending.pop(provider, None)
        self.errors.pop(provider, None)

    async def aclose(self) -> None:
        for provider in tuple(self.pending):
            await self._cancel(provider)

    async def start(self, provider: str, *, token: str = "") -> dict[str, Any]:
        async with self._locks[provider]:
            await self._cancel(provider)
            env = cli_env(self.settings, provider)
            installed = binary(provider, env)
            login = Login({"state": "starting" if installed else "installing"})
            self.pending[provider] = login
            login.task = asyncio.create_task(self._login(provider, login, env, token))
        if installed:
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(login.ready.wait(), timeout=1.5)
        return self.snapshot(provider)

    async def _login(self, provider: str, login: Login, env: dict[str, str], token: str) -> None:
        try:
            async with asyncio.timeout(self.timeout):
                env.pop("CLAUDE_CODE_OAUTH_TOKEN", None)
                exe = binary(provider, env) or await install_cli(provider, env)
                login.state = {"state": "starting"}
                if token and provider == "codex_oauth":
                    code, _ = await run_cli(
                        exe, "login", "--with-access-token", env=env, timeout=30,
                        stdin=(token + "\n").encode(),
                    )
                elif token and provider == "claude_oauth":
                    env["CLAUDE_CODE_OAUTH_TOKEN"] = token
                    code = 0
                else:
                    code = await self._interactive(provider, login, exe, env)
                if code or not await self._authenticated(provider, env):
                    raise OAuthError("Sign-in was not verified. Start a new sign-in and try again.")
                if provider == "claude_oauth":
                    await self.store.save({"claude_code_oauth_token": SecretStr(token)})
                await self._update(provider, True, force=True)
        except TimeoutError:
            self.errors[provider] = "Sign-in timed out. Start again."
        except OAuthError as exc:
            self.errors[provider] = str(exc)
        except Exception:
            self.errors[provider] = "The CLI could not complete sign-in. Check the installation and try again."
        finally:
            self.pending.pop(provider, None)
            login.ready.set()

    async def _interactive(self, provider: str, login: Login, exe: str, env: dict[str, str]) -> int:
        master, slave = pty.openpty()
        proc = None
        loop = asyncio.get_running_loop()
        readable = asyncio.Event()
        try:
            termios.tcsetwinsize(slave, (48, 4096))
            proc = await asyncio.create_subprocess_exec(
                exe, *CLIS[provider].login, env=env, cwd=env["HOME"], start_new_session=True,
                stdin=slave, stdout=slave, stderr=slave,
            )
            os.close(slave)
            slave = -1
            login.master = master
            os.set_blocking(master, False)
            loop.add_reader(master, readable.set)
            data = bytearray()
            while True:
                await readable.wait()
                readable.clear()
                try:
                    chunk = os.read(master, 16384)
                except BlockingIOError:
                    continue
                except OSError:
                    break
                if not chunk:
                    break
                if not login.ready.is_set():
                    data.extend(chunk)
                    if len(data) > 65536:
                        raise OAuthError("The CLI did not print a usable sign-in link.")
                    if challenge := _challenge(provider, data.decode(errors="replace")):
                        login.state = challenge
                        login.ready.set()
                        data.clear()
            return await proc.wait()
        finally:
            login.master = None
            loop.remove_reader(master)
            os.close(master)
            if slave >= 0:
                os.close(slave)
            if proc:
                await stop_process(proc)

    async def complete(self, provider: str, value: str) -> dict[str, Any]:
        value = value.strip()
        if not value or len(value) > 16384 or not all(32 < ord(c) < 127 for c in value):
            raise OAuthError("Paste a valid code or token.")
        if provider == "codex_oauth" or (provider == "claude_oauth" and value.startswith("sk-ant-oat")):
            return await self.start(provider, token=value)
        async with self._locks[provider]:
            login = self.pending.get(provider)
            if not login or login.state["state"] != "awaiting_code" or login.master is None:
                raise OAuthError("Start a new sign-in before entering a code.")
            try:
                await self._submit(provider, login, value)
            except (OSError, httpx.HTTPError, ValueError) as exc:
                if isinstance(exc, OAuthError):
                    raise
                raise OAuthError("Could not submit this code. Check the callback or restart sign-in.") from None
            login.state = {"state": "finishing"}
        if login.task:
            await asyncio.wait({login.task}, timeout=1.5)
        return self.snapshot(provider)

    async def _submit(self, provider: str, login: Login, value: str) -> None:
        auth = parse_qs(urlsplit(login.state["auth_url"]).query)
        redirect = urlsplit(auth.get("redirect_uri", [""])[0])
        pasted = urlsplit(value)
        code = value
        if pasted.scheme or value.startswith("?"):
            query = parse_qs(pasted.query)
            code = query.get("code", [""])[0]
            state = query.get("state", [""])[0]
            if state and auth.get("state") and state != auth["state"][0]:
                raise OAuthError("This code belongs to a different sign-in.")
            if provider == "claude_oauth" and redirect.scheme == "http" and redirect.hostname in ("localhost", "127.0.0.1"):
                if not redirect.port or redirect.port < 1024 or not code or not state or state != auth.get("state", [""])[0]:
                    raise OAuthError("The local callback must match the current sign-in and state.")
                if pasted.scheme and (
                    pasted.scheme != "http" or pasted.hostname not in ("localhost", "127.0.0.1")
                    or pasted.port != redirect.port or pasted.path != redirect.path or pasted.username is not None
                ):
                    raise OAuthError("This address does not match the CLI callback.")
                # Never fetch a pasted URL. The first-party CLI fixes the listener, port and path.
                target = f"http://127.0.0.1:{redirect.port}{redirect.path or '/'}"
                async with httpx.AsyncClient(timeout=5, trust_env=False, follow_redirects=False) as client:
                    response = await client.get(target, params={"code": code, "state": state})
                    if response.status_code >= 400:
                        raise OAuthError("The CLI rejected this callback. Start again.")
                return
        if not code or len(code) > 4000 or not all(32 < ord(c) < 127 for c in code):
            raise OAuthError("Paste the authorization code or a URL containing it.")
        ending = "\r\n" if provider == "claude_oauth" else "\n"
        os.write(login.master, (code + ending).encode())

    async def logout(self, provider: str) -> dict[str, Any]:
        async with self._locks[provider]:
            await self._cancel(provider)
            env = cli_env(self.settings, provider)
            env.pop("CLAUDE_CODE_OAUTH_TOKEN", None)
            if provider == "claude_oauth":
                await self.store.save({"claude_code_oauth_token": SecretStr("")})
            await self._update(provider, False, force=True)
            if exe := binary(provider, env):
                try:
                    await run_cli(exe, *CLIS[provider].logout, env=env, timeout=15)
                    if await self._authenticated(provider, env):
                        raise OAuthError("The CLI still reports an active sign-in. Retry sign-out.")
                except OSError:
                    raise OAuthError("Could not confirm CLI sign-out. Retry sign-out.") from None
        return self.snapshot(provider)
