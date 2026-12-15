"""Command line: ``polybot run | doctor | hash-password | init-wallet | render-deploy``.

``polybot`` and ``python -m polybot.cli`` share this parser; no subcommand means ``run``.
Nothing here signs, broadcasts, deploys a wallet or sends a heartbeat: ``init-wallet``
only writes an encrypted key file on this machine.
"""

from __future__ import annotations

import argparse
import asyncio
import getpass
import os
import re
import secrets
import shutil
import sqlite3
import sys
import tempfile
from pathlib import Path

from pydantic import ValidationError

from polybot.config import Settings, install_log_redaction
from polybot.models import ComponentHealth, DoctorReport, TradingMode
from polybot.security import (
    check_secret_path,
    hash_password,
    read_secret_file,
    resolve_password_verifier,
)

TEMPLATES = {
    "Caddyfile.template": "Caddyfile",
    "polymarket-bot.container.template": "polymarket-bot.container",
    "polymarket-bot.service.template": "polymarket-bot.service",
}
TOKEN = re.compile(r"__[A-Z][A-Z0-9_]*__")
DOMAIN = re.compile(r"^(?=.{1,253}$)[A-Za-z0-9](?:[A-Za-z0-9.-]*[A-Za-z0-9])?$")
SAFE_PATH = re.compile(r"^/[A-Za-z0-9._/+-]*$")  # no spaces, quotes, $ or systemd's % specifiers
IMAGE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._/:@-]*$")
DEFAULT_IMAGE = "localhost/polymarket-bot:latest"


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="polybot", description="Polymarket trading bot with a web console.")
    sub = parser.add_subparsers(dest="command", metavar="command")
    run = sub.add_parser("run", aliases=["serve"], help="serve the web console (the default)")
    run.add_argument("--debug", action="store_true", help="enable debug logging")
    doctor = sub.add_parser("doctor", help="check configuration and connections; changes and signs nothing")
    doctor.add_argument("--offline", action="store_true", help="skip the network checks")
    doctor.add_argument("--json", action="store_true", help="print the report as JSON")
    hp = sub.add_parser("hash-password", help="print a PBKDF2 hash for DASHBOARD_PASSWORD_HASH")
    hp.add_argument("--password-stdin", action="store_true", help="read the password from standard input")
    wallet = sub.add_parser("init-wallet", aliases=["generate-wallet"], help="create an encrypted wallet key file (explicit opt-in)")
    wallet.add_argument("--keystore", help="key file to create (default: WALLET_KEYSTORE_PATH or DATA_DIR/wallet.json)")
    wallet.add_argument("--password-file", help="passphrase file; created with a random passphrase if missing")
    wallet.add_argument("--print-private-key", action="store_true", help="also print the private key; only on an offline machine")
    render = sub.add_parser("render-deploy", help="render the Caddy and systemd files from .env")
    render.add_argument("--env-file", default=os.environ.get("ENV_FILE", ".env"))
    render.add_argument("--templates", default="deploy", help="directory holding the *.template files")
    render.add_argument("--out", default=os.environ.get("RENDER_DIR", "deploy/rendered"))
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    command = args.command or "run"
    if command == "hash-password":
        return cmd_hash_password(args)
    if command == "render-deploy":
        return cmd_render_deploy(args)
    env = Path(".env")
    if command != "doctor" and (env.is_symlink() or (env.exists() and not _private(env))):
        print("Use a private, owner-only .env file (chmod 600).", file=sys.stderr)
        return 2
    try:
        settings = Settings()
    except ValidationError as exc:
        # Field names and messages only: hide_input_in_errors keeps values (secrets) out.
        print(f"Configuration is invalid:\n{exc}", file=sys.stderr)
        return 2
    if command == "doctor":
        install_log_redaction(settings)
        return cmd_doctor(settings, offline=args.offline, as_json=args.json)
    if command in ("init-wallet", "generate-wallet"):
        try:
            return cmd_init_wallet(settings, args)
        except (ValueError, OSError) as exc:
            print(f"Wallet setup failed ({type(exc).__name__}). Check the file paths and owner-only permissions.", file=sys.stderr)
            return 1
    from polybot.main import serve

    serve(settings, debug=getattr(args, "debug", False))
    return 0


def cli_entry() -> None:
    sys.exit(main())


# --- hash-password ---------------------------------------------------------------------


def cmd_hash_password(args: argparse.Namespace) -> int:
    if args.password_stdin:
        password = sys.stdin.readline().rstrip("\r\n")
    else:
        password = getpass.getpass("Dashboard password: ")
        if getpass.getpass("Again: ") != password:
            print("The passwords differ. Nothing was printed.", file=sys.stderr)
            return 1
    if len(password) < 8:
        print("Use at least 8 characters.", file=sys.stderr)
        return 1
    print(hash_password(password))
    return 0


# --- init-wallet -------------------------------------------------------------------------


def _write_new(path: Path, text: str) -> None:
    """Create a 0600 file; fails if anything (even a symlink) is already there."""
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | getattr(os, "O_NOFOLLOW", 0), 0o600)
    with os.fdopen(fd, "w", encoding="utf-8") as f:
        f.write(text)
        f.flush()
        os.fsync(f.fileno())


def cmd_init_wallet(settings: Settings, args: argparse.Namespace) -> int:
    from polybot.polymarket.wallet_chain import create_keystore, load_wallet

    keystore = Path(args.keystore) if args.keystore else settings.keystore_path
    password_file = Path(args.password_file or settings.wallet_password_file.strip() or keystore.with_name("wallet.password"))
    check_secret_path(keystore)
    check_secret_path(password_file)
    if password_file.absolute() == keystore.absolute():
        raise ValueError("Passphrase and keystore paths must be distinct")
    if keystore.exists():
        print(f"{keystore} already exists. Nothing was changed; move it away first if you really want a new wallet.", file=sys.stderr)
        return 1
    keystore.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    if keystore.parent.stat().st_mode & 0o077:
        raise PermissionError("Wallet directory must have mode 0700")
    if password_file.exists():
        passphrase = read_secret_file(password_file).rstrip("\r\n")
        if len(passphrase) < 12:
            print(f"{password_file} holds a passphrase shorter than 12 characters.", file=sys.stderr)
            return 1
    else:
        password_file.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        passphrase = secrets.token_urlsafe(32)
        _write_new(password_file, passphrase + "\n")
    settings.wallet_keystore_path = str(keystore)
    address = create_keystore(settings, passphrase)
    groups = " ".join([address[:2], *re.findall(".{1,4}", address[2:])])
    print(f"Created {keystore} (mode 0600), encrypted with the passphrase in {password_file}.")
    print(f"Address: {address}")
    print(f"         {groups}")
    print("Put these in .env, then restart:")
    print(f"  WALLET_KEYSTORE_PATH={keystore}\n  WALLET_PASSWORD_FILE={password_file}\n  POLYMARKET_FUNDER_ADDRESS={address}")
    print("Back up both files. Anyone with both can spend from this wallet.")
    if args.print_private_key:
        print(f"Private key (keep it offline): {load_wallet(settings, passphrase).key.hex()}")
    return 0


# --- render-deploy -----------------------------------------------------------------------


def read_env(path: Path) -> dict[str, str]:
    from dotenv import dotenv_values

    return {k: v for k, v in dotenv_values(path, interpolate=False).items() if v is not None}


def deploy_values(env_file: Path) -> dict[str, str]:
    """Token values for the templates. setup.sh --render-only computes the same ones."""
    if env_file.is_symlink():
        raise ValueError("Refusing a linked environment file")
    env = read_env(env_file)
    port = (env.get("HOST_PORT") or "8090").strip()
    domain = (env.get("CADDY_DOMAIN") or "localhost").strip()
    mode = (env.get("CADDY_MODE") or "host").strip().lower()
    env_path = env_file.resolve()
    image = os.environ.get("IMAGE", DEFAULT_IMAGE)
    if mode not in ("host", "container", "local"):
        raise ValueError("Invalid CADDY_MODE")
    podman = shutil.which("podman") or "/usr/bin/podman"
    if not SAFE_PATH.fullmatch(podman):
        raise ValueError("Unsafe Podman executable path")
    if not re.fullmatch(r"[0-9]{1,5}", port) or not 1 <= int(port) <= 65535:
        raise ValueError(f"HOST_PORT must be a port number, not {port!r}")
    if not DOMAIN.match(domain):
        raise ValueError(f"CADDY_DOMAIN must be a plain host name, not {domain!r}")
    if not IMAGE.match(image):
        raise ValueError(f"IMAGE {image!r} is not an image name")
    if not SAFE_PATH.match(str(env_path)):
        raise ValueError(f"{env_path} has characters systemd can't take (spaces, quotes, $ or %); move it")
    return {
        "__CADDY_DOMAIN__": domain,
        # container: the bot's fixed address on Caddy's private network (compose.caddy.yaml)
        "__UPSTREAM__": "10.89.77.10:8080" if mode == "container" else f"127.0.0.1:{port}",
        "__HOST_PORT__": port,
        "__IMAGE__": image,
        "__ENV_FILE__": str(env_path),
        "__DATA_DIR__": str(env_path.parent / "data"),
        "__WANTED_BY__": "multi-user.target" if os.geteuid() == 0 else "default.target",
        "__PODMAN__": podman,
    }


def render_deploy(env_file: Path, templates: Path, out: Path) -> list[Path]:
    values = deploy_values(env_file)
    check_secret_path(out)
    for filename in (".gitignore", *TEMPLATES.values()):
        if (out / filename).is_symlink():
            raise ValueError("Refusing a linked output path")
    out.mkdir(parents=True, exist_ok=True)
    (out / ".gitignore").write_text("*\n")  # rendered files hold host paths; keep them out of git
    written = []
    for src, dest in TEMPLATES.items():
        text = (templates / src).read_text(encoding="utf-8")
        for token, value in values.items():
            text = text.replace(token, value)
        if os.geteuid() == 0:
            # UserNS=keep-id / --userns keep-id is rootless-only in Podman; omit for rootful units.
            text = "".join(
                line
                for line in text.splitlines(keepends=True)
                if not line.lstrip().startswith(("UserNS=keep-id", "--userns keep-id"))
            )
        left = sorted(set(TOKEN.findall(text)))
        if left:
            raise ValueError(f"{src} still has {', '.join(left)}")
        path = out / dest
        path.write_text(text, encoding="utf-8")
        path.chmod(0o644)  # no secrets in these; .env stays the only secret file
        written.append(path)
    return written


def cmd_render_deploy(args: argparse.Namespace) -> int:
    env_file = Path(args.env_file)
    if not env_file.is_file():
        print(f"{env_file} not found. Copy .env.example to .env or run ./setup.sh first.", file=sys.stderr)
        return 1
    try:
        written = render_deploy(env_file, Path(args.templates), Path(args.out))
    except (ValueError, OSError) as exc:
        print(f"Not rendered: {exc}", file=sys.stderr)
        return 1
    for path in written:
        print(path)
    return 0


# --- doctor ------------------------------------------------------------------------------


def _check(name: str, ok: bool, detail: str, *, status: str | None = None, fatal: bool = False) -> ComponentHealth:
    """status: ok | warn (optional, works without it) | fail (fatal) | off (not needed now)."""
    return ComponentHealth(name=name, ok=ok, status=status or ("ok" if ok else "fail" if fatal else "warn"), detail=detail)


def _private(path: Path) -> bool:
    return (not path.is_symlink() and path.is_file() and path.stat().st_uid == os.getuid()
            and path.stat().st_nlink == 1 and not path.stat().st_mode & 0o077)


def _wal_check(data: Path) -> ComponentHealth:
    db = data / "polybot.sqlite3"
    try:
        if db.exists():
            conn = sqlite3.connect(f"file:{db}?mode=ro", uri=True, timeout=5)
            try:
                journal = conn.execute("PRAGMA journal_mode").fetchone()[0]
            finally:
                conn.close()
            return _check("Database", journal == "wal", f"{db}, {journal} journal")
        if not data.exists():
            return _check("Database", True, f"{data} will be created on first run", status="ok")
        # No database yet: prove this filesystem takes WAL with a throwaway file.
        with tempfile.TemporaryDirectory(dir=data) as tmp:
            conn = sqlite3.connect(Path(tmp) / "probe.sqlite3")
            try:
                journal = conn.execute("PRAGMA journal_mode=WAL").fetchone()[0]
            finally:
                conn.close()
        return _check("Database", journal == "wal", f"not created yet; {data} supports {journal} journal", fatal=True)
    except (sqlite3.Error, OSError) as exc:
        return _check("Database", False, f"{type(exc).__name__}: {exc}", fatal=True)


def _static_check() -> ComponentHealth:
    from polybot.web.app import load_assets

    try:
        files, build = load_assets()
        html = files["index.html"].decode()
        refs = re.findall(r'"/static/\{\{BUILD\}\}/([^"]+)"', html)
        missing = [r for r in refs if r not in files]
        if not refs or missing:
            return _check("Web console files", False, f"missing: {', '.join(missing) or 'asset links'}", fatal=True)
        return _check("Web console files", True, f"{len(files)} files, build {build}")
    except (OSError, KeyError, UnicodeDecodeError) as exc:
        return _check("Web console files", False, f"{type(exc).__name__}: {exc}", fatal=True)


def _password_check(settings: Settings) -> ComponentHealth:
    value = settings.dashboard_password_hash.get_secret_value().strip() if settings.dashboard_password_hash else ""
    if not value:
        if settings.dashboard_password and settings.dashboard_password.get_secret_value().strip():
            return _check("Dashboard password", False, "only DASHBOARD_PASSWORD is set; store a hash instead (polybot hash-password)")
        return _check("Dashboard password", False, "not set, so nobody can sign in; run ./setup.sh or polybot hash-password")
    try:
        resolve_password_verifier(value, None)
    except ValueError as exc:
        return _check("Dashboard password", False, str(exc), fatal=True)
    return _check("Dashboard password", True, f"PBKDF2-SHA256, {int(value.split('$')[1]):,} iterations")


def _files_check(settings: Settings) -> list[ComponentHealth]:
    out = []
    paths = [(".env", Path(".env")), ("Session secret", settings.session_secret_path),
             ("Wallet key file", settings.keystore_path)]
    if settings.wallet_password_file:
        paths.append(("Wallet passphrase", Path(settings.wallet_password_file)))
    for label, path in paths:
        if path.exists() or path.is_symlink():
            out.append(_check(label, _private(path), f"{path} is {'0600' if _private(path) else 'not a private regular file owned by this user'}", fatal=True))
    data = settings.data_path
    if data.exists() and not os.access(data, os.W_OK | os.X_OK):
        out.append(_check("Data directory", False, f"{data} is not writable by this user", fatal=True))
    return out


def _live_check(settings: Settings) -> ComponentHealth:
    from eth_utils import is_checksum_address

    live = settings.trading_mode == TradingMode.LIVE
    funder = settings.polymarket_funder_address.strip()
    key = settings.polymarket_private_key and settings.polymarket_private_key.get_secret_value().strip()
    problems = []
    if not funder or not is_checksum_address(funder):
        problems.append("POLYMARKET_FUNDER_ADDRESS is missing or not checksummed")
    if not key and not settings.keystore_path.exists():
        problems.append("no private key or wallet key file")
    if not problems:
        return _check("Live trading keys", True, f"{settings.polymarket_wallet_type.value} wallet {funder}")
    if not live:
        return _check("Live trading keys", True, f"not needed in paper mode ({'; '.join(problems)})", status="off")
    return _check("Live trading keys", False, "; ".join(problems), fatal=True)


async def _health_diag_checks(settings: Settings) -> list[ComponentHealth]:
    """Read-only AI and news readiness checks via shared HealthDiagnostics (zero paid calls)."""
    from polybot.strategy.health import HealthDiagnostics

    diag = HealthDiagnostics(settings)
    try:
        llm = await diag.check_llm_status()
        news = diag.check_research_status()
    finally:
        await diag.aclose()
    return [
        _check("AI brain", llm.ok, llm.detail, status="ok" if llm.ok else "warn"),
        _check("News sources", news.ok, news.detail, status="ok" if news.ok else "warn"),
    ]


async def _network_checks(settings: Settings) -> list[ComponentHealth]:
    from polybot.web.api import probe

    live = settings.trading_mode == TradingMode.LIVE
    results = await asyncio.gather(*(probe(name, settings) for name in ("polygon_rpc", "polymarket", "geoblock")))
    return [_check(r["name"], r["state"] == "ok", f"{r['detail']} ({r['ms']} ms)", fatal=live) for r in results]


def run_doctor(settings: Settings, *, offline: bool) -> DoctorReport:
    checks = [
        _check("Configuration", True, f"{settings.trading_mode.value} mode, data in {settings.data_path}"),
        _wal_check(settings.data_path),
        _static_check(),
        _password_check(settings),
        *_files_check(settings),
        _live_check(settings),
        *asyncio.run(_health_diag_checks(settings)),
    ]
    if offline:
        checks.append(_check("Network", True, "skipped (--offline)", status="off"))
    else:
        checks += asyncio.run(_network_checks(settings))
    return DoctorReport(
        ok=not any(c.status == "fail" for c in checks),
        mode=settings.trading_mode,
        components=checks,
        warnings=[f"{c.name}: {c.detail}" for c in checks if c.status == "warn"],
    )


def cmd_doctor(settings: Settings, *, offline: bool, as_json: bool) -> int:
    report = run_doctor(settings, offline=offline)
    if as_json:
        print(report.model_dump_json(indent=2))
    else:
        for c in report.components:
            print(f"[{c.status:>4}] {c.name}: {c.detail}")
        problems = sum(c.status == "fail" for c in report.components)
        print("Healthy." if report.ok and not report.warnings else
              f"Usable, with {len(report.warnings)} warning(s)." if report.ok else f"{problems} problem(s) must be fixed.")
    return 0 if report.ok else 1


if __name__ == "__main__":
    cli_entry()
