"""FastAPI application: public shell and assets, security headers, lifecycle.

Public: ``/healthz``, ``/``, ``/static/<build>/...``, ``GET /api/auth/session`` and ``POST /api/auth/login``. None of
them holds user or trading data, so alert links opened from Telegram or webmail (which
arrive without the ``SameSite=Strict`` cookie) still load the page. Everything else under
``/api`` needs the session (see ``api.guard``).
"""

from __future__ import annotations

import fcntl
import hashlib
import os
import stat
import time
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from pathlib import Path, PurePosixPath

import orjson
from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.datastructures import MutableHeaders
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from polybot.config import Settings
from polybot.db import Database
from polybot.security import check_secret_path
from polybot.web.api import REAL, Runtime, Trader, TradeRefused, guard, refused, router

STATIC = Path(__file__).parent / "static"
CSP = (
    "default-src 'none'; script-src 'self'; style-src 'self'; img-src 'self'; font-src 'self'; "
    "connect-src 'self'; form-action 'self'; base-uri 'none'; frame-ancestors 'none'; "
    "require-trusted-types-for 'script'"
)
# Explicit, because slim containers have no /etc/mime.types and would guess wrong.
TYPES = {
    ".js": "text/javascript; charset=utf-8",
    ".css": "text/css; charset=utf-8",
    ".woff2": "font/woff2",
    ".svg": "image/svg+xml",
    ".txt": "text/plain; charset=utf-8",
}
IMMUTABLE = "public, max-age=31536000, immutable"


def load_assets(root: Path = STATIC) -> tuple[dict[str, bytes], str]:
    """Every static file, read once, and the content hash that names this build."""
    files = {
        p.relative_to(root).as_posix(): p.read_bytes()
        for p in sorted(root.rglob("*"))
        if p.is_file() and not p.name.startswith(".")
    }
    digest = hashlib.sha256()
    for name, data in files.items():
        digest.update(name.encode() + b"\0" + data + b"\0")
    return files, digest.hexdigest()[:16]


class SecurityHeaders:
    """Sets the policy on every response, so it holds without Caddy too."""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        api = scope["path"].startswith("/api/")
        json_start = None

        async def send_with_headers(message: Message) -> None:
            nonlocal json_start
            if message["type"] == "http.response.start":
                headers = MutableHeaders(scope=message)
                headers["Content-Security-Policy"] = CSP
                headers["X-Content-Type-Options"] = "nosniff"
                headers["Referrer-Policy"] = "no-referrer"
                if api:
                    headers["Cache-Control"] = "no-store"
                    if headers.get("content-type", "").startswith("application/json"):
                        json_start = message
                        return
            elif json_start is not None:
                # JSON responses are single bodies. Redact decoded strings, including escaped keys.
                redact = scope["app"].state.rt.db.redactor.scrub_public
                message["body"] = orjson.dumps(redact(orjson.loads(message["body"])))
                MutableHeaders(scope=json_start)["content-length"] = str(len(message["body"]))
                await send(json_start)
                json_start = None
            await send(message)

        # Check access before FastAPI attempts to decode even a malformed request body.
        if api and (scope["method"], scope["path"]) not in {
            ("POST", "/api/auth/login"), ("GET", "/api/auth/session"),
        }:
            request = Request(scope)
            try:
                request.state.session = await guard(request, request.app.state.rt)
            except HTTPException as exc:
                error = JSONResponse({"detail": exc.detail}, status_code=exc.status_code)
                await error(scope, receive, send_with_headers)
                return
        await self.app(scope, receive, send_with_headers)


@asynccontextmanager
async def data_lease(settings: Settings) -> AsyncIterator[Database]:
    """The owner-only database, locked so one process at a time can trade or change secrets."""
    db = Database(settings.db_path, paper_starting_balance_usd=settings.paper_starting_balance_usd)
    check_secret_path(settings.data_path)
    settings.data_path.mkdir(mode=0o700, parents=True, exist_ok=True)
    lease = os.open(settings.data_path, os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        try:
            fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise RuntimeError("Trading data directory is already in use") from None
        for suffix in ("", "-wal", "-shm"):
            path = Path(str(settings.db_path) + suffix)
            check_secret_path(path)
            if path.exists():
                info = path.stat()
                if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_uid != os.getuid():
                    raise PermissionError("Expected an owner-only database file")
                path.chmod(0o600)
            elif not suffix:
                path.touch(mode=0o600, exist_ok=False)
        await db.connect()
        yield db
    finally:
        os.close(lease)
        await db.close()


def create_app(
    settings: Settings | None = None,
    *,
    trader_factory: Callable[[Runtime], Trader] | None = None,
    debug: bool = False,
) -> FastAPI:
    """Build the dashboard app.

    ``trader_factory`` receives the started ``Runtime`` (database, hub, settings) and
    returns the trading side; ``main.py`` attaches ``BotEngine`` + ``PolymarketAdapter``
    here. Without it the dashboard runs on the database alone.
    """
    settings = settings or Settings()
    files, build = load_assets()
    shell = files["index.html"].replace(b"{{BUILD}}", build.encode())
    started = time.time()

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        async with data_lease(settings) as db:
            rt = None
            try:
                rt = await Runtime.open(settings, db, build=build)
                if rt.mode in REAL and rt.verifier is None:
                    raise RuntimeError(f"A working dashboard password is required for {rt.mode} mode")
                app.state.rt = rt
                if trader_factory is not None:
                    rt.trader = trader_factory(rt)
                    await rt.trader.start()
                yield
            finally:
                if rt is not None:
                    rt.hub.close()
                    await rt.oauth.aclose()
                    if rt.trader is not None:
                        await rt.trader.stop()

    app = FastAPI(
        title="polybot",
        lifespan=lifespan,
        docs_url=None,
        redoc_url=None,
        openapi_url=None,
    )
    app.add_middleware(SecurityHeaders)
    app.add_exception_handler(TradeRefused, refused)
    app.include_router(router)

    @app.exception_handler(RequestValidationError)
    async def invalid_input(_request: Request, _exc: RequestValidationError) -> JSONResponse:
        return JSONResponse({"detail": "Invalid input. Check the supplied values."}, status_code=422)

    @app.get("/healthz", include_in_schema=False)
    async def healthz() -> dict[str, object]:
        return {"ok": True, "build": build, "uptime": round(time.time() - started)}

    @app.get("/", include_in_schema=False)
    async def index() -> Response:
        return Response(shell, media_type="text/html; charset=utf-8", headers={"Cache-Control": "no-cache"})

    @app.get("/static/{tag}/{path:path}", include_in_schema=False)
    async def static(tag: str, path: str) -> Response:
        body = files.get(path)
        if body is None or path == "index.html":
            raise HTTPException(404)
        # An old tab asking for an old build gets today's file, uncached; clock.build offers a reload.
        return Response(
            body,
            media_type=TYPES.get(PurePosixPath(path).suffix, "application/octet-stream"),
            headers={"Cache-Control": IMMUTABLE if tag == build else "no-cache"},
        )

    return app
