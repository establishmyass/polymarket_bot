"""Process entry: build the web app and serve it until SIGTERM."""

from __future__ import annotations

import copy
import logging
from collections.abc import Callable
from types import FrameType
from typing import Any

import uvicorn
from fastapi import FastAPI
from uvicorn.config import LOGGING_CONFIG

from polybot.config import Settings, install_log_redaction
from polybot.runtime_bridge import build_trader_factory
from polybot.web.api import Runtime, Trader
from polybot.web.app import create_app

log = logging.getLogger(__name__)
GRACE_SECONDS = 10  # below the container's StopTimeout=20, so the drain finishes before SIGKILL


def build_app(
    settings: Settings,
    *,
    debug: bool = False,
    trader_factory: Callable[[Runtime], Trader] | None = None,
) -> FastAPI:
    factory = build_trader_factory() if trader_factory is None else trader_factory
    return create_app(settings, trader_factory=factory, debug=debug)


def log_config() -> dict[str, Any]:
    """uvicorn's logging, with access lines through the plain formatter.

    The redaction filter renders each message and drops its args; uvicorn's access
    formatter unpacks those args and would fail on every request.
    """
    config = copy.deepcopy(LOGGING_CONFIG)
    config["formatters"]["access"] = dict(config["formatters"]["default"])
    return config


class Server(uvicorn.Server):
    """On SIGTERM, ends open live-update streams at once so the drain doesn't wait for them."""

    def handle_exit(self, sig: int, frame: FrameType | None) -> None:
        rt = getattr(self.config.app.state, "rt", None)
        if rt is not None:
            rt.hub.close()
        super().handle_exit(sig, frame)


def serve(settings: Settings, *, debug: bool = False) -> None:
    app = build_app(settings, debug=debug)
    config = uvicorn.Config(
        app,
        host=settings.host,
        port=settings.port,
        proxy_headers=True,
        # Only the verified proxy may set the client address; never "*".
        forwarded_allow_ips=",".join(sorted(settings.trusted_proxies)) or "127.0.0.1",
        server_header=False,
        timeout_graceful_shutdown=GRACE_SECONDS,
        log_level="debug" if debug else "info",
        log_config=log_config(),
    )
    install_log_redaction(settings)  # after Config, which sets up uvicorn's loggers
    log.info("Serving the console on %s:%s in %s mode", settings.host, settings.port, settings.trading_mode.value)
    Server(config).run()


def cli_entry() -> None:
    from polybot.cli import cli_entry as entry

    entry()


if __name__ == "__main__":
    cli_entry()
