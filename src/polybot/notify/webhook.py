"""Optional generic JSON webhook notifier with tenacity retries and redacted URL logging."""

from __future__ import annotations

import logging
from datetime import UTC, datetime
from typing import Any

import httpx
from tenacity import (
    AsyncRetrying,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential_jitter,
)

from polybot.config import Settings, sanitize_url
from polybot.endpoints import EndpointTransport

logger = logging.getLogger(__name__)

_TRANSIENT_STATUSES = frozenset({408, 429, 500, 502, 503, 504})


class _WebhookTransientError(RuntimeError):
    """Retryable webhook delivery failure."""


class WebhookNotifier:
    """Async JSON webhook dispatcher with redacted logging and jittered retries."""

    def __init__(
        self,
        *,
        webhook_url: str = "",
        timeout_seconds: float = 10.0,
        max_retries: int = 3,
        retry_initial_seconds: float = 0.2,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        self._webhook_url = webhook_url.strip()
        self.timeout_seconds = timeout_seconds
        self.max_retries = max(1, max_retries)
        self.retry_initial_seconds = retry_initial_seconds
        self._owns_client = http_client is None
        self._client = http_client or httpx.AsyncClient(timeout=timeout_seconds, transport=EndpointTransport())

    @classmethod
    def from_settings(
        cls,
        settings: Settings,
        *,
        http_client: httpx.AsyncClient | None = None,
    ) -> WebhookNotifier:
        raw_url = (
            settings.webhook_url.get_secret_value().strip()
            if settings.webhook_url is not None
            else ""
        )
        return cls(webhook_url=raw_url, http_client=http_client)

    @property
    def is_configured(self) -> bool:
        return bool(self._webhook_url)

    async def aclose(self) -> None:
        if self._owns_client:
            await self._client.aclose()

    async def send_event(
        self,
        event_type: str,
        payload: dict[str, Any],
    ) -> bool:
        """POST a structured JSON event to the configured webhook URL."""
        if not self._webhook_url:
            return False

        body = {
            "event": event_type,
            "timestamp": datetime.now(UTC).isoformat(),
            "data": payload,
        }
        safe_target = sanitize_url(self._webhook_url)

        async def _deliver() -> bool:
            resp = await self._client.post(
                self._webhook_url,
                json=body,
                headers={"Content-Type": "application/json"},
            )
            if resp.status_code in _TRANSIENT_STATUSES:
                raise _WebhookTransientError(f"Webhook HTTP {resp.status_code}")
            if resp.status_code >= 400:
                logger.warning(
                    "Webhook delivery rejected (status=%d, url=%s)",
                    resp.status_code,
                    safe_target,
                )
                return False
            return True

        try:
            async for attempt in AsyncRetrying(
                stop=stop_after_attempt(self.max_retries),
                wait=wait_exponential_jitter(
                    multiplier=self.retry_initial_seconds,
                    max=4.0,
                    jitter=self.retry_initial_seconds,
                ),
                retry=retry_if_exception_type(
                    (_WebhookTransientError, httpx.TimeoutException, httpx.ConnectError)
                ),
                reraise=True,
            ):
                with attempt:
                    return await _deliver()
        except Exception as exc:
            logger.warning("Webhook delivery failed (%s): %s", safe_target, type(exc).__name__)
            return False
        return False
