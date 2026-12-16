"""Optional async search adapters (SearXNG, Tavily, Exa, Brave) activated by config."""

from __future__ import annotations

import logging
from typing import Any, Protocol
from urllib.parse import urlsplit

import httpx

from polybot.config import sanitize_url
from polybot.endpoints import EndpointTransport
from polybot.models import ResearchSnippet
from polybot.research.rss import (
    MAX_RSS_PAYLOAD_BYTES,
    ResearchSafetyError,
    build_search_query,
    clean_html_text,
    is_safe_research_url,
    normalize_published_at,
    safe_http_get,
)

logger = logging.getLogger(__name__)


class ResearchProvider(Protocol):
    """Protocol implemented by RSS and optional search research providers."""

    name: str

    async def search(self, query: str, *, max_results: int = 8) -> list[ResearchSnippet]: ...

    async def aclose(self) -> None: ...


class SearxngSearchAdapter:
    """Self-hosted SearXNG JSON search adapter (explicitly permits its configured host)."""

    name: str = "searxng"

    def __init__(
        self,
        *,
        base_url: str,
        timeout_seconds: float = 12.0,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self._allowed_host = urlsplit(self.base_url).hostname or ""
        self._owns_client = http_client is None
        self._client = http_client or httpx.AsyncClient(timeout=timeout_seconds, transport=EndpointTransport(allow_local=True))

    async def aclose(self) -> None:
        if self._owns_client:
            await self._client.aclose()

    async def search(self, query: str, *, max_results: int = 8) -> list[ResearchSnippet]:
        url = f"{self.base_url}/search"
        resp = await safe_http_get(
            self._client,
            url,
            params={
                "q": build_search_query(query),
                "format": "json",
                "categories": "news,general",
            },
            allow_private_host=self._allowed_host,
            max_bytes=MAX_RSS_PAYLOAD_BYTES,
        )
        resp.raise_for_status()
        payload = resp.json()
        raw_results = payload.get("results", []) if isinstance(payload, dict) else []

        snippets: list[ResearchSnippet] = []
        for item in raw_results:
            if not isinstance(item, dict):
                continue
            link = str(item.get("url", "")).strip()
            title = clean_html_text(str(item.get("title", "")))
            if not title or not link or not is_safe_research_url(link):
                continue
            published, is_future = normalize_published_at(
                str(item.get("publishedDate") or "").strip() or None
            )
            if is_future:
                continue
            snippets.append(
                ResearchSnippet(
                    id=len(snippets) + 1,
                    title=title[:240],
                    url=link,
                    source=str(item.get("engine") or "SearXNG")[:80],
                    published_at=published,
                    summary=clean_html_text(str(item.get("content", "")))[:400],
                )
            )
            if len(snippets) >= max_results:
                break
        return snippets


class TavilySearchAdapter:
    """Tavily Search API async adapter."""

    name: str = "tavily"

    def __init__(
        self,
        *,
        api_key: str,
        endpoint: str = "https://api.tavily.com/search",
        timeout_seconds: float = 15.0,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        self._api_key = api_key.strip()
        self.endpoint = endpoint
        self._owns_client = http_client is None
        self._client = http_client or httpx.AsyncClient(timeout=timeout_seconds)

    async def aclose(self) -> None:
        if self._owns_client:
            await self._client.aclose()

    async def search(self, query: str, *, max_results: int = 8) -> list[ResearchSnippet]:
        resp = await self._client.post(
            self.endpoint,
            json={
                "api_key": self._api_key,
                "query": build_search_query(query),
                "search_depth": "basic",
                "topic": "news",
                "max_results": max_results,
            },
        )
        if resp.status_code >= 400:
            logger.warning("Tavily HTTP %d (%s)", resp.status_code, sanitize_url(self.endpoint))
            resp.raise_for_status()
        if len(resp.content) > MAX_RSS_PAYLOAD_BYTES:
            raise ResearchSafetyError("Tavily payload exceeded limit")
        payload = resp.json()
        raw_results = payload.get("results", []) if isinstance(payload, dict) else []

        snippets: list[ResearchSnippet] = []
        for item in raw_results:
            if not isinstance(item, dict):
                continue
            link = str(item.get("url", "")).strip()
            title = clean_html_text(str(item.get("title", "")))
            if not title or not link or not is_safe_research_url(link):
                continue
            published, is_future = normalize_published_at(
                str(item.get("published_date") or "").strip() or None
            )
            if is_future:
                continue
            snippets.append(
                ResearchSnippet(
                    id=len(snippets) + 1,
                    title=title[:240],
                    url=link,
                    source="Tavily",
                    published_at=published,
                    summary=clean_html_text(str(item.get("content", "")))[:400],
                )
            )
            if len(snippets) >= max_results:
                break
        return snippets


class ExaSearchAdapter:
    """Exa Search API async adapter."""

    name: str = "exa"

    def __init__(
        self,
        *,
        api_key: str,
        endpoint: str = "https://api.exa.ai/search",
        timeout_seconds: float = 15.0,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        self._api_key = api_key.strip()
        self.endpoint = endpoint
        self._owns_client = http_client is None
        self._client = http_client or httpx.AsyncClient(timeout=timeout_seconds)

    async def aclose(self) -> None:
        if self._owns_client:
            await self._client.aclose()

    async def search(self, query: str, *, max_results: int = 8) -> list[ResearchSnippet]:
        resp = await self._client.post(
            self.endpoint,
            headers={"x-api-key": self._api_key, "Content-Type": "application/json"},
            json={
                "query": build_search_query(query),
                "numResults": max_results,
                "contents": {"text": {"maxCharacters": 400}},
            },
        )
        if resp.status_code >= 400:
            logger.warning("Exa HTTP %d (%s)", resp.status_code, sanitize_url(self.endpoint))
            resp.raise_for_status()
        if len(resp.content) > MAX_RSS_PAYLOAD_BYTES:
            raise ResearchSafetyError("Exa payload exceeded limit")
        payload = resp.json()
        raw_results = payload.get("results", []) if isinstance(payload, dict) else []

        snippets: list[ResearchSnippet] = []
        for item in raw_results:
            if not isinstance(item, dict):
                continue
            link = str(item.get("url", "")).strip()
            title = clean_html_text(str(item.get("title", "")))
            if not title or not link or not is_safe_research_url(link):
                continue
            published, is_future = normalize_published_at(
                str(item.get("publishedDate") or "").strip() or None
            )
            if is_future:
                continue
            snippets.append(
                ResearchSnippet(
                    id=len(snippets) + 1,
                    title=title[:240],
                    url=link,
                    source="Exa",
                    published_at=published,
                    summary=clean_html_text(str(item.get("text", item.get("summary", ""))))[:400],
                )
            )
            if len(snippets) >= max_results:
                break
        return snippets


class BraveSearchAdapter:
    """Brave Web/News Search API async adapter."""

    name: str = "brave"

    def __init__(
        self,
        *,
        api_key: str,
        endpoint: str = "https://api.search.brave.com/res/v1/web/search",
        timeout_seconds: float = 15.0,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        self._api_key = api_key.strip()
        self.endpoint = endpoint
        self._owns_client = http_client is None
        self._client = http_client or httpx.AsyncClient(timeout=timeout_seconds)

    async def aclose(self) -> None:
        if self._owns_client:
            await self._client.aclose()

    async def search(self, query: str, *, max_results: int = 8) -> list[ResearchSnippet]:
        resp = await safe_http_get(
            self._client,
            self.endpoint,
            headers={
                "Accept": "application/json",
                "X-Subscription-Token": self._api_key,
            },
            params={"q": build_search_query(query), "count": max_results},
            max_bytes=MAX_RSS_PAYLOAD_BYTES,
        )
        if resp.status_code >= 400:
            logger.warning("Brave HTTP %d (%s)", resp.status_code, sanitize_url(self.endpoint))
            resp.raise_for_status()
        payload = resp.json()
        raw_results: list[dict[str, Any]] = []
        if isinstance(payload, dict):
            news = payload.get("news", {})
            if isinstance(news, dict) and isinstance(news.get("results"), list):
                raw_results.extend(news["results"])
            web = payload.get("web", {})
            if isinstance(web, dict) and isinstance(web.get("results"), list):
                raw_results.extend(web["results"])

        snippets: list[ResearchSnippet] = []
        for item in raw_results:
            if not isinstance(item, dict):
                continue
            link = str(item.get("url", "")).strip()
            title = clean_html_text(str(item.get("title", "")))
            if not title or not link or not is_safe_research_url(link):
                continue
            published, is_future = normalize_published_at(
                str(item.get("page_age") or item.get("age") or "").strip() or None
            )
            if is_future:
                continue
            snippets.append(
                ResearchSnippet(
                    id=len(snippets) + 1,
                    title=title[:240],
                    url=link,
                    source="Brave",
                    published_at=published,
                    summary=clean_html_text(str(item.get("description", "")))[:400],
                )
            )
            if len(snippets) >= max_results:
                break
        return snippets
