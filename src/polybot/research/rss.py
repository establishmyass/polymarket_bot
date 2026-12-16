"""Zero-key Google News & extra RSS news fetcher with SSRF-safe redirects and bounded payloads."""

from __future__ import annotations

import io
import ipaddress
import logging
import re
import socket
from html import unescape
from typing import Any
from urllib.parse import quote_plus, urljoin, urlsplit

import feedparser
import httpx

from polybot.config import sanitize_url
from polybot.endpoints import EndpointTransport
from polybot.models import ResearchSnippet

logger = logging.getLogger(__name__)

MAX_RSS_PAYLOAD_BYTES = 2 * 1024 * 1024  # 2 MiB
MAX_REDIRECT_HOPS = 3

_HTML_TAG_RE = re.compile(r"<[^>]+>")
_WHITESPACE_RE = re.compile(r"\s+")
_QUESTION_PREFIX_RE = re.compile(r"^(?:will|does|do|is|are|can|has|have|did)\s+", re.IGNORECASE)
_DISALLOWED_HOSTS = frozenset({"localhost", "localhost.localdomain", "metadata.google.internal"})


class ResearchSafetyError(ValueError):
    """Raised when a research URL fails scheme or private-network SSRF checks."""


def is_safe_research_url(
    url: str,
    *,
    allow_private_host: str | None = None,
) -> bool:
    """Validate that ``url`` uses http(s) and does not point at private/loopback addresses.

    ``allow_private_host`` permits a single explicitly configured host (e.g. local SearXNG).
    """
    if not url or not isinstance(url, str):
        return False
    try:
        parts = urlsplit(url.strip())
        if parts.username is not None or parts.password is not None or parts.port == 0:
            return False
    except ValueError:
        return False

    if parts.scheme.lower() not in ("http", "https"):
        return False
    host = (parts.hostname or "").strip().rstrip(".").lower()
    if not host or "%" in host or "\\" in url or any(ch.isspace() for ch in url):
        return False

    if allow_private_host and host == allow_private_host.strip().lower():
        return True

    if host in _DISALLOWED_HOSTS or host.endswith(".local") or host.endswith(".internal"):
        return False

    try:
        ip = ipaddress.ip_address(host)
    except ValueError:
        try:
            # libc also accepts short or integer IPv4 literals.
            ip = ipaddress.ip_address(socket.inet_aton(host))
        except (OSError, UnicodeError):
            return True
    return ip.is_global and not ip.is_multicast and not ip.is_reserved


async def safe_http_get(
    client: httpx.AsyncClient,
    url: str,
    *,
    headers: dict[str, str] | None = None,
    params: dict[str, Any] | None = None,
    allow_private_host: str | None = None,
    max_bytes: int = MAX_RSS_PAYLOAD_BYTES,
) -> httpx.Response:
    """Perform an async GET with bounded redirects, SSRF checks on every hop, and body size cap."""
    current_url = url
    current_params = params

    for _hop in range(MAX_REDIRECT_HOPS + 1):
        if not is_safe_research_url(current_url, allow_private_host=allow_private_host):
            raise ResearchSafetyError(f"Blocked unsafe research URL: {sanitize_url(current_url)}")

        async with client.stream(
            "GET",
            current_url,
            headers=headers,
            params=current_params,
            follow_redirects=False,
        ) as resp:
            current_params = None
            if resp.status_code in (301, 302, 303, 307, 308):
                location = resp.headers.get("location", "").strip()
                if not location:
                    raise ResearchSafetyError("Redirect response missing Location header")
                next_url = urljoin(current_url, location)
                # A provider key or private SearXNG exception belongs to its configured origin.
                if urlsplit(next_url)[:2] != urlsplit(current_url)[:2]:
                    raise ResearchSafetyError("Cross-origin research redirect refused")
                current_url = next_url
                continue

            content_len = resp.headers.get("content-length")
            if content_len and content_len.isdigit() and int(content_len) > max_bytes:
                raise ResearchSafetyError("Research payload too large")
            body = bytearray()
            async for chunk in resp.aiter_bytes():
                if len(body) + len(chunk) > max_bytes:
                    raise ResearchSafetyError("Research payload exceeded limit")
                body.extend(chunk)
            # aiter_bytes already decoded the HTTP content encoding.
            decoded_headers = resp.headers.copy()
            decoded_headers.pop("Content-Encoding", None)
            decoded_headers.pop("Content-Length", None)
            return httpx.Response(
                resp.status_code, headers=decoded_headers, content=bytes(body), request=resp.request
            )

    raise ResearchSafetyError(f"Too many redirects (> {MAX_REDIRECT_HOPS})")


def clean_html_text(raw: str) -> str:
    """Strip HTML tags and collapse whitespace safely into plain text."""
    if not raw:
        return ""
    stripped = _HTML_TAG_RE.sub(" ", unescape(raw))
    return _WHITESPACE_RE.sub(" ", stripped).strip()


def build_search_query(question: str) -> str:
    """Distill a Polymarket market question into a concise news search query."""
    cleaned = question.strip().rstrip("?!.").strip()
    cleaned = _QUESTION_PREFIX_RE.sub("", cleaned).strip()
    # Keep first ~12 words for better news recall
    words = cleaned.split()
    return " ".join(words[:12]) if words else question.strip()


def build_google_news_rss_url(query: str) -> str:
    """Build a Google News RSS search URL for ``query``."""
    q = build_search_query(query)
    return f"https://news.google.com/rss/search?q={quote_plus(q)}&hl=en-US&gl=US&ceid=US:en"


def parse_rss_entries(
    xml_bytes: bytes | str,
    *,
    default_source: str = "rss",
    max_items: int = 8,
    filter_terms: list[str] | None = None,
) -> list[ResearchSnippet]:
    """Parse RSS/Atom XML into safe ResearchSnippet objects (http/https links only)."""
    # FeedParser also accepts paths and URLs. Feed bodies must always be treated as data.
    parsed = feedparser.parse(io.BytesIO(xml_bytes.encode() if isinstance(xml_bytes, str) else xml_bytes))
    feed_title = ""
    if hasattr(parsed, "feed") and isinstance(parsed.feed, dict):
        feed_title = str(parsed.feed.get("title", "")).strip()

    snippets: list[ResearchSnippet] = []
    lower_terms = [t.lower() for t in (filter_terms or []) if len(t) >= 4]

    for entry in getattr(parsed, "entries", []):
        title = clean_html_text(str(entry.get("title", "")))
        link = str(entry.get("link", "")).strip()
        if not title or not link:
            continue
        if not is_safe_research_url(link):
            continue

        summary = clean_html_text(str(entry.get("summary", entry.get("description", ""))))
        if lower_terms:
            haystack = f"{title} {summary}".lower()
            if not any(term in haystack for term in lower_terms):
                continue

        source_name = default_source
        raw_source = entry.get("source")
        if isinstance(raw_source, dict) and raw_source.get("title"):
            source_name = str(raw_source["title"]).strip()
        elif feed_title:
            source_name = feed_title

        raw_published = entry.get("published")
        if not raw_published and "updated" in entry:
            raw_published = entry.get("updated")
        published = str(raw_published or "").strip() or None

        snippets.append(
            ResearchSnippet(
                id=len(snippets) + 1,
                title=title[:240],
                url=link,
                source=source_name[:80],
                published_at=published,
                summary=summary[:400],
            )
        )
        if len(snippets) >= max_items:
            break
    return snippets


class RssNewsAdapter:
    """Zero-key news adapter fetching Google News RSS and configured EXTRA_RSS_FEEDS."""

    name: str = "rss"

    def __init__(
        self,
        *,
        enable_google_news: bool = True,
        extra_feeds: list[str] | None = None,
        timeout_seconds: float = 12.0,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        self.enable_google_news = enable_google_news
        self.extra_feeds = [u.strip() for u in (extra_feeds or []) if u.strip()]
        self.timeout_seconds = timeout_seconds
        self._owns_client = http_client is None
        self._client = http_client or httpx.AsyncClient(
            timeout=timeout_seconds, transport=EndpointTransport(),
            headers={"User-Agent": "polybot-research/0.1 (+https://polymarket.com)"},
        )

    async def aclose(self) -> None:
        if self._owns_client:
            await self._client.aclose()

    async def search(self, query: str, *, max_results: int = 8) -> list[ResearchSnippet]:
        results: list[ResearchSnippet] = []

        if self.enable_google_news:
            url = build_google_news_rss_url(query)
            resp = await safe_http_get(self._client, url)
            resp.raise_for_status()
            results.extend(
                parse_rss_entries(resp.content, default_source="Google News", max_items=max_results)
            )

        filter_terms = build_search_query(query).split()
        for feed_url in self.extra_feeds:
            try:
                resp = await safe_http_get(self._client, feed_url)
                resp.raise_for_status()
                results.extend(
                    parse_rss_entries(
                        resp.content,
                        default_source=sanitize_url(feed_url),
                        max_items=max_results,
                        filter_terms=filter_terms,
                    )
                )
            except Exception as exc:
                logger.warning("Extra RSS feed failed (%s): %s", sanitize_url(feed_url), type(exc).__name__)

        return results[:max_results]
