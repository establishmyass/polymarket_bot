"""Concurrent research aggregator with deduplication, deterministic news_hash, and TTL cache."""

from __future__ import annotations

import asyncio
import hashlib
import logging
import os
import re
import time
from collections.abc import Sequence
from datetime import UTC, datetime
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import httpx

from polybot.config import Settings
from polybot.models import ResearchBundle, ResearchSnippet
from polybot.research.rss import RssNewsAdapter, build_search_query
from polybot.research.search import (
    BraveSearchAdapter,
    ExaSearchAdapter,
    ResearchProvider,
    SearxngSearchAdapter,
    TavilySearchAdapter,
)

logger = logging.getLogger(__name__)

DEFAULT_RESEARCH_CACHE_TTL_SECONDS = 900  # 15 minutes
_NON_ALNUM_RE = re.compile(r"[^a-z0-9]+")
_TRACKING_PARAM_PREFIXES = ("utm_", "fbclid", "gclid", "mc_cid", "mc_eid", "ref", "oc")


def normalize_url_for_dedup(url: str) -> str:
    """Canonicalize a URL by lowering host, dropping fragments & tracking query parameters."""
    try:
        parts = urlsplit(url.strip())
    except ValueError:
        return url.strip().lower()
    scheme = parts.scheme.lower()
    host = (parts.hostname or "").lower()
    netloc = f"{host}:{parts.port}" if parts.port else host
    path = parts.path.rstrip("/") or "/"
    filtered_qs = [
        (k, v)
        for k, v in parse_qsl(parts.query, keep_blank_values=False)
        if not any(k.lower().startswith(pref) for pref in _TRACKING_PARAM_PREFIXES)
    ]
    query = urlencode(sorted(filtered_qs))
    return urlunsplit((scheme, netloc, path, query, ""))


def normalize_title_for_dedup(title: str) -> str:
    """Normalize headline text for case- and punctuation-insensitive deduplication."""
    return _NON_ALNUM_RE.sub(" ", title.lower()).strip()


def compute_news_hash(snippets: Sequence[ResearchSnippet]) -> str:
    """Compute a deterministic SHA-256 hash over deduplicated snippet URLs and titles."""
    canonical_items = sorted(
        f"{normalize_url_for_dedup(s.url)}|{normalize_title_for_dedup(s.title)}"
        for s in snippets
    )
    joined = "\n".join(canonical_items).encode("utf-8")
    return hashlib.sha256(joined).hexdigest()


def _secret_str(val: object) -> str:
    if val is None:
        return ""
    if hasattr(val, "get_secret_value"):
        return str(val.get_secret_value()).strip()
    return str(val).strip()


class ResearchAggregator:
    """Fans out research across RSS and optional search providers with caching and error isolation."""

    def __init__(
        self,
        providers: Sequence[ResearchProvider],
        *,
        cache_ttl_seconds: int | None = None,
        max_snippets: int = 10,
    ) -> None:
        self.providers: list[ResearchProvider] = list(providers)
        env_ttl = os.environ.get("RESEARCH_CACHE_TTL_SECONDS", "").strip()
        if cache_ttl_seconds is not None:
            self.cache_ttl_seconds = max(0, int(cache_ttl_seconds))
        elif env_ttl.isdigit():
            self.cache_ttl_seconds = max(0, int(env_ttl))
        else:
            self.cache_ttl_seconds = DEFAULT_RESEARCH_CACHE_TTL_SECONDS
        self.max_snippets = max(1, max_snippets)

        self._cache: dict[str, tuple[float, ResearchBundle]] = {}
        self.last_source_counts: dict[str, int] = {}
        self.last_errors: dict[str, str] = {}
        self.last_fetched_at: datetime | None = None

    @classmethod
    def from_settings(
        cls,
        settings: Settings,
        *,
        http_client: httpx.AsyncClient | None = None,
        cache_ttl_seconds: int | None = None,
    ) -> ResearchAggregator:
        providers: list[ResearchProvider] = []
        if settings.enable_rss_news or settings.extra_rss_feed_list:
            providers.append(
                RssNewsAdapter(
                    enable_google_news=settings.enable_rss_news,
                    extra_feeds=settings.extra_rss_feed_list,
                    http_client=http_client,
                )
            )
        if settings.searxng_base_url.strip():
            providers.append(
                SearxngSearchAdapter(
                    base_url=settings.searxng_base_url.strip(),
                    http_client=http_client,
                )
            )
        if tavily_key := _secret_str(settings.tavily_api_key):
            providers.append(TavilySearchAdapter(api_key=tavily_key, http_client=http_client))
        if exa_key := _secret_str(settings.exa_api_key):
            providers.append(ExaSearchAdapter(api_key=exa_key, http_client=http_client))
        if brave_key := _secret_str(settings.brave_api_key):
            providers.append(BraveSearchAdapter(api_key=brave_key, http_client=http_client))

        return cls(providers, cache_ttl_seconds=cache_ttl_seconds)

    async def aclose(self) -> None:
        for provider in self.providers:
            await provider.aclose()

    def clear_cache(self) -> None:
        self._cache.clear()

    async def gather(
        self,
        query: str,
        *,
        max_snippets: int | None = None,
        use_cache: bool = True,
        now_monotonic: float | None = None,
    ) -> ResearchBundle:
        """Fetch, isolate errors, deduplicate, hash, and cache snippets for ``query``."""
        cache_key = normalize_title_for_dedup(build_search_query(query))
        now_m = time.monotonic() if now_monotonic is None else now_monotonic

        if use_cache and self.cache_ttl_seconds > 0 and cache_key in self._cache:
            cached_at, cached_bundle = self._cache[cache_key]
            if (now_m - cached_at) < self.cache_ttl_seconds:
                return cached_bundle

        limit = max_snippets or self.max_snippets
        source_counts: dict[str, int] = {p.name: 0 for p in self.providers}
        errors: dict[str, str] = {}

        if not self.providers:
            bundle = ResearchBundle(
                query=query,
                snippets=[],
                news_hash=compute_news_hash([]),
                fetched_at=datetime.now(UTC),
                source_counts={},
            )
            self.last_source_counts = {}
            self.last_errors = {}
            self.last_fetched_at = bundle.fetched_at
            return bundle

        raw_batches = await asyncio.gather(
            *(p.search(query, max_results=limit) for p in self.providers),
            return_exceptions=True,
        )

        seen_urls: set[str] = set()
        seen_titles: set[str] = set()
        deduped: list[ResearchSnippet] = []

        for provider, batch in zip(self.providers, raw_batches, strict=True):
            if isinstance(batch, BaseException):
                logger.warning("Research provider %s failed: %s", provider.name, type(batch).__name__)
                errors[provider.name] = type(batch).__name__
                source_counts[provider.name] = 0
                continue

            source_counts[provider.name] = len(batch)
            for item in batch:
                norm_url = normalize_url_for_dedup(item.url)
                norm_title = normalize_title_for_dedup(item.title)
                if norm_url in seen_urls or (norm_title and norm_title in seen_titles):
                    continue
                seen_urls.add(norm_url)
                if norm_title:
                    seen_titles.add(norm_title)
                deduped.append(
                    item.model_copy(update={"id": len(deduped) + 1})
                )
                if len(deduped) >= limit:
                    break
            if len(deduped) >= limit:
                break

        news_hash = compute_news_hash(deduped)
        bundle = ResearchBundle(
            query=query,
            snippets=deduped,
            news_hash=news_hash,
            fetched_at=datetime.now(UTC),
            source_counts=source_counts,
        )

        self.last_source_counts = dict(source_counts)
        self.last_errors = dict(errors)
        self.last_fetched_at = bundle.fetched_at

        if use_cache and self.cache_ttl_seconds > 0:
            self._cache[cache_key] = (now_m, bundle)

        return bundle


# Alias for PLAN.md naming parity
CompositeResearcher = ResearchAggregator
