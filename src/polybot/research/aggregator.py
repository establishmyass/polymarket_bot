"""Concurrent research aggregator with provider fairness, freshness gating, syndication dedup, and TTL cache."""

from __future__ import annotations

import asyncio
import hashlib
import logging
import os
import re
import time
from collections import deque
from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Any
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import httpx

from polybot.config import Settings
from polybot.models import ResearchBundle, ResearchSnippet
from polybot.research.rss import (
    FRESH_CATALYST_MAX_HOURS,
    RssNewsAdapter,
    build_search_query,
    classify_snippet_freshness,
    normalize_published_at,
)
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
_WIRE_PREFIX_RE = re.compile(
    r"^(?:(?:update|rpt|corrected|exclusive|breaking|analysis|factbox)\s*\d*\s*[-:]\s*|"
    r"(?:reuters|ap|associated press|bloomberg|afp|cnbc|wsj|ft|bbc)\s*[-:|]\s*)+",
    re.IGNORECASE,
)
_WIRE_SUFFIX_RE = re.compile(
    r"(?:\s*[-|–—]\s*(?:reuters|ap|associated press|bloomberg|yahoo finance|msn|"
    r"investing\.com|marketwatch|cnbc|wsj|financial times|ft|bbc|forbes|benzinga|"
    r"seeking alpha|google news))+\s*$",
    re.IGNORECASE,
)
_STOPWORDS = frozenset({
    "a", "an", "and", "are", "as", "at", "be", "by", "for", "from",
    "in", "is", "it", "of", "on", "or", "that", "the", "to", "with",
})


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
    """Normalize headline text for case-, punctuation-, and wire-tag-insensitive deduplication."""
    stripped = _WIRE_PREFIX_RE.sub("", title.strip())
    stripped = _WIRE_SUFFIX_RE.sub("", stripped)
    return _NON_ALNUM_RE.sub(" ", stripped.lower()).strip()


def _headline_content_tokens(norm_title: str) -> frozenset[str]:
    return frozenset(
        tok for tok in norm_title.split() if (tok.isdigit() or len(tok) >= 2) and tok not in _STOPWORDS
    )


def is_syndicated_duplicate(
    norm_title: str,
    seen_titles: set[str],
    seen_token_sets: list[frozenset[str]],
    *,
    jaccard_threshold: float = 0.80,
) -> bool:
    """Detect exact or near-identical syndicated wire headlines across different domains."""
    if not norm_title:
        return False
    if norm_title in seen_titles:
        return True
    tokens = _headline_content_tokens(norm_title)
    if len(tokens) < 4:
        return False
    for existing in seen_token_sets:
        if len(existing) < 4:
            continue
        intersection = len(tokens & existing)
        union = len(tokens | existing)
        if union > 0 and (intersection / union) >= jaccard_threshold:
            return True
    return False


def normalize_summary_for_hash(summary: str) -> str:
    """Normalize summary text so silent article revisions trigger a new news hash."""
    return _NON_ALNUM_RE.sub(" ", (summary or "").lower()).strip()


def compute_news_hash(snippets: Sequence[ResearchSnippet]) -> str:
    """Compute a deterministic SHA-256 hash over URL, title, normalized summary, and UTC timestamp."""
    canonical_items: list[str] = []
    for s in snippets:
        norm_ts, _ = normalize_published_at(s.published_at)
        ts_token = norm_ts or (s.published_at or "").strip()
        canonical_items.append(
            f"{normalize_url_for_dedup(s.url)}|"
            f"{normalize_title_for_dedup(s.title)}|"
            f"{normalize_summary_for_hash(s.summary)}|"
            f"{ts_token}"
        )
    canonical_items.sort()
    joined = "\n".join(canonical_items).encode("utf-8")
    return hashlib.sha256(joined).hexdigest()


def classify_bundle_freshness(
    bundle: ResearchBundle,
    *,
    now: datetime | None = None,
    fresh_hours: float = FRESH_CATALYST_MAX_HOURS,
) -> dict[int, dict[str, Any]]:
    """Classify each snippet in ``bundle`` with age in hours and catalyst/historical tags."""
    ref_now = now or bundle.fetched_at or datetime.now(UTC)
    return {
        snippet.id: classify_snippet_freshness(
            snippet.published_at,
            now=ref_now,
            fresh_hours=fresh_hours,
        )
        for snippet in bundle.snippets
    }


def _secret_str(val: object) -> str:
    if val is None:
        return ""
    if hasattr(val, "get_secret_value"):
        return str(val.get_secret_value()).strip()
    return str(val).strip()


class ResearchAggregator:
    """Fans out research across RSS and optional search providers with fair quotas, freshness, and caching."""

    def __init__(
        self,
        providers: Sequence[ResearchProvider],
        *,
        cache_ttl_seconds: int | None = None,
        max_snippets: int = 10,
        fresh_catalyst_hours: float = FRESH_CATALYST_MAX_HOURS,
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
        self.fresh_catalyst_hours = max(1.0, float(fresh_catalyst_hours))

        self._cache: dict[str, tuple[float, ResearchBundle]] = {}
        self.last_source_counts: dict[str, int] = {}
        self.last_selected_counts: dict[str, int] = {}
        self.last_errors: dict[str, str] = {}
        self.last_fetched_at: datetime | None = None
        self.last_freshness_metadata: dict[int, dict[str, Any]] = {}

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
        now: datetime | None = None,
    ) -> ResearchBundle:
        """Fetch, isolate errors, fairly interleave across providers, deduplicate, hash, and cache."""
        cache_key = normalize_title_for_dedup(build_search_query(query))
        now_m = time.monotonic() if now_monotonic is None else now_monotonic
        ref_now = (now or datetime.now(UTC)).astimezone(UTC)

        if use_cache and self.cache_ttl_seconds > 0 and cache_key in self._cache:
            cached_at, cached_bundle = self._cache[cache_key]
            if (now_m - cached_at) < self.cache_ttl_seconds:
                return cached_bundle

        limit = max_snippets or self.max_snippets
        source_counts: dict[str, int] = {p.name: 0 for p in self.providers}
        selected_counts: dict[str, int] = {p.name: 0 for p in self.providers}
        errors: dict[str, str] = {}

        if not self.providers:
            bundle = ResearchBundle(
                query=query,
                snippets=[],
                news_hash=compute_news_hash([]),
                fetched_at=ref_now,
                source_counts={},
            )
            self.last_source_counts = {}
            self.last_selected_counts = {}
            self.last_errors = {}
            self.last_fetched_at = bundle.fetched_at
            self.last_freshness_metadata = {}
            return bundle

        raw_batches = await asyncio.gather(
            *(p.search(query, max_results=limit) for p in self.providers),
            return_exceptions=True,
        )

        # Normalize timestamps, reject future-dated entries, and prioritize fresher items per provider
        provider_queues: list[tuple[str, deque[ResearchSnippet]]] = []
        for provider, batch in zip(self.providers, raw_batches, strict=True):
            if isinstance(batch, BaseException):
                logger.warning("Research provider %s failed: %s", provider.name, type(batch).__name__)
                errors[provider.name] = type(batch).__name__
                source_counts[provider.name] = 0
                continue

            cleaned_items: list[tuple[int, float, ResearchSnippet]] = []
            for idx, item in enumerate(batch):
                norm_pub, is_future = normalize_published_at(item.published_at, now=ref_now)
                if is_future:
                    continue
                updated_item = (
                    item.model_copy(update={"published_at": norm_pub})
                    if norm_pub != item.published_at
                    else item
                )
                freshness = classify_snippet_freshness(
                    updated_item.published_at,
                    now=ref_now,
                    fresh_hours=self.fresh_catalyst_hours,
                )
                # Fresh catalysts first (tier 0), undated second (tier 1), historical archive third (tier 2)
                if freshness["is_fresh_catalyst"]:
                    tier = 0
                    age_sort = float(freshness["age_hours"] or 0.0)
                elif freshness["age_hours"] is None:
                    tier = 1
                    age_sort = float(idx)
                else:
                    tier = 2
                    age_sort = float(freshness["age_hours"])
                cleaned_items.append((tier, age_sort, updated_item))

            cleaned_items.sort(key=lambda tup: (tup[0], tup[1]))
            source_counts[provider.name] = len(cleaned_items)
            if cleaned_items:
                provider_queues.append((provider.name, deque(item for _, _, item in cleaned_items)))

        # Fair round-robin interleaving across providers prevents RSS from starving search providers
        seen_urls: set[str] = set()
        seen_titles: set[str] = set()
        seen_token_sets: list[frozenset[str]] = []
        deduped: list[ResearchSnippet] = []

        while provider_queues and len(deduped) < limit:
            next_round: list[tuple[str, deque[ResearchSnippet]]] = []
            for provider_name, queue in provider_queues:
                if len(deduped) >= limit:
                    break
                added_for_provider = False
                while queue and not added_for_provider:
                    item = queue.popleft()
                    norm_url = normalize_url_for_dedup(item.url)
                    norm_title = normalize_title_for_dedup(item.title)
                    if norm_url in seen_urls or is_syndicated_duplicate(
                        norm_title, seen_titles, seen_token_sets
                    ):
                        continue
                    seen_urls.add(norm_url)
                    if norm_title:
                        seen_titles.add(norm_title)
                        tokens = _headline_content_tokens(norm_title)
                        if len(tokens) >= 4:
                            seen_token_sets.append(tokens)
                    deduped.append(item.model_copy(update={"id": len(deduped) + 1}))
                    selected_counts[provider_name] = selected_counts.get(provider_name, 0) + 1
                    added_for_provider = True
                if queue:
                    next_round.append((provider_name, queue))
            provider_queues = next_round

        news_hash = compute_news_hash(deduped)
        bundle = ResearchBundle(
            query=query,
            snippets=deduped,
            news_hash=news_hash,
            fetched_at=ref_now,
            source_counts=source_counts,
        )

        self.last_source_counts = dict(source_counts)
        self.last_selected_counts = dict(selected_counts)
        self.last_errors = dict(errors)
        self.last_fetched_at = bundle.fetched_at
        self.last_freshness_metadata = classify_bundle_freshness(
            bundle,
            now=ref_now,
            fresh_hours=self.fresh_catalyst_hours,
        )

        if use_cache and self.cache_ttl_seconds > 0:
            self._cache[cache_key] = (now_m, bundle)

        return bundle


CompositeResearcher = ResearchAggregator
