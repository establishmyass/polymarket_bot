"""Zero-key RSS + optional search research aggregation package."""

from polybot.research.aggregator import (
    DEFAULT_RESEARCH_CACHE_TTL_SECONDS,
    CompositeResearcher,
    ResearchAggregator,
    compute_news_hash,
    normalize_title_for_dedup,
    normalize_url_for_dedup,
)
from polybot.research.rss import (
    MAX_RSS_PAYLOAD_BYTES,
    ResearchSafetyError,
    RssNewsAdapter,
    build_google_news_rss_url,
    build_search_query,
    is_safe_research_url,
    parse_rss_entries,
    safe_http_get,
)
from polybot.research.search import (
    BraveSearchAdapter,
    ExaSearchAdapter,
    ResearchProvider,
    SearxngSearchAdapter,
    TavilySearchAdapter,
)

__all__ = [
    "BraveSearchAdapter",
    "CompositeResearcher",
    "DEFAULT_RESEARCH_CACHE_TTL_SECONDS",
    "ExaSearchAdapter",
    "MAX_RSS_PAYLOAD_BYTES",
    "ResearchAggregator",
    "ResearchProvider",
    "ResearchSafetyError",
    "RssNewsAdapter",
    "SearxngSearchAdapter",
    "TavilySearchAdapter",
    "build_google_news_rss_url",
    "build_search_query",
    "compute_news_hash",
    "is_safe_research_url",
    "normalize_title_for_dedup",
    "normalize_url_for_dedup",
    "parse_rss_entries",
    "safe_http_get",
]
