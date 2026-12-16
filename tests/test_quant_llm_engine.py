"""Comprehensive unit tests for Stage 2B: LLM, Research, Quant Strategy, BotEngine & Notify."""

from __future__ import annotations

import asyncio
import json
import math
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import httpx
import pytest
from eth_utils import to_checksum_address
from pydantic import SecretStr

from polybot.config import Settings
from polybot.db import Database
from polybot.llm import (
    AnthropicLLMClient,
    FallbackLLMRouter,
    GeminiLLMClient,
    LLMQuotaExceededError,
    OpenAICompatLLMClient,
    apply_log_odds_shrinkage,
    parse_forecast_payload,
)
from polybot.models import (
    ActionRequestKind,
    ActionRequestRecord,
    DecisionRecord,
    EngineStateName,
    FeeScheduleModel,
    ForecastResult,
    MarketCandidate,
    OrderBookSnapshot,
    OrderRecord,
    OrderSide,
    OutcomeSide,
    PositionRecord,
    ResearchBundle,
    ResearchSnippet,
    SettlementRoute,
    StrategyKind,
    TradingMode,
    WalletBalances,
    WalletType,
    WhyBullet,
)
from polybot.notify import (
    ALL_SLICE_NAMES,
    DATA_SLICE_NAMES,
    Hub,
    InboxService,
    TelegramBotClient,
    WebhookNotifier,
    WithdrawalValidationError,
    build_dashboard_link,
    format_grouped_address,
    format_sse_frame,
    validate_withdrawal_destination,
)
from polybot.polymarket.execution import book_fill, insert, save_order
from polybot.research import (
    BraveSearchAdapter,
    ExaSearchAdapter,
    ResearchAggregator,
    ResearchSafetyError,
    RssNewsAdapter,
    SearxngSearchAdapter,
    TavilySearchAdapter,
    compute_news_hash,
    is_safe_research_url,
    safe_http_get,
)
from polybot.strategy import (
    BotEngine,
    CancelAllResult,
    HealthDiagnostics,
    MergeResult,
    OrderExecutionResult,
    RedeemResult,
    WithdrawalExecutionResult,
    compute_brier_scores,
    evaluate_directional_trade,
    evaluate_market_filters,
    evaluate_position_exit,
    evaluate_pre_llm_trigger_gate,
    find_stale_resting_orders,
    next_utc_midnight,
    quote_binary_arbitrage,
)

# ---------------------------------------------------------------------------
# Helpers & Fixtures
# ---------------------------------------------------------------------------


def make_market(
    *,
    market_id: str = "mkt-1",
    condition_id: str = "cond-1",
    question: str = "Will Federal Reserve cut interest rates in June?",
    yes_price: float = 0.52,
    best_bid: float = 0.51,
    best_ask: float = 0.53,
    liquidity_usd: float = 25_000.0,
    volume_24h_usd: float = 12_000.0,
    event_id: str = "evt-fed",
    category: str = "macro",
    days_out: float = 15.0,
    fee_schedule: FeeScheduleModel | None = None,
    is_augmented_placeholder: bool = False,
    protocol_version: str = "v1",
    settlement_route: SettlementRoute = SettlementRoute.V1_STANDARD,
) -> MarketCandidate:
    return MarketCandidate(
        market_id=market_id,
        condition_id=condition_id,
        question=question,
        slug=f"slug-{market_id}",
        event_id=event_id,
        event_title="Fed Rate Decision",
        category=category,
        protocol_version=protocol_version,  # type: ignore[arg-type]
        settlement_route=settlement_route,
        yes_token_id=f"tok-yes-{market_id}",
        no_token_id=f"tok-no-{market_id}",
        yes_price=yes_price,
        no_price=round(1.0 - yes_price, 4),
        best_bid=best_bid,
        best_ask=best_ask,
        spread=round(best_ask - best_bid, 4),
        liquidity_usd=liquidity_usd,
        volume_24h_usd=volume_24h_usd,
        min_order_size=5.0,
        tick_size=0.01,
        fees_enabled=bool(fee_schedule and fee_schedule.rate > 0),
        fee_schedule=fee_schedule or FeeScheduleModel(rate=0.0, exponent=1, taker_only=True),
        active=True,
        closed=False,
        accepting_orders=True,
        end_date=datetime.now(UTC) + timedelta(days=days_out),
        is_augmented_placeholder=is_augmented_placeholder,
    )


def make_research(n: int = 2) -> ResearchBundle:
    snippets = [
        ResearchSnippet(
            id=i,
            title=f"Fed headline {i}",
            url=f"https://news.example.com/article-{i}",
            source="Reuters",
            published_at="2026-06-01T12:00:00Z",
            summary=f"Summary text for snippet {i}.",
        )
        for i in range(1, n + 1)
    ]
    return ResearchBundle(
        query="Federal Reserve cut interest rates",
        snippets=snippets,
        news_hash=compute_news_hash(snippets),
        source_counts={"rss": n},
    )


class FakeTradingAdapter:
    """In-memory TradingAdapterProtocol implementation for deterministic BotEngine tests."""

    def __init__(
        self,
        *,
        db: Database,
        mode: TradingMode = TradingMode.PAPER,
        markets: list[MarketCandidate] | None = None,
        books: dict[str, OrderBookSnapshot] | None = None,
        fail_cancel_ids: set[str] | None = None,
        balances: WalletBalances | None = None,
    ) -> None:
        self.db = db
        self.mode = mode
        self.markets = list(markets or [])
        self.books = dict(books or {})
        self.fail_cancel_ids = set(fail_cancel_ids or set())
        self.balances = balances or WalletBalances(
            wallet_address=to_checksum_address("0x1111111111111111111111111111111111111111"),
            wallet_type=WalletType.EOA,
            pusd=1000.0,
            usdce=50.0,
            usdc_native=0.0,
            pol=2.0,
        )
        self.placed_orders: list[OrderRecord] = []
        self.withdrawals_executed: list[dict[str, Any]] = []

    async def discover_markets(self, *, limit: int = 100) -> list[MarketCandidate]:
        return self.markets[:limit]

    async def get_orderbook(self, token_id: str) -> OrderBookSnapshot:
        if token_id in self.books:
            return self.books[token_id]
        return OrderBookSnapshot.from_levels(
            token_id,
            raw_bids=[(0.51, 200.0)],
            raw_asks=[(0.53, 200.0)],
        )

    async def reconcile_resting(self) -> None:
        pass

    async def place_order(
        self,
        order: OrderRecord,
        *,
        orderbook: OrderBookSnapshot | None = None,
    ) -> OrderExecutionResult:
        self.placed_orders.append(order)
        fill_price = order.price
        if orderbook is not None:
            if order.side == OrderSide.BUY and orderbook.best_ask is not None:
                fill_price = min(order.price, orderbook.best_ask) if order.post_only else orderbook.best_ask
            elif order.side == OrderSide.SELL and orderbook.best_bid is not None:
                fill_price = orderbook.best_bid
        order.position_id = order.position_id or f"pos-{order.id}"
        qty = Decimal(str(order.requested_size))
        async with self.db.write_tx() as conn:
            await insert(conn, order)
            await book_fill(
                self.db, order, self.markets[0] if self.markets else make_market(),
                qty, qty * Decimal(str(fill_price)), Decimal(0), current_bid=fill_price,
            )
            await save_order(conn, order, "filled")
        return OrderExecutionResult(
            accepted=True,
            status="filled",
            exchange_order_id=f"exch-{order.id}",
            filled_size=order.requested_size,
            avg_fill_price=fill_price,
            fee_usd=0.0,
            slippage_bps=0.0,
            reason="filled_by_fake",
        )

    async def cancel_order(
        self,
        order_id: str,
        exchange_order_id: str | None = None,
    ) -> tuple[bool, str]:
        if order_id in self.fail_cancel_ids:
            return False, "already_matching"
        await self.db.update_order_status(order_id, "cancelled")
        return True, "cancelled"

    async def cancel_all_open_orders(
        self,
        open_orders: Sequence[dict[str, Any]],
    ) -> CancelAllResult:
        cancelled: list[str] = []
        not_cancelled: list[dict[str, str]] = []
        for order in open_orders:
            oid = str(order["id"])
            ok, reason = await self.cancel_order(oid, order.get("exchange_order_id"))
            if ok:
                cancelled.append(oid)
            else:
                not_cancelled.append({"id": oid, "reason": reason})
        return CancelAllResult(cancelled=cancelled, not_cancelled=not_cancelled)

    async def get_wallet_balances(self) -> WalletBalances:
        return self.balances

    async def check_market_resolution(
        self,
        condition_id: str,
        settlement_route: SettlementRoute,
    ) -> dict[str, Any] | None:
        return None

    async def redeem_position(self, position: dict[str, Any]) -> RedeemResult:
        return RedeemResult(redeemed=False)

    async def merge_pair(
        self,
        yes_position: dict[str, Any],
        no_position: dict[str, Any],
    ) -> MergeResult:
        shares = min(float(yes_position["shares"]), float(no_position["shares"]))
        return MergeResult(merged=True, merged_shares=shares, proceeds_usd=shares, tx_hash="0xmerge")

    async def execute_withdrawal(
        self,
        withdrawal: dict[str, Any],
    ) -> WithdrawalExecutionResult:
        self.withdrawals_executed.append(dict(withdrawal))
        return WithdrawalExecutionResult(
            status="confirmed",
            tx_hash=f"0xtx_{withdrawal['id']}",
            nonce=7,
        )


# ---------------------------------------------------------------------------
# 1. LLM Multi-Provider Parsing, Schema Fallbacks & Header Safety
# ---------------------------------------------------------------------------


async def test_llm_parser_strips_think_fences_filters_invalid_sources_and_clamps() -> None:
    # Out-of-range probability (1.25) MUST NOT silently clamp into an actionable BUY; it abstains cleanly
    raw_bad_prob = """<think>
Let's check base rates and snippets carefully.
Even if there's {braces} inside think, strip it!
</think>
Here is the structured output:
```json
{
  "raw_probability_yes": 1.25,
  "confidence": 0.9,
  "recommended_side": "YES",
  "recommended_action": "BUY_YES",
  "why_bullets": [
    {"text": "Supported point", "sources": [1, 99, -2, 2, 1]},
    {"text": "Unsupported point", "sources": [42]}
  ],
  "key_risks": ["Unexpected CPI print"],
  "invalidation_triggers": ["Fed governor rules out June cut"]
}
```"""
    bad = parse_forecast_payload(
        raw_bad_prob,
        market_price_yes=0.50,
        valid_snippet_ids=[1, 2],
        prior_shrinkage=0.35,
        provider_name="openai_compat",
        model_name="deepseek-reasoner",
    )
    assert bad.abstain_code == "invalid_probability"
    assert bad.recommended_action == "SKIP"
    assert bad.recommended_side is None
    assert bad.confidence == 0.0
    assert bad.why_bullets[0].sources == [1, 2]
    assert bad.why_bullets[1].sources == []

    # Valid probability inside [0, 1] strips think/fences and filters invalid source IDs
    raw_valid = """<think>reasoning {braces}</think>
```json
{
  "raw_probability_yes": 0.82,
  "confidence": 0.88,
  "recommended_side": "YES",
  "recommended_action": "BUY_YES",
  "why_bullets": [
    {"text": "Supported point", "sources": [1, 99, -2, 2, 1]},
    {"text": "Unsupported point", "sources": [42]}
  ],
  "key_risks": ["Unexpected CPI print"],
  "invalidation_triggers": ["Fed governor rules out June cut"]
}
```"""
    result = parse_forecast_payload(
        raw_valid,
        market_price_yes=0.50,
        valid_snippet_ids=[1, 2],
        prior_shrinkage=0.35,
        provider_name="openai_compat",
        model_name="deepseek-reasoner",
    )
    assert result.raw_probability_yes == pytest.approx(0.82)
    assert 0.50 < result.calibrated_probability_yes < 0.82
    assert result.confidence == pytest.approx(0.88)
    assert result.recommended_side == OutcomeSide.YES
    assert result.recommended_action == "BUY_YES"
    assert result.abstain_code == ""
    assert len(result.why_bullets) == 2
    assert result.why_bullets[0].sources == [1, 2]  # invalid 99/-2 dropped, duplicate 1 deduped
    assert result.why_bullets[1].sources == []  # invalid 42 dropped


async def test_openai_compat_json_schema_falls_back_to_json_object_and_text() -> None:
    seen_formats: list[Any] = []

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content)
        fmt = body.get("response_format")
        seen_formats.append(fmt["type"] if isinstance(fmt, dict) else None)
        if fmt and fmt.get("type") == "json_schema":
            return httpx.Response(400, json={"error": "json_schema unsupported"})
        if fmt and fmt.get("type") == "json_object":
            return httpx.Response(422, json={"error": "json_object unsupported"})
        payload_text = (
            "<think>reasoning</think>\n```json\n"
            + json.dumps(
                {
                    "raw_probability_yes": 0.72,
                    "confidence": 0.81,
                    "recommended_side": "YES",
                    "recommended_action": "BUY_YES",
                    "why_bullets": [{"text": "CPI cooled", "sources": [1, 7]}],
                    "key_risks": ["Jobs beat"],
                    "invalidation_triggers": ["Inflation rebound"],
                }
            )
            + "\n```"
        )
        return httpx.Response(
            200,
            json={
                "choices": [{"message": {"content": payload_text}}],
                "usage": {"prompt_tokens": 500, "completion_tokens": 120},
            },
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        adapter = OpenAICompatLLMClient(
            base_url="http://127.0.0.1:11434/v1",
            model="qwen2.5:14b",
            max_retries=1,
            http_client=client,
        )
        res = await adapter.forecast(make_market(), make_research(2))

    assert seen_formats == ["json_schema", "json_object", None]
    assert res.raw_probability_yes == pytest.approx(0.72)
    assert res.why_bullets[0].sources == [1]
    assert res.estimated_cost_usd == 0.0  # local Ollama endpoint


async def test_anthropic_forced_tool_use_and_gemini_header_auth() -> None:
    # 1. Anthropic forced tool_use
    def anthropic_handler(request: httpx.Request) -> httpx.Response:
        assert request.headers["x-api-key"] == "sk-ant-test"
        body = json.loads(request.content)
        assert body["tool_choice"] == {"type": "tool", "name": "submit_forecast"}
        return httpx.Response(
            200,
            json={
                "content": [
                    {
                        "type": "tool_use",
                        "id": "tu_1",
                        "name": "submit_forecast",
                        "input": {
                            "raw_probability_yes": 0.68,
                            "confidence": 0.77,
                            "recommended_side": "YES",
                            "recommended_action": "BUY_YES",
                            "why_bullets": [{"text": "Tool structured bullet", "sources": [2, 999]}],
                            "key_risks": ["Policy surprise"],
                            "invalidation_triggers": ["Hawkish speech"],
                        },
                    }
                ],
                "usage": {"input_tokens": 1000, "output_tokens": 200},
            },
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(anthropic_handler)) as client:
        anth = AnthropicLLMClient(
            api_key="sk-ant-test",
            model="claude-sonnet-4-5",
            max_retries=1,
            http_client=client,
        )
        res_a = await anth.forecast(make_market(), make_research(2))
    assert res_a.provider_name == "anthropic"
    assert res_a.why_bullets[0].sources == [2]
    assert res_a.prompt_tokens == 1000
    assert res_a.completion_tokens == 200
    assert res_a.estimated_cost_usd > 0.0

    # 2. Gemini must pass API key in x-goog-api-key header, NEVER in URL query string
    def gemini_handler(request: httpx.Request) -> httpx.Response:
        assert "key=" not in str(request.url)
        assert request.headers["x-goog-api-key"] == "AIza-secret-header-only"
        body = json.loads(request.content)
        assert body["generationConfig"]["responseMimeType"] == "application/json"
        assert "responseSchema" in body["generationConfig"]
        return httpx.Response(
            200,
            json={
                "candidates": [
                    {
                        "content": {
                            "parts": [
                                {
                                    "text": json.dumps(
                                        {
                                            "raw_probability_yes": 0.30,
                                            "confidence": 0.80,
                                            "recommended_side": "NO",
                                            "recommended_action": "BUY_NO",
                                            "why_bullets": [
                                                {"text": "Data supports NO", "sources": [1, 5]}
                                            ],
                                            "key_risks": ["Data revision"],
                                            "invalidation_triggers": ["Emergency cut"],
                                        }
                                    )
                                }
                            ]
                        }
                    }
                ],
                "usageMetadata": {"promptTokenCount": 800, "candidatesTokenCount": 150},
            },
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(gemini_handler)) as client:
        gem = GeminiLLMClient(
            api_key="AIza-secret-header-only",
            model="gemini-2.5-pro",
            max_retries=1,
            http_client=client,
        )
        res_g = await gem.forecast(make_market(), make_research(2))
    assert res_g.provider_name == "gemini"
    assert res_g.recommended_side == OutcomeSide.NO
    assert res_g.why_bullets[0].sources == [1]


# ---------------------------------------------------------------------------
# 2. LLM Primary -> Fallback Failover & Daily Budget/Call Reserve
# ---------------------------------------------------------------------------


async def test_llm_router_failover_and_open_position_budget_reserve(tmp_path: Path) -> None:
    db = Database(tmp_path / "router.sqlite3")
    await db.connect()
    try:
        settings = Settings(
            max_llm_calls_per_day=10,
            max_daily_llm_budget_usd=1.00,
        )

        # Primary fails with 500; fallback succeeds
        def fail_handler(_req: httpx.Request) -> httpx.Response:
            return httpx.Response(500, json={"error": "upstream down"})

        def ok_handler(_req: httpx.Request) -> httpx.Response:
            return httpx.Response(
                200,
                json={
                    "choices": [
                        {
                            "message": {
                                "content": json.dumps(
                                    {
                                        "raw_probability_yes": 0.70,
                                        "confidence": 0.75,
                                        "recommended_side": "YES",
                                        "recommended_action": "BUY_YES",
                                        "why_bullets": [{"text": "Fallback ok", "sources": [1]}],
                                        "key_risks": [],
                                        "invalidation_triggers": [],
                                    }
                                )
                            }
                        }
                    ],
                    "usage": {"prompt_tokens": 200, "completion_tokens": 50},
                },
            )

        async with (
            httpx.AsyncClient(transport=httpx.MockTransport(fail_handler)) as c_fail,
            httpx.AsyncClient(transport=httpx.MockTransport(ok_handler)) as c_ok,
        ):
            primary = OpenAICompatLLMClient(
                api_key="sk-1",
                model="gpt-4o-mini",
                max_retries=1,
                http_client=c_fail,
            )
            fallback = OpenAICompatLLMClient(
                api_key="sk-2",
                model="gpt-4o-mini",
                provider_name="fallback_openai",
                max_retries=1,
                http_client=c_ok,
            )
            router = FallbackLLMRouter(primary=primary, fallback=fallback, settings=settings, db=db)

            res = await router.forecast(make_market(), make_research(1))
            assert res.used_fallback is True
            assert res.provider_name == "fallback_openai"

            # Seed $0.85 spend today (85% of $1.00 budget -> crosses 80% new-market cap, within 20% open-position reserve)
            await db.insert_ai_decision(
                DecisionRecord(
                    mode=TradingMode.PAPER,
                    market_id="mkt-prior",
                    question="Prior call",
                    market_price_yes=0.5,
                    provider_name="openai_compat",
                    model_name="gpt-4o",
                    prompt_tokens=1000,
                    estimated_cost_usd=0.85,
                )
            )

            # New market discovery MUST be blocked to protect 20% open-position reserve
            with pytest.raises(LLMQuotaExceededError):
                await router.forecast(make_market(), make_research(1), is_open_position=False)

            # Open-position re-evaluation IS still allowed within the 20% reserve!
            res_open = await router.forecast(make_market(), make_research(1), is_open_position=True)
            assert res_open.raw_probability_yes == pytest.approx(0.70)

            # Push spend to $1.05 -> now even open positions are blocked
            await db.insert_ai_decision(
                DecisionRecord(
                    mode=TradingMode.PAPER,
                    market_id="mkt-prior-2",
                    question="Prior call 2",
                    market_price_yes=0.5,
                    provider_name="openai_compat",
                    model_name="gpt-4o",
                    prompt_tokens=1000,
                    estimated_cost_usd=0.20,
                )
            )
            with pytest.raises(LLMQuotaExceededError):
                await router.forecast(make_market(), make_research(1), is_open_position=True)
    finally:
        await db.close()


# ---------------------------------------------------------------------------
# 3. Research RSS + Search Aggregator, SSRF Protection, Dedup & Cache
# ---------------------------------------------------------------------------


async def test_research_aggregator_dedup_hash_cache_ssrf_and_error_isolation() -> None:
    rss_xml = b"""<?xml version="1.0" encoding="UTF-8"?>
    <rss version="2.0"><channel><title>Google News</title>
      <item>
        <title>Fed Signals June Rate Cut</title>
        <link>https://reuters.com/fed-june?utm_source=rss</link>
        <pubDate>Mon, 01 Jun 2026 10:00:00 GMT</pubDate>
        <description>&lt;b&gt;Cooling CPI&lt;/b&gt; boosts odds.</description>
      </item>
      <item>
        <title>Unsafe Local Link</title>
        <link>http://127.0.0.1:8080/internal</link>
      </item>
    </channel></rss>"""

    call_counts = {"rss": 0, "searxng": 0, "tavily": 0, "exa": 0, "brave": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        url = str(request.url)
        if "redirect-to-loopback" in url:
            return httpx.Response(302, headers={"Location": "http://127.0.0.1:8080/secret"})
        if "news.google.com" in url:
            call_counts["rss"] += 1
            return httpx.Response(200, content=rss_xml)
        if "127.0.0.1:8888/search" in url:
            call_counts["searxng"] += 1
            return httpx.Response(
                200,
                json={
                    "results": [
                        {
                            "title": "Fed Signals June Rate Cut!",  # duplicate title/URL
                            "url": "https://reuters.com/fed-june/",
                            "engine": "duckduckgo",
                            "content": "Duplicate article.",
                        },
                        {
                            "title": "Treasury Yields Drop Ahead of FOMC",
                            "url": "https://bloomberg.com/yields-drop",
                            "engine": "bing",
                            "content": "Bond traders price in cut.",
                        },
                    ]
                },
            )
        if "api.tavily.com" in url:
            call_counts["tavily"] += 1
            return httpx.Response(503, json={"error": "rate limited"})  # isolated error!
        if "api.exa.ai" in url:
            call_counts["exa"] += 1
            return httpx.Response(
                200,
                json={
                    "results": [
                        {
                            "title": "Exa Macro Brief",
                            "url": "https://ft.com/macro-brief",
                            "text": "Central bank commentary.",
                        }
                    ]
                },
            )
        if "api.search.brave.com" in url:
            call_counts["brave"] += 1
            return httpx.Response(
                200,
                json={
                    "news": {
                        "results": [
                            {
                                "title": "Brave Markets Digest",
                                "url": "https://wsj.com/markets-digest",
                                "description": "Rate expectations shift.",
                            }
                        ]
                    }
                },
            )
        return httpx.Response(404)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        # SSRF redirect to 127.0.0.1 must be blocked!
        with pytest.raises(ResearchSafetyError):
            await safe_http_get(client, "https://example.com/redirect-to-loopback")

        agg = ResearchAggregator(
            [
                RssNewsAdapter(enable_google_news=True, http_client=client),
                SearxngSearchAdapter(base_url="http://127.0.0.1:8888", http_client=client),
                TavilySearchAdapter(api_key="tvly-test", http_client=client),
                ExaSearchAdapter(api_key="exa-test", http_client=client),
                BraveSearchAdapter(api_key="brave-test", http_client=client),
            ],
            cache_ttl_seconds=900,
        )

        bundle1 = await agg.gather("Will Fed cut rates in June?", now_monotonic=100.0)
        # 1 from RSS (loopback filtered out), 1 unique from SearXNG (duplicate dropped), 0 from failing Tavily, 1 Exa, 1 Brave = 4
        assert len(bundle1.snippets) == 4
        assert [s.id for s in bundle1.snippets] == [1, 2, 3, 4]
        assert bundle1.source_counts["rss"] == 1
        assert bundle1.source_counts["tavily"] == 0
        assert "tavily" in agg.last_errors
        assert len(bundle1.news_hash) == 64

        # Cached within 15-minute TTL -> no second network call
        bundle2 = await agg.gather("Will Fed cut rates in June?", now_monotonic=200.0)
        assert bundle2.news_hash == bundle1.news_hash
        assert call_counts["rss"] == 1

        # Expired after 900s -> fetches again with identical deterministic news_hash
        bundle3 = await agg.gather("Will Fed cut rates in June?", now_monotonic=1105.0)
        assert bundle3.news_hash == bundle1.news_hash
        assert call_counts["rss"] == 2


# ---------------------------------------------------------------------------
# 4. Pre-LLM Gating, Log-Odds Shrinkage, Fee-Aware Kelly, Hurdle & Trace JSON
# ---------------------------------------------------------------------------


def test_filters_and_pre_llm_trigger_gate() -> None:
    settings = Settings(
        min_market_liquidity_usd=5000.0,
        min_market_volume_24h_usd=2000.0,
        max_spread=0.06,
        llm_price_move_trigger=0.05,
    )
    good = make_market()
    res_good = evaluate_market_filters(good, settings)
    assert res_good.passed is True
    assert res_good.skip_code is None
    assert len(res_good.checks) >= 9

    placeholder = make_market(is_augmented_placeholder=True)
    res_ph = evaluate_market_filters(placeholder, settings)
    assert res_ph.passed is False
    assert res_ph.skip_code == "augmented_placeholder"

    # Pre-LLM gate: never evaluated -> True
    g1 = evaluate_pre_llm_trigger_gate(good, "hash-a", last_decision=None, settings=settings)
    assert g1.should_call_llm is True

    # Same price & same news_hash -> skip!
    last_dec = {
        "market_price_yes": 0.52,
        "news_hash": "hash-a",
        "created_at": datetime.now(UTC).isoformat(),
    }
    g2 = evaluate_pre_llm_trigger_gate(good, "hash-a", last_decision=last_dec, settings=settings)
    assert g2.should_call_llm is False
    assert g2.skip_code == "no_material_change"

    # News hash changed -> trigger!
    g3 = evaluate_pre_llm_trigger_gate(good, "hash-b", last_decision=last_dec, settings=settings)
    assert g3.should_call_llm is True
    assert g3.reason == "news_changed"

    # Price moved >= 0.05 -> trigger!
    moved = make_market(yes_price=0.58, best_bid=0.57, best_ask=0.59)
    g4 = evaluate_pre_llm_trigger_gate(moved, "hash-a", last_decision=last_dec, settings=settings)
    assert g4.should_call_llm is True
    assert g4.reason == "price_moved"


def test_log_odds_shrinkage_kelly_correlation_haircut_hurdle_and_trace_json() -> None:
    # Exact log-odds shrinkage check
    shrunk = apply_log_odds_shrinkage(0.80, 0.50, 0.35)
    expected = 1.0 / (1.0 + math.exp(-(0.65 * math.log(0.80 / 0.20) + 0.35 * 0.0)))
    assert shrunk == pytest.approx(expected, abs=1e-6)

    fee_sched = FeeScheduleModel(rate=0.25, exponent=2, taker_only=True)
    market = make_market(yes_price=0.50, best_bid=0.49, best_ask=0.51, days_out=30.0, fee_schedule=fee_sched)
    yes_book = OrderBookSnapshot.from_levels(
        market.yes_token_id,
        raw_bids=[(0.49, 500.0)],
        raw_asks=[(0.51, 500.0)],
    )
    forecast = ForecastResult(
        raw_probability_yes=0.78,
        calibrated_probability_yes=apply_log_odds_shrinkage(0.78, 0.50, 0.35),
        confidence=0.82,
        recommended_side=OutcomeSide.YES,
        recommended_action="BUY_YES",
        why_bullets=[WhyBullet(text="Cited macro catalyst", sources=[1])],
        provider_name="openai_compat",
        model_name="gpt-4o-mini",
        prompt_tokens=1200,
        completion_tokens=200,
        latency_ms=850,
    )

    # Taker mode pays dynamic fee; Maker post_only mode pays 0 fee
    taker_settings = Settings(
        prefer_maker_post_only=False,
        max_trade_usd=200.0,
        max_market_exposure_usd=200.0,
        max_event_exposure_usd=200.0,
        kelly_fraction=0.25,
        min_edge=0.06,
    )
    maker_settings = Settings(
        prefer_maker_post_only=True,
        max_trade_usd=200.0,
        max_market_exposure_usd=200.0,
        max_event_exposure_usd=200.0,
        kelly_fraction=0.25,
        min_edge=0.06,
    )

    ev_taker = evaluate_directional_trade(market, forecast, yes_book, taker_settings, bankroll_usd=1000.0)
    ev_maker = evaluate_directional_trade(market, forecast, yes_book, maker_settings, bankroll_usd=1000.0)
    assert ev_taker.sizing.feasible is True
    assert ev_maker.sizing.feasible is True
    assert ev_taker.sizing.fee_per_share > 0.015
    assert ev_maker.sizing.fee_per_share == 0.0
    assert ev_maker.sizing.net_edge > ev_taker.sizing.net_edge
    assert ev_maker.post_only is True
    assert ev_maker.order_price < yes_book.best_ask  # resting below ask

    # Verify exact UI-SPEC trace_json contract
    trace = ev_taker.trace
    assert set(trace.keys()) == {"side", "book", "prob", "costs", "kelly", "checks", "model"}
    assert trace["side"] == "YES"
    assert set(trace["book"].keys()) == {"bid", "ask", "at"}
    assert set(trace["prob"].keys()) == {"raw", "used", "confidence"}
    assert {"fee", "slippage"}.issubset(trace["costs"].keys())
    assert {"full", "fraction", "bankroll", "uncapped", "stake", "capped_by"}.issubset(
        trace["kelly"].keys()
    )
    assert set(trace["model"].keys()) == {
        "provider",
        "name",
        "ms",
        "tokens_in",
        "tokens_out",
        "fallback",
    }

    # Event correlation haircut: with 2 open positions in same event, stake /= (1 + 0.5*2) = /2
    ev_corr = evaluate_directional_trade(
        market,
        forecast,
        yes_book,
        maker_settings,
        bankroll_usd=1000.0,
        open_positions_in_event=2,
    )
    assert ev_corr.sizing.stake_usd == pytest.approx(ev_maker.sizing.stake_usd / 2.0, rel=0.03)

    # Event exposure cap binding
    ev_evt_cap = evaluate_directional_trade(
        market,
        forecast,
        yes_book,
        maker_settings,
        bankroll_usd=1000.0,
        event_exposure_usd=190.0,  # only $10 headroom left
    )
    assert ev_evt_cap.sizing.capped_by == "MAX_EVENT_EXPOSURE_USD"
    assert ev_evt_cap.sizing.stake_usd <= 10.01

    # Capital-velocity hurdle scales with committed capital (annual_hurdle * (days/365) * cost_per_share)
    long_market = make_market(yes_price=0.50, best_bid=0.49, best_ask=0.51, days_out=180.0)
    marginal_forecast = ForecastResult(
        raw_probability_yes=0.70,
        calibrated_probability_yes=apply_log_odds_shrinkage(0.70, 0.50, 0.35),
        confidence=0.80,
        recommended_side=OutcomeSide.YES,
        recommended_action="BUY_YES",
        why_bullets=[WhyBullet(text="Long-horizon marginal thesis", sources=[1])],
    )
    ev_long = evaluate_directional_trade(
        long_market,
        marginal_forecast,
        yes_book,
        Settings(annual_capital_hurdle_rate=0.25, min_edge=0.06, prefer_maker_post_only=True),
        bankroll_usd=1000.0,
    )
    assert ev_long.sizing.feasible is False
    assert ev_long.skip_code == "insufficient_edge"
    expected_hurdle = 0.25 * (180.0 / 365.0) * 0.51
    assert ev_long.hurdle_cost == pytest.approx(expected_hurdle, rel=0.02)

    # Rolling Brier score comparison
    brier = compute_brier_scores(
        [
            {"calibrated_ai_prob_yes": 0.80, "market_price_yes": 0.55, "resolved_yes": 1},
            {"calibrated_ai_prob_yes": 0.20, "market_price_yes": 0.45, "resolved_yes": 0},
        ]
    )
    assert brier["resolved_count"] == 2
    assert brier["ai_beats_market"] is True
    assert brier["ai_brier"] < brier["market_brier"]


# ---------------------------------------------------------------------------
# 5. Single-Condition Depth-Walked Arbitrage Scanner
# ---------------------------------------------------------------------------


def test_binary_arbitrage_rejects_fee_negative_49c_trap_and_placeholders() -> None:
    settings = Settings(min_net_arb_edge_per_share=0.01, max_trade_usd=100.0)

    # Classic 49c + 49c = 98c fee trap: non-linear taker fees turn +2c gross into negative net!
    fee_sched = FeeScheduleModel(rate=0.25, exponent=2, taker_only=True)
    fee_market = make_market(fee_schedule=fee_sched)
    yes_book = OrderBookSnapshot.from_levels(
        fee_market.yes_token_id,
        raw_bids=[(0.48, 100.0)],
        raw_asks=[(0.49, 100.0)],
        received_monotonic_ms=10_000,
    )
    no_book = OrderBookSnapshot.from_levels(
        fee_market.no_token_id,
        raw_bids=[(0.48, 100.0)],
        raw_asks=[(0.49, 100.0)],
        received_monotonic_ms=10_100,
    )
    opp_trap = quote_binary_arbitrage(
        fee_market, yes_book, no_book, settings, target_shares=50.0, now_monotonic_ms=10_500
    )
    assert opp_trap.feasible is False
    assert opp_trap.net_profit_usd < 0.0
    assert opp_trap.reject_reason == "insufficient_net_arb_edge"

    # NegRisk augmented "Other" placeholder rejected even if prices sum to 90c
    placeholder_mkt = make_market(is_augmented_placeholder=True)
    cheap_yes = OrderBookSnapshot.from_levels(
        placeholder_mkt.yes_token_id,
        raw_bids=[(0.44, 100.0)],
        raw_asks=[(0.45, 100.0)],
        received_monotonic_ms=10_000,
    )
    cheap_no = OrderBookSnapshot.from_levels(
        placeholder_mkt.no_token_id,
        raw_bids=[(0.44, 100.0)],
        raw_asks=[(0.45, 100.0)],
        received_monotonic_ms=10_000,
    )
    opp_ph = quote_binary_arbitrage(
        placeholder_mkt, cheap_yes, cheap_no, settings, target_shares=50.0, now_monotonic_ms=10_200
    )
    assert opp_ph.feasible is False
    assert opp_ph.reject_reason == "augmented_placeholder"

    # Stale skew rejected
    skewed_no = cheap_no.model_copy(update={"received_monotonic_ms": 15_000})
    good_mkt = make_market()
    opp_skew = quote_binary_arbitrage(
        good_mkt,
        cheap_yes.model_copy(update={"token_id": good_mkt.yes_token_id}),
        skewed_no.model_copy(update={"token_id": good_mkt.no_token_id}),
        settings,
        target_shares=50.0,
        now_monotonic_ms=15_500,
    )
    assert opp_skew.feasible is False
    assert opp_skew.reject_reason == "pair_skew_exceeded"

    # Genuinely profitable fee-free pair (46c + 48c = 94c -> +6c/sh gross, > 1c net after gas)
    good_yes = OrderBookSnapshot.from_levels(
        good_mkt.yes_token_id,
        raw_bids=[(0.45, 100.0)],
        raw_asks=[(0.46, 100.0)],
        received_monotonic_ms=10_000,
    )
    good_no = OrderBookSnapshot.from_levels(
        good_mkt.no_token_id,
        raw_bids=[(0.47, 100.0)],
        raw_asks=[(0.48, 100.0)],
        received_monotonic_ms=10_200,
    )
    opp_ok = quote_binary_arbitrage(
        good_mkt, good_yes, good_no, settings, target_shares=50.0, now_monotonic_ms=10_500
    )
    assert opp_ok.feasible is True
    assert opp_ok.net_profit_usd == pytest.approx(50.0 * 0.06 - 0.02, abs=1e-4)
    sized = quote_binary_arbitrage(
        fee_market, good_yes, good_no, settings, max_notional_usd=10.0, now_monotonic_ms=10_500
    )
    assert sized.feasible and sized.target_shares == 10.27
    assert sized.combined_cost_usd + sized.total_fee_usd + sized.gas_reserve_usd <= 10.0


# ---------------------------------------------------------------------------
# 6. Exits: Bid-Marked Valuation, Matched Pair Preservation & Stale Orders
# ---------------------------------------------------------------------------


def test_exits_use_best_bid_preserve_arb_pairs_and_sweep_stale_post_only() -> None:
    settings = Settings(take_profit_pct=0.25, stop_loss_pct=0.20, resting_order_ttl_seconds=600)
    fee_sched = FeeScheduleModel(rate=0.0, exponent=1, taker_only=True)

    pos = PositionRecord(
        id="pos-1",
        mode=TradingMode.PAPER,
        market_id="mkt-1",
        condition_id="cond-1",
        market_slug="slug-1",
        question="Test?",
        outcome=OutcomeSide.YES,
        token_id="tok-yes",
        strategy=StrategyKind.AI,
        shares=20.0,
        avg_entry_price=0.50,
        current_bid=0.50,
        cost_basis_usd=10.0,
    )

    # Mid is 0.545 (above entry!), but best_bid crashed to 0.39 (<= 0.40 stop-loss) -> MUST trigger stop-loss!
    wide_book = OrderBookSnapshot.from_levels(
        "tok-yes",
        raw_bids=[(0.39, 50.0)],
        raw_asks=[(0.70, 50.0)],
    )
    assert wide_book.mid_price is not None and wide_book.mid_price > 0.50
    sig_sl = evaluate_position_exit(pos, wide_book, fee_sched, settings)
    assert sig_sl.should_exit is True
    assert sig_sl.trigger == "stop_loss"

    # Matched YES+NO arb pair must NEVER trigger single-leg stop-loss!
    arb_pos = pos.model_copy(update={"strategy": StrategyKind.ARB, "pair_id": "pair-1"})
    sig_arb = evaluate_position_exit(arb_pos, wide_book, fee_sched, settings, has_matched_pair=True)
    assert sig_arb.should_exit is False
    assert sig_arb.skip_reason == "matched_arb_pair_preserved"

    # Edge-convergence exit when bid >= calibrated_prob - buffer
    high_bid_book = OrderBookSnapshot.from_levels(
        "tok-yes",
        raw_bids=[(0.61, 50.0)],
        raw_asks=[(0.63, 50.0)],
    )
    latest_fc = ForecastResult(
        raw_probability_yes=0.61,
        calibrated_probability_yes=0.61,
        confidence=0.80,
        recommended_action="HOLD",
    )
    sig_conv = evaluate_position_exit(pos, high_bid_book, fee_sched, settings, latest_forecast=latest_fc)
    assert sig_conv.should_exit is True
    assert sig_conv.trigger == "edge_convergence"

    # Thesis invalidation exit
    exit_fc = latest_fc.model_copy(update={"recommended_action": "EXIT"})
    flat_book = OrderBookSnapshot.from_levels("tok-yes", raw_bids=[(0.51, 50.0)], raw_asks=[(0.53, 50.0)])
    sig_inv = evaluate_position_exit(pos, flat_book, fee_sched, settings, latest_forecast=exit_fc)
    assert sig_inv.should_exit is True
    assert sig_inv.trigger == "thesis_invalidation"

    # Stale post_only resting order detection
    now = datetime.now(UTC)
    stale_order = OrderRecord(
        id="ord-stale",
        client_intent_id="ci-1",
        mode=TradingMode.PAPER,
        market_id="mkt-1",
        token_id="tok-yes",
        side=OrderSide.BUY,
        outcome=OutcomeSide.YES,
        post_only=True,
        price=0.50,
        requested_size=20.0,
        status="open",
        created_at=now - timedelta(seconds=700),
    )
    fresh_order = stale_order.model_copy(
        update={"id": "ord-fresh", "client_intent_id": "ci-2", "created_at": now - timedelta(seconds=60)}
    )
    stale = find_stale_resting_orders([stale_order, fresh_order], settings, now=now)
    assert [o["id"] for o in stale] == ["ord-stale"]


# ---------------------------------------------------------------------------
# 7. BotEngine: Persistent Stop Across Restart, halt() Retries, Daily Loss Pause
# ---------------------------------------------------------------------------


async def test_research_bounds_streams_and_does_not_forward_provider_credentials() -> None:
    for address in ("http://localhost./", "https://user:pass@example.com", "http://127.1/"):
        assert not is_safe_research_url(address)
    requests = []

    class Large(httpx.AsyncByteStream):
        async def __aiter__(self):
            yield b"abcd"
            pytest.fail("Reading should stop as soon as the byte budget is exceeded")

    def handler(request):
        requests.append(request)
        if request.url.path == "/large":
            return httpx.Response(200, stream=Large())
        return httpx.Response(302, headers={"Location": "https://unrelated.example/news"})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        with pytest.raises(ResearchSafetyError):
            await safe_http_get(client, "https://source.example/large", max_bytes=3)
        with pytest.raises(ResearchSafetyError):
            await safe_http_get(
                client, "https://source.example/news", headers={"X-Subscription-Token": "fixture"}
            )
    assert len(requests) == 2


async def test_bot_engine_persistent_stop_halt_not_cancelled_and_daily_loss_pause(
    tmp_path: Path,
) -> None:
    db = Database(tmp_path / "engine.sqlite3")
    await db.connect()
    try:
        settings = Settings(
            max_daily_loss_usd=50.0,
            prefer_maker_post_only=False,
            max_trade_usd=25.0,
            min_edge=0.05,
        )
        market = make_market(yes_price=0.50, best_bid=0.49, best_ask=0.51)
        yes_book = OrderBookSnapshot.from_levels(
            market.yes_token_id,
            raw_bids=[(0.49, 200.0)],
            raw_asks=[(0.51, 200.0)],
        )
        no_book = OrderBookSnapshot.from_levels(
            market.no_token_id,
            raw_bids=[(0.48, 200.0)],
            raw_asks=[(0.50, 200.0)],
        )
        adapter = FakeTradingAdapter(
            db=db, markets=[market],
            books={market.yes_token_id: yes_book, market.no_token_id: no_book},
            fail_cancel_ids={"ord-stuck"},
        )

        # Mock LLM + Research
        def llm_handler(_req: httpx.Request) -> httpx.Response:
            return httpx.Response(
                200,
                json={
                    "choices": [
                        {
                            "message": {
                                "content": json.dumps(
                                    {
                                        "raw_probability_yes": 0.78,
                                        "confidence": 0.85,
                                        "recommended_side": "YES",
                                        "recommended_action": "BUY_YES",
                                        "why_bullets": [{"text": "Strong catalyst", "sources": [1]}],
                                        "key_risks": ["Reversal"],
                                        "invalidation_triggers": ["News retraction"],
                                    }
                                )
                            }
                        }
                    ],
                    "usage": {"prompt_tokens": 300, "completion_tokens": 80},
                },
            )

        async with httpx.AsyncClient(transport=httpx.MockTransport(llm_handler)) as llm_http:
            llm_client = OpenAICompatLLMClient(
                api_key="sk-test",
                model="gpt-4o-mini",
                max_retries=1,
                http_client=llm_http,
            )
            class _StubNewsProvider:
                name = "stub_rss"

                async def search(self, query: str, *, max_results: int = 8) -> list[ResearchSnippet]:
                    return [
                        ResearchSnippet(
                            id=1,
                            title="Fed catalyst headline",
                            url="https://news.example.com/fed-catalyst",
                            source="Reuters",
                            published_at=datetime.now(UTC).isoformat(),
                            summary="Fresh official commentary supports rate move.",
                        )
                    ]

                async def aclose(self) -> None:
                    return None

            router = FallbackLLMRouter(primary=llm_client, settings=settings, db=db)
            researcher = ResearchAggregator([_StubNewsProvider()])
            inbox = InboxService(db=db, settings=settings)

            changed_slices: list[str] = []

            class SpyHub:
                def changed(self, *names: str) -> None:
                    changed_slices.extend(names)

            engine = BotEngine(
                settings=settings,
                db=db,
                adapter=adapter,
                llm_router=router,
                researcher=researcher,
                hub=SpyHub(),
                inbox=inbox,
            )

            # Seed two open orders: one cancels cleanly, one fails ("already_matching")
            for oid in ("ord-clean", "ord-stuck"):
                await db.create_order(
                    OrderRecord(
                        id=oid,
                        client_intent_id=f"ci-{oid}",
                        mode=TradingMode.PAPER,
                        market_id=market.market_id,
                        token_id=market.yes_token_id,
                        side=OrderSide.BUY,
                        outcome=OutcomeSide.YES,
                        price=0.50,
                        requested_size=10.0,
                        status="open",
                    )
                )

            halt_res = await engine.halt(actor="admin", reason="Emergency stop")
            assert halt_res["state"] == "stopped"
            assert halt_res["cancelled"] == ["ord-clean"]
            assert halt_res["not_cancelled"] == [{"id": "ord-stuck", "reason": "already_matching"}]
            assert "engine" in changed_slices and "orders" in changed_slices

            # Simulate container restart: brand-new BotEngine loads STOPPED state before running!
            restarted_engine = BotEngine(
                settings=settings,
                db=db,
                adapter=adapter,
                llm_router=router,
                researcher=researcher,
                inbox=inbox,
            )
            loaded = await restarted_engine.load_state()
            assert loaded.state == EngineStateName.STOPPED

            # Scan while STOPPED does nothing
            scan_stopped = await restarted_engine.run_scan_once()
            assert scan_stopped["skipped"] is True
            assert scan_stopped["reason"] == "engine_stopped"

            # Guardian retries pending not_cancelled orders even while STOPPED
            adapter.fail_cancel_ids.clear()
            guard_retry = await engine.run_guardian_once()
            assert guard_retry["retried_cancels"] == 1

            # Resume and verify end-to-end scan -> decision -> order -> position
            await engine.resume(actor="admin")
            scan_ok = await engine.run_scan_once()
            assert scan_ok["steps"]["open"] == 1
            assert scan_ok["steps"]["passed_filters"] == 1
            assert scan_ok["steps"]["llm_evaluated"] == 1
            assert scan_ok["steps"]["traded"] == 1

            positions = await db.list_positions(TradingMode.PAPER, status="open")
            assert len(positions) == 1
            assert positions[0]["protocol_version"] == "v1"
            assert positions[0]["settlement_route"] == SettlementRoute.V1_STANDARD.value

            # Simulate daily-loss breach -> auto-pauses until next UTC midnight
            now_mid = datetime(2026, 6, 15, 14, 30, tzinfo=UTC)
            await db.upsert_position(
                PositionRecord(
                    id="pos-loss",
                    mode=TradingMode.PAPER,
                    market_id="mkt-loss",
                    condition_id="cond-loss",
                    market_slug="slug-loss",
                    question="Loss?",
                    outcome=OutcomeSide.YES,
                    token_id="tok-loss",
                    status="closed",
                    shares=100.0,
                    avg_entry_price=0.60,
                    current_bid=0.0,
                    cost_basis_usd=60.0,
                    realized_pnl_usd=-60.0,
                    closed_at=now_mid,
                )
            )
            scan_loss = await engine.run_scan_once(now=now_mid)
            assert scan_loss["skipped"] is True
            assert scan_loss["reason"] == "daily_loss_limit_reached"
            assert engine.state == EngineStateName.PAUSED
            assert engine.resumes_at == next_utc_midnight(now_mid)

            # Health diagnostics (no paid LLM probe, reports real call telemetry)
            diag = HealthDiagnostics(settings, db=db, llm_router=router, researcher=researcher)
            report = await diag.run_doctor(check_network=False, loop_heartbeats=engine.loop_heartbeats)
            assert report.ok is True
            llm_comp = next(c for c in report.components if c.name == "llm")
            assert llm_comp.ok is True
            assert llm_comp.metadata["last_call_ok"] is True
    finally:
        await db.close()


# ---------------------------------------------------------------------------
# 8. SSE Hub: Full Snapshot, 15s Clock Heartbeat & Failing-Slice Isolation
# ---------------------------------------------------------------------------


async def test_sse_hub_full_snapshot_clock_and_failing_slice_isolation() -> None:
    fail_wallet = True
    positions_version = 1

    async def read_positions() -> list[dict[str, Any]]:
        return [{"v": positions_version}]

    async def read_wallet() -> dict[str, Any]:
        if fail_wallet:
            raise RuntimeError("rpc temporarily unreachable")
        return {"pusd": 42.0}

    slices: dict[str, Any] = {}
    for name in DATA_SLICE_NAMES:
        if name == "positions":
            slices[name] = read_positions
        elif name == "wallet":
            slices[name] = read_wallet
        else:
            slices[name] = lambda n=name: asyncio.sleep(0, result={"slice": n})

    hub = Hub(slices, build="testbuild123", heartbeat_seconds=0.08, batch_delay_seconds=0.01)
    active = True
    gen = hub.stream(lambda: active)

    # Message 1: full snapshot of all healthy slices + clock naming failed wallet slice
    msg1 = await anext(gen)
    assert set(msg1.keys()) == (set(ALL_SLICE_NAMES) - {"wallet"})
    assert msg1["clock"]["build"] == "testbuild123"
    assert msg1["clock"]["failed"] == ["wallet"]
    frame = format_sse_frame(msg1)
    assert frame.startswith(b"data: ") and frame.endswith(b"\n\n")

    # Wallet recovers -> heartbeat pass retries failed wallet slice automatically without killing stream!
    fail_wallet = False
    msg2 = await anext(gen)
    assert msg2["wallet"] == {"pusd": 42.0}
    assert msg2["clock"]["failed"] == []

    # Trigger changed("positions") -> receives only positions + clock
    positions_version = 2
    hub.changed("positions")
    msg3 = await anext(gen)
    assert set(msg3.keys()) == {"positions", "clock"}
    assert msg3["positions"] == [{"v": 2}]

    # Idle heartbeat emits clock-only frame
    msg4 = await anext(gen)
    assert set(msg4.keys()) == {"clock"}
    assert msg4["clock"]["failed"] == []

    # Session expires -> stream terminates cleanly
    active = False
    hub.changed("positions")
    with pytest.raises(StopAsyncIteration):
        await anext(gen)
    assert len(hub.clients) == 0


# ---------------------------------------------------------------------------
# 9. Inbox Withdrawals, Address Validation & Strict Telegram Security
# ---------------------------------------------------------------------------


async def test_inbox_and_telegram_strict_auth_known_address_and_stop(tmp_path: Path) -> None:
    known_addr = to_checksum_address("0x2222222222222222222222222222222222222222")
    unknown_addr = to_checksum_address("0x3333333333333333333333333333333333333333")
    bot_addr = to_checksum_address("0x1111111111111111111111111111111111111111")

    # Address validation checks
    grouped = format_grouped_address(known_addr)
    assert grouped.startswith("0x ") and len(grouped.replace(" ", "")) == 42

    with pytest.raises(WithdrawalValidationError):
        validate_withdrawal_destination("0x0000000000000000000000000000000000000000")
    with pytest.raises(WithdrawalValidationError):
        validate_withdrawal_destination(bot_addr, bot_address=bot_addr)
    with pytest.raises(WithdrawalValidationError):
        # Known pUSD contract refused
        validate_withdrawal_destination("0xC011a7E12a19f7B1f670d46F03B03f3342E82DFB")
    with pytest.raises(WithdrawalValidationError):
        # Bad mixed-case EIP-55 checksum refused
        validate_withdrawal_destination("0xAbCdEf012345678901234567890123456789aBcD")

    lower_check = validate_withdrawal_destination("0xabcdef012345678901234567890123456789abcd")
    assert lower_check["checksum_status"] == "missing_checksum"
    assert "without a checksum" in lower_check["checksum_note"]

    db = Database(tmp_path / "telegram.sqlite3")
    await db.connect()
    try:
        settings = Settings(
            caddy_domain="bot.example.com",
            default_withdraw_address=known_addr,
            telegram_bot_token=SecretStr("123456:ABCDEF_test_token_1234567890"),
            telegram_chat_id="999001",
            telegram_user_id="777001",
            enable_telegram_withdrawals=True,
        )
        assert build_dashboard_link(settings, "inbox/act_1") == "https://bot.example.com/#/inbox/act_1"

        adapter = FakeTradingAdapter(db=db)
        router = FallbackLLMRouter(
            primary=OpenAICompatLLMClient(api_key="sk-test"),
            settings=settings,
            db=db,
        )
        inbox = InboxService(db=db, settings=settings)
        engine = BotEngine(
            settings=settings,
            db=db,
            adapter=adapter,
            llm_router=router,
            researcher=ResearchAggregator([]),
            inbox=inbox,
        )

        sent_messages: list[dict[str, Any]] = []

        def tg_handler(request: httpx.Request) -> httpx.Response:
            body = json.loads(request.content) if request.content else {}
            sent_messages.append({"url": str(request.url), "body": body})
            return httpx.Response(200, json={"ok": True, "result": {}})

        async with httpx.AsyncClient(transport=httpx.MockTransport(tg_handler)) as tg_http:
            tg = TelegramBotClient(
                settings=settings,
                db=db,
                engine=engine,
                inbox=inbox,
                http_client=tg_http,
            )

            # Action alert links to https://<domain>/#/inbox/<id>
            req = ActionRequestRecord(
                id="act_abc",
                mode=TradingMode.PAPER,
                kind=ActionRequestKind.PROFIT_AVAILABLE,
                title="$75.00 profit ready",
                amount_usd=75.0,
            )
            await tg.send_action_request_alert(req)
            assert "https://bot.example.com/#/inbox/act_abc" in sent_messages[-1]["body"]["text"]

            # Wrong TELEGRAM_USER_ID MUST be rejected even in matching chat_id!
            res_bad_user = await tg.handle_update(
                {
                    "update_id": 1001,
                    "message": {
                        "chat": {"id": 999001, "type": "private"},
                        "from": {"id": 888888},
                        "text": "/stop",
                    },
                }
            )
            assert res_bad_user["handled"] is False
            assert res_bad_user["reason"] == "unauthorized_user_id"
            assert engine.state == EngineStateName.RUNNING

            # Duplicate update_id replay MUST be rejected!
            res_replay = await tg.handle_update(
                {
                    "update_id": 1001,
                    "message": {
                        "chat": {"id": 999001, "type": "private"},
                        "from": {"id": 777001},
                        "text": "/stop",
                    },
                }
            )
            assert res_replay["reason"] == "duplicate_update"

            # Group chat /withdraw MUST be rejected!
            res_group = await tg.handle_update(
                {
                    "update_id": 1002,
                    "message": {
                        "chat": {"id": 999001, "type": "group"},
                        "from": {"id": 777001},
                        "text": f"/withdraw 50 {known_addr}",
                    },
                }
            )
            assert res_group["handled"] is False
            assert res_group["reason"] == "private_chat_required"

            # Untrusted unknown address in private chat MUST be rejected!
            res_unknown = await tg.handle_update(
                {
                    "update_id": 1003,
                    "message": {
                        "chat": {"id": 999001, "type": "private"},
                        "from": {"id": 777001},
                        "text": f"/withdraw 50 {unknown_addr}",
                        "date": int(datetime.now(UTC).timestamp()),
                    },
                }
            )
            assert res_unknown["handled"] is False
            assert res_unknown["reason"] == "validation_rejected"

            message = {
                "chat": {"id": 999001, "type": "private"},
                "from": {"id": 777001},
                "text": f"/withdraw 50.000001 {known_addr}",
                "date": int(datetime.now(UTC).timestamp()),
            }
            for n, changes in enumerate((
                {"forward_origin": {"type": "user"}},
                {"date": 1},
                {"text": "/withdraw 0.0000001"},
                {"text": "/withdraw NaN"},
            )):
                refused = await tg.handle_update({"update_id": 1200 + n, "message": message | changes})
                assert refused["handled"] is False
            assert not await db.list_withdrawals("paper")

            # Known DEFAULT_WITHDRAW_ADDRESS in private chat succeeds & sends full grouped address + Confirm button
            res_wd = await tg.handle_update(
                {
                    "update_id": 1004,
                    "message": message,
                }
            )
            assert res_wd["handled"] is True
            wd_id = res_wd["withdrawal_id"]
            assert grouped in res_wd["reply"]
            assert "50.000001" in res_wd["reply"]

            # Inline Confirm callback executes withdrawal once
            res_cb = await tg.handle_update(
                {
                    "update_id": 1005,
                    "callback_query": {
                        "id": "cb_1",
                        "from": {"id": 777001},
                        "message": {"chat": message["chat"], "date": message["date"]},
                        "data": f"wd_confirm:{wd_id}",
                    },
                }
            )
            assert res_cb["handled"] is True
            assert res_cb["status"] == "confirmed"
            assert len(adapter.withdrawals_executed) == 1
            assert (await db.get_account("paper"))["cash_usd"] == 949.999999

            # Authorized /stop halts the engine!
            res_stop = await tg.handle_update(
                {
                    "update_id": 1006,
                    "message": {
                        "chat": {"id": 999001, "type": "private"},
                        "from": {"id": 777001},
                        "text": "/stop",
                    },
                }
            )
            assert res_stop["handled"] is True
            assert engine.state == EngineStateName.STOPPED

        # Webhook retry test (503 -> 200)
        attempts = {"n": 0}

        def wh_handler(_req: httpx.Request) -> httpx.Response:
            attempts["n"] += 1
            if attempts["n"] == 1:
                return httpx.Response(503)
            return httpx.Response(200, json={"ok": True})

        async with httpx.AsyncClient(transport=httpx.MockTransport(wh_handler)) as wh_http:
            wh = WebhookNotifier(
                webhook_url="https://hooks.example.com/webhooks/supersecret1234567890",
                max_retries=2,
                retry_initial_seconds=0.01,
                http_client=wh_http,
            )
            ok = await wh.send_event("alert", {"id": "act_1"})
            assert ok is True
            assert attempts["n"] == 2
    finally:
        await db.close()


# ---------------------------------------------------------------------------
# 10. Health Diagnostics, Go-Live Checklist, Wallet Sync & Manual Close While Stopped
# ---------------------------------------------------------------------------


async def test_health_go_live_checklist_wallet_sync_and_manual_close_while_stopped(
    tmp_path: Path,
) -> None:
    db = Database(tmp_path / "health_wallet.sqlite3")
    await db.connect()
    try:
        settings = Settings(
            llm_primary_api_key=SecretStr("sk-test-live-check"),
            min_pol_gas=0.5,
            profit_prompt_threshold_usd=50.0,
            polygon_rpc_url="https://rpc.example.com/v2/secret_token_999",
        )
        # Seed cash above baseline ($1000 baseline, $1080 cash -> $80 profit >= $50 threshold)
        await db.update_account_balances(TradingMode.PAPER, cash_usd=1080.0)
        await db.upsert_position(
            PositionRecord(
                id="pos-open-1",
                mode=TradingMode.PAPER,
                market_id="mkt-close",
                condition_id="cond-close",
                market_slug="slug-close",
                question="Manual close while stopped?",
                outcome=OutcomeSide.YES,
                token_id="tok-close",
                status="open",
                shares=20.0,
                avg_entry_price=0.50,
                current_bid=0.60,
                cost_basis_usd=10.0,
            )
        )

        adapter = FakeTradingAdapter(
            db=db, books={
                "tok-close": OrderBookSnapshot.from_levels(
                    "tok-close",
                    raw_bids=[(0.62, 100.0)],
                    raw_asks=[(0.64, 100.0)],
                )
            }
        )
        router = FallbackLLMRouter(
            primary=OpenAICompatLLMClient(api_key="sk-test-live-check"),
            settings=settings,
            db=db,
        )
        router.last_call_ok = True
        router.last_call_at = datetime.now(UTC)

        researcher = ResearchAggregator([])
        researcher.last_source_counts = {"rss": 4}
        researcher.last_fetched_at = datetime.now(UTC)

        inbox = InboxService(db=db, settings=settings)
        engine = BotEngine(
            settings=settings,
            db=db,
            adapter=adapter,
            llm_router=router,
            researcher=researcher,
            inbox=inbox,
        )

        # Wallet sync raises PROFIT_AVAILABLE card and snapshots equity
        sync1 = await engine.run_wallet_sync_once()
        assert sync1["cash_usd"] == pytest.approx(1080.0)
        reqs = await db.list_open_action_requests(TradingMode.PAPER)
        assert len(reqs) == 1
        assert reqs[0]["kind"] == ActionRequestKind.PROFIT_AVAILABLE.value

        # Second sync deduplicates (no duplicate PROFIT_AVAILABLE card)
        await engine.run_wallet_sync_once()
        assert len(await db.list_open_action_requests(TradingMode.PAPER)) == 1

        # Resolving with compound raises profit_baseline_usd
        compounded = await inbox.resolve_action(
            reqs[0]["id"],
            TradingMode.PAPER,
            "compound",
            actor="admin",
        )
        assert compounded is True
        acc = await db.get_account(TradingMode.PAPER)
        assert float(acc["profit_baseline_usd"]) == pytest.approx(1080.0)

        # Manual close works even while engine is STOPPED and blocks re-entry!
        await engine.halt(actor="admin", reason="Maintenance")
        assert engine.state == EngineStateName.STOPPED
        closed_pos = await engine.manual_close_position(
            "pos-open-1",
            min_price=0.60,
            block_reentry=True,
            actor="admin",
        )
        assert closed_pos["status"] == "closed"
        assert await db.is_market_blocked("mkt-close", TradingMode.PAPER) is True

        # HealthDiagnostics network checks & Go-Live checklist
        def net_handler(request: httpx.Request) -> httpx.Response:
            url = str(request.url)
            if "rpc.example.com" in url:
                return httpx.Response(200, json={"jsonrpc": "2.0", "id": 1, "result": "0x89"})
            if "geoblock" in url:
                return httpx.Response(200, json={"blocked": False, "country": "GB"})
            if "gamma-api.polymarket.com" in url or "clob.polymarket.com" in url:
                return httpx.Response(200, json={"ok": True})
            return httpx.Response(404)

        async with httpx.AsyncClient(transport=httpx.MockTransport(net_handler)) as net_http:
            diag = HealthDiagnostics(
                settings,
                db=db,
                llm_router=router,
                researcher=researcher,
                http_client=net_http,
            )
            rpc = await diag.test_connection("polygon_rpc")
            assert rpc.ok is True
            assert rpc.metadata["chain_id"] == 137
            assert "secret_token_999" not in rpc.metadata["url"]

            geo = await diag.test_connection("geoblock")
            assert not geo.ok and geo.metadata["geoblock_mode"] == "close_only"
            assert "Close-only (GB)" in geo.detail

            # Go-live fails if approvals are incomplete
            not_ready = await diag.evaluate_go_live_checklist(
                balances=adapter.balances,
                approvals_complete=False,
                closed_only=False,
                geoblock_ok=True,
            )
            assert not_ready["ready"] is False
            assert "trading_approvals" in not_ready["blocking_reasons"]

            # Go-live passes when all criteria are satisfied
            # Add a provider so researcher.providers is non-empty
            researcher.providers.append(RssNewsAdapter(enable_google_news=True, http_client=net_http))
            ready = await diag.evaluate_go_live_checklist(
                balances=adapter.balances,
                approvals_complete=True,
                closed_only=False,
                geoblock_ok=True,
            )
            assert ready["ready"] is True
            assert ready["blocking_reasons"] == []
    finally:
        await db.close()
