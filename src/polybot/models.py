"""Domain models, enums, fee math, and orderbook depth-walking for polybot."""

from __future__ import annotations

from collections.abc import Iterable
from datetime import UTC, datetime
from decimal import Decimal
from enum import StrEnum
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field, model_validator


def utc_now() -> datetime:
    """Return timezone-aware current UTC timestamp."""
    return datetime.now(UTC)


class BasePolyModel(BaseModel):
    """Base Pydantic model hiding raw input values in validation errors."""

    model_config = ConfigDict(hide_input_in_errors=True)


# ---------------------------------------------------------------------------
# Enums
# ---------------------------------------------------------------------------


class TradingMode(StrEnum):
    PAPER = "paper"
    SHADOW = "shadow"
    CANARY = "canary"
    LIVE = "live"

    @property
    def uses_real_funds(self) -> bool:
        return self in (TradingMode.CANARY, TradingMode.LIVE)


class ConnectionMode(StrEnum):
    OBSERVE = "observe"
    SESSION_KEY = "session_key"
    RELAYER_ACCOUNT = "relayer_account"
    BUILDER_BOT = "builder_bot"
    LEGACY_SMART_WALLET = "legacy_smart_wallet"
    ALLOWLISTED_EOA = "allowlisted_eoa"


class GeoblockMode(StrEnum):
    UNRESTRICTED = "unrestricted"
    FRONTEND_CLOSE_ONLY_API_OPEN = "frontend_close_only_api_open"
    CLOSE_ONLY = "close_only"
    FULLY_BLOCKED = "fully_blocked"
    UNKNOWN = "unknown"


class EngineStateName(StrEnum):
    RUNNING = "running"
    PAUSED = "paused"
    STOPPED = "stopped"


class WalletType(StrEnum):
    EOA = "eoa"
    POLY_PROXY = "poly_proxy"
    GNOSIS_SAFE = "gnosis_safe"
    DEPOSIT_WALLET = "deposit_wallet"


class SettlementRoute(StrEnum):
    V1_STANDARD = "v1_standard"
    V1_NEGRISK = "v1_negrisk"
    V2_EXCHANGE_V3 = "v2_exchange_v3"


class LLMProviderKind(StrEnum):
    OPENAI_COMPAT = "openai_compat"
    ANTHROPIC = "anthropic"
    GEMINI = "gemini"
    CODEX_OAUTH = "codex_oauth"
    ANTIGRAVITY_OAUTH = "antigravity_oauth"
    CLAUDE_OAUTH = "claude_oauth"


class StrategyKind(StrEnum):
    AI = "ai"
    ARB = "arb"


class OrderSide(StrEnum):
    BUY = "BUY"
    SELL = "SELL"


class OutcomeSide(StrEnum):
    YES = "YES"
    NO = "NO"


class WithdrawalStatus(StrEnum):
    PENDING = "pending"
    SENDING = "sending"
    SENT = "sent"
    CONFIRMED = "confirmed"
    FAILED = "failed"
    REJECTED = "rejected"
    EXPIRED = "expired"


class ActionRequestKind(StrEnum):
    PROFIT_AVAILABLE = "PROFIT_AVAILABLE"
    ADD_GAS = "ADD_GAS"
    CIRCUIT_BREAKER = "CIRCUIT_BREAKER"
    UNMATCHED_ARB_LEG = "UNMATCHED_ARB_LEG"
    SYSTEM_ALERT = "SYSTEM_ALERT"


# ---------------------------------------------------------------------------
# Public account evidence and bridge routing
# ---------------------------------------------------------------------------


class SessionGrantEvidence(BasePolyModel):
    holder_address: str
    signer_address: str
    owner_address: str
    scopes: tuple[str, ...] = ()
    valid_until: datetime | None = None
    verified_at: datetime | None = None
    registry_active: bool = False
    withdraw_capable: bool = False


class AccountReadiness(BasePolyModel):
    connection_mode: ConnectionMode = ConnectionMode.OBSERVE
    wallet_type: WalletType | None = None
    holder_address: str = ""
    signer_address: str = ""
    geoblock_mode: GeoblockMode = GeoblockMode.UNKNOWN
    country_code: str = ""
    region_code: str = ""
    closed_only_account: bool = False
    can_buy: bool = False
    can_sell: bool = False
    can_merge: bool = False
    can_redeem: bool = False
    can_withdraw: bool = False
    gas_sponsored: bool = False
    missing_approvals: list[str] = Field(default_factory=list)
    session_grant: SessionGrantEvidence | None = None
    blocking_reasons: list[str] = Field(default_factory=list)
    warnings: list[str] = Field(default_factory=list)


class BridgeAssetInfo(BasePolyModel):
    chain_id: str
    chain_name: str
    token_address: str
    token_symbol: str
    token_name: str = ""
    decimals: int = Field(ge=0, le=255)
    min_checkout_usd: float = Field(ge=0, allow_inf_nan=False)


class BridgeQuoteInfo(BasePolyModel):
    quote_id: str
    from_chain_id: str
    from_token_address: str
    from_amount_base_unit: str = Field(pattern=r"^[0-9]+$")
    to_chain_id: str
    to_token_address: str
    est_to_amount_base_unit: str = Field(pattern=r"^[0-9]+$")
    est_checkout_time_ms: int | None = Field(default=None, ge=0)
    est_fee_usd: float | None = Field(default=None, ge=0, allow_inf_nan=False)


class BridgeDepositInstructions(BasePolyModel):
    holder_address: str
    addresses: dict[str, str]
    note: str = ""


class BridgeTransferStatus(BasePolyModel):
    deposit_address: str
    status: str
    from_chain_id: str
    from_token_address: str
    from_amount_base_unit: str = Field(pattern=r"^[0-9]+$")
    to_chain_id: str
    to_token_address: str
    tx_hash: str = ""
    created_at: datetime | None = None


# ---------------------------------------------------------------------------
# Fee Schedule & Orderbook Models
# ---------------------------------------------------------------------------


class FeeScheduleModel(BasePolyModel):
    """Polymarket dynamic non-linear fee schedule.

    Taker fee per share: ``rate * (p * (1 - p)) ** exponent``.
    Makers pay zero when ``taker_only`` is True.
    """

    rate: float = Field(default=0.0, ge=0.0)
    exponent: int = Field(default=1, ge=0)
    taker_only: bool = True
    rebate_rate: float = Field(default=0.0, ge=0.0)

    def taker_fee_per_share_decimal(self, price: Decimal | float | str) -> Decimal:
        """Return exact Decimal taker fee per share at ``price``."""
        p = price if isinstance(price, Decimal) else Decimal(str(price))
        if self.rate <= 0.0 or p <= Decimal("0") or p >= Decimal("1"):
            return Decimal("0")
        rate_dec = Decimal(str(self.rate))
        variance_term = p * (Decimal("1") - p)
        return rate_dec * (variance_term**self.exponent)

    def taker_fee_per_share(self, price: float) -> float:
        """Return float taker fee per share at ``price``."""
        return float(self.taker_fee_per_share_decimal(price))

    def total_taker_fee_decimal(
        self,
        shares: Decimal | float | str,
        price: Decimal | float | str,
    ) -> Decimal:
        """Return exact Decimal taker fee for ``shares`` at ``price``."""
        qty = shares if isinstance(shares, Decimal) else Decimal(str(shares))
        if qty <= Decimal("0"):
            return Decimal("0")
        return qty * self.taker_fee_per_share_decimal(price)

    def total_taker_fee(self, shares: float, price: float) -> float:
        """Return float taker fee for ``shares`` at ``price``."""
        return float(self.total_taker_fee_decimal(shares, price))

    def maker_fee_per_share(self, price: float) -> float:
        """Return maker fee per share (0.0 when ``taker_only`` is True)."""
        if self.taker_only:
            return 0.0
        return self.taker_fee_per_share(price)


class OrderBookLevel(BasePolyModel):
    """Single price level on a CLOB orderbook."""

    price: float = Field(ge=0.0, le=1.0)
    size: float = Field(ge=0.0)

    @property
    def price_dec(self) -> Decimal:
        return Decimal(str(self.price))

    @property
    def size_dec(self) -> Decimal:
        return Decimal(str(self.size))


class BookWalkQuote(BasePolyModel):
    """Result of walking an L2 orderbook for a target size or budget."""

    filled_shares: float = 0.0
    vwap_price: float = 0.0
    worst_price: float = 0.0
    notional_usd: float = 0.0
    fee_usd: float = 0.0
    slippage_bps: float = 0.0
    feasible: bool = False
    reject_reason: str | None = None


def _coerce_level(raw: Any) -> OrderBookLevel | None:
    """Coerce dict, tuple, or SDK level object into an OrderBookLevel."""
    if isinstance(raw, OrderBookLevel):
        level = raw
    elif isinstance(raw, dict):
        level = OrderBookLevel(price=float(raw["price"]), size=float(raw["size"]))
    elif isinstance(raw, (tuple, list)) and len(raw) >= 2:
        level = OrderBookLevel(price=float(raw[0]), size=float(raw[1]))
    elif hasattr(raw, "price") and hasattr(raw, "size"):
        level = OrderBookLevel(price=float(raw.price), size=float(raw.size))
    else:
        raise TypeError(f"Unsupported orderbook level type: {type(raw).__name__}")
    if level.size <= 0.0:
        return None
    return level


class OrderBookSnapshot(BasePolyModel):
    """Canonical L2 orderbook snapshot.

    Canonical ordering enforced on construction:
    - ``bids`` sorted **descending** by price (``bids[0]`` is best bid)
    - ``asks`` sorted **ascending** by price (``asks[0]`` is best ask)
    """

    token_id: str
    bids: list[OrderBookLevel] = Field(default_factory=list)
    asks: list[OrderBookLevel] = Field(default_factory=list)
    min_order_size: float = Field(default=5.0, ge=0.0)
    tick_size: float = Field(default=0.01, gt=0.0)
    server_timestamp_ms: int | None = None
    received_monotonic_ms: int | None = None

    @model_validator(mode="after")
    def _normalize_ordering(self) -> OrderBookSnapshot:
        self.bids = sorted(
            (lvl for lvl in self.bids if lvl.size > 0.0),
            key=lambda lvl: lvl.price_dec,
            reverse=True,
        )
        self.asks = sorted(
            (lvl for lvl in self.asks if lvl.size > 0.0),
            key=lambda lvl: lvl.price_dec,
        )
        return self

    @classmethod
    def from_levels(
        cls,
        token_id: str,
        raw_bids: Iterable[Any],
        raw_asks: Iterable[Any],
        *,
        min_order_size: float = 5.0,
        tick_size: float = 0.01,
        server_timestamp_ms: int | None = None,
        received_monotonic_ms: int | None = None,
    ) -> OrderBookSnapshot:
        """Build a normalized OrderBookSnapshot from raw SDK/REST levels.

        SDK 0.24.0 returns bids ascending and asks descending; this constructor
        normalizes bids descending (best first) and asks ascending (best first).
        """
        bids = [lvl for item in raw_bids if (lvl := _coerce_level(item)) is not None]
        asks = [lvl for item in raw_asks if (lvl := _coerce_level(item)) is not None]
        return cls(
            token_id=token_id,
            bids=bids,
            asks=asks,
            min_order_size=min_order_size,
            tick_size=tick_size,
            server_timestamp_ms=server_timestamp_ms,
            received_monotonic_ms=received_monotonic_ms,
        )

    @property
    def best_bid(self) -> float | None:
        return self.bids[0].price if self.bids else None

    @property
    def best_ask(self) -> float | None:
        return self.asks[0].price if self.asks else None

    @property
    def mid_price(self) -> float | None:
        if self.best_bid is not None and self.best_ask is not None:
            return float((Decimal(str(self.best_bid)) + Decimal(str(self.best_ask))) / Decimal("2"))
        return self.best_ask if self.best_ask is not None else self.best_bid

    @property
    def spread(self) -> float | None:
        if self.best_bid is None or self.best_ask is None:
            return None
        return float(Decimal(str(self.best_ask)) - Decimal(str(self.best_bid)))

    def walk_buy_vwap(
        self,
        target_shares: float,
        fee_schedule: FeeScheduleModel | None = None,
    ) -> BookWalkQuote:
        """Walk the ask side in Decimal arithmetic to buy ``target_shares``."""
        target = Decimal(str(target_shares))
        min_size = Decimal(str(self.min_order_size))
        if target <= Decimal("0"):
            return BookWalkQuote(feasible=False, reject_reason="non_positive_size")
        if not self.asks:
            return BookWalkQuote(feasible=False, reject_reason="empty_ask_book")
        if target < min_size:
            return BookWalkQuote(feasible=False, reject_reason="below_min_order_size")

        remaining = target
        filled = Decimal("0")
        notional = Decimal("0")
        fee_total = Decimal("0")
        worst = Decimal("0")
        best = self.asks[0].price_dec

        for lvl in self.asks:
            if remaining <= Decimal("0"):
                break
            take = min(lvl.size_dec, remaining)
            filled += take
            notional += take * lvl.price_dec
            if fee_schedule is not None:
                fee_total += fee_schedule.total_taker_fee_decimal(take, lvl.price_dec)
            worst = lvl.price_dec
            remaining -= take

        vwap = notional / filled if filled > Decimal("0") else Decimal("0")
        slippage_bps = (
            ((vwap - best) / best) * Decimal("10000")
            if filled > Decimal("0") and best > Decimal("0")
            else Decimal("0")
        )
        if remaining > Decimal("0"):
            return BookWalkQuote(
                filled_shares=float(filled),
                vwap_price=float(vwap),
                worst_price=float(worst),
                notional_usd=float(notional),
                fee_usd=float(fee_total),
                slippage_bps=float(slippage_bps),
                feasible=False,
                reject_reason="insufficient_ask_depth",
            )
        return BookWalkQuote(
            filled_shares=float(filled),
            vwap_price=float(vwap),
            worst_price=float(worst),
            notional_usd=float(notional),
            fee_usd=float(fee_total),
            slippage_bps=float(slippage_bps),
            feasible=True,
            reject_reason=None,
        )

    def walk_buy_notional(
        self,
        max_usd: float,
        fee_schedule: FeeScheduleModel | None = None,
    ) -> BookWalkQuote:
        """Walk the ask side in Decimal arithmetic spending up to ``max_usd`` (including taker fee)."""
        budget = Decimal(str(max_usd))
        min_size = Decimal(str(self.min_order_size))
        if budget <= Decimal("0"):
            return BookWalkQuote(feasible=False, reject_reason="non_positive_budget")
        if not self.asks:
            return BookWalkQuote(feasible=False, reject_reason="empty_ask_book")

        remaining_usd = budget
        filled = Decimal("0")
        notional = Decimal("0")
        fee_total = Decimal("0")
        worst = Decimal("0")
        best = self.asks[0].price_dec

        for lvl in self.asks:
            if remaining_usd <= Decimal("1e-12"):
                break
            unit_fee = (
                fee_schedule.taker_fee_per_share_decimal(lvl.price_dec)
                if fee_schedule is not None
                else Decimal("0")
            )
            unit_total = lvl.price_dec + unit_fee
            if unit_total <= Decimal("0"):
                continue
            max_take = remaining_usd / unit_total
            take = min(lvl.size_dec, max_take)
            if take <= Decimal("0"):
                break
            lvl_notional = take * lvl.price_dec
            lvl_fee = take * unit_fee
            filled += take
            notional += lvl_notional
            fee_total += lvl_fee
            worst = lvl.price_dec
            remaining_usd -= lvl_notional + lvl_fee

        vwap = notional / filled if filled > Decimal("0") else Decimal("0")
        slippage_bps = (
            ((vwap - best) / best) * Decimal("10000")
            if filled > Decimal("0") and best > Decimal("0")
            else Decimal("0")
        )
        if filled < min_size:
            return BookWalkQuote(
                filled_shares=float(filled),
                vwap_price=float(vwap),
                worst_price=float(worst),
                notional_usd=float(notional),
                fee_usd=float(fee_total),
                slippage_bps=float(slippage_bps),
                feasible=False,
                reject_reason="below_min_order_size",
            )
        return BookWalkQuote(
            filled_shares=float(filled),
            vwap_price=float(vwap),
            worst_price=float(worst),
            notional_usd=float(notional),
            fee_usd=float(fee_total),
            slippage_bps=float(slippage_bps),
            feasible=True,
            reject_reason=None,
        )

    def walk_sell_vwap(
        self,
        target_shares: float,
        fee_schedule: FeeScheduleModel | None = None,
    ) -> BookWalkQuote:
        """Walk the bid side in Decimal arithmetic to sell ``target_shares``."""
        target = Decimal(str(target_shares))
        min_size = Decimal(str(self.min_order_size))
        if target <= Decimal("0"):
            return BookWalkQuote(feasible=False, reject_reason="non_positive_size")
        if not self.bids:
            return BookWalkQuote(feasible=False, reject_reason="empty_bid_book")
        if target < min_size:
            return BookWalkQuote(feasible=False, reject_reason="below_min_order_size")

        remaining = target
        filled = Decimal("0")
        notional = Decimal("0")
        fee_total = Decimal("0")
        worst = Decimal("0")
        best = self.bids[0].price_dec

        for lvl in self.bids:
            if remaining <= Decimal("0"):
                break
            take = min(lvl.size_dec, remaining)
            filled += take
            notional += take * lvl.price_dec
            if fee_schedule is not None:
                fee_total += fee_schedule.total_taker_fee_decimal(take, lvl.price_dec)
            worst = lvl.price_dec
            remaining -= take

        vwap = notional / filled if filled > Decimal("0") else Decimal("0")
        slippage_bps = (
            ((best - vwap) / best) * Decimal("10000")
            if filled > Decimal("0") and best > Decimal("0")
            else Decimal("0")
        )
        if remaining > Decimal("0"):
            return BookWalkQuote(
                filled_shares=float(filled),
                vwap_price=float(vwap),
                worst_price=float(worst),
                notional_usd=float(notional),
                fee_usd=float(fee_total),
                slippage_bps=float(slippage_bps),
                feasible=False,
                reject_reason="insufficient_bid_depth",
            )
        return BookWalkQuote(
            filled_shares=float(filled),
            vwap_price=float(vwap),
            worst_price=float(worst),
            notional_usd=float(notional),
            fee_usd=float(fee_total),
            slippage_bps=float(slippage_bps),
            feasible=True,
            reject_reason=None,
        )


# ---------------------------------------------------------------------------
# Market, Research & Forecast Models
# ---------------------------------------------------------------------------


class MarketCandidate(BasePolyModel):
    """Normalized Polymarket market candidate carrying 3-route settlement metadata."""

    market_id: str
    condition_id: str
    question: str
    slug: str
    event_id: str = ""
    event_title: str = ""
    category: str = ""
    protocol_version: Literal["v1", "v2"] = "v1"
    settlement_route: SettlementRoute = SettlementRoute.V1_STANDARD
    neg_risk: bool = False
    is_augmented_placeholder: bool = False
    yes_token_id: str
    no_token_id: str
    yes_position_id: str | None = None
    no_position_id: str | None = None
    yes_price: float = Field(ge=0.0, le=1.0)
    no_price: float = Field(ge=0.0, le=1.0)
    best_bid: float | None = None
    best_ask: float | None = None
    spread: float | None = None
    liquidity_usd: float = Field(default=0.0, ge=0.0)
    volume_24h_usd: float = Field(default=0.0, ge=0.0)
    min_order_size: float = Field(default=5.0, ge=0.0)
    tick_size: float = Field(default=0.01, gt=0.0)
    fees_enabled: bool = False
    fee_schedule: FeeScheduleModel = Field(default_factory=FeeScheduleModel)
    active: bool = True
    closed: bool = False
    accepting_orders: bool = True
    end_date: datetime | None = None
    resolution_status: str | None = None
    resolution_source: str | None = None
    description: str = ""
    clarifications_text: str = ""
    rules_hash: str = ""
    clear_book_on_start: bool = False
    taker_delay_ms: int = Field(default=0, ge=0)
    itode_enabled: bool = False
    game_start_at: datetime | None = None
    neg_risk_market_id: str = ""
    neg_risk_outcome_count: int = Field(default=0, ge=0)
    onchain_event_id: str = ""
    neg_risk_augmented: bool = False
    is_other_or_placeholder: bool = False
    rewards_min_size: float = Field(default=0.0, ge=0, allow_inf_nan=False)
    rewards_max_spread_cents: float = Field(default=0.0, ge=0, allow_inf_nan=False)
    rewards_daily_rate_usd: float = Field(default=0.0, ge=0, allow_inf_nan=False)
    risk_factor: str = "uncategorized"
    oracle_kind: str = "uma_objective"
    dispute_hazard: float = Field(default=0.01, ge=0, le=1)
    uma_state: str = ""


class CompiledMarketRules(BasePolyModel):
    rules_hash: str
    oracle_kind: str
    primary_source: str = ""
    cutoff_utc: datetime | None = None
    timezone_note: str = ""
    subjective_terms: list[str] = Field(default_factory=list)
    dispute_hazard: float = Field(default=0.01, ge=0, le=1)
    is_tradable_rule: bool = False
    rejection_reason: str = ""


class ResearchSnippet(BasePolyModel):
    """Numbered external research snippet for citation-tracked LLM forecasting."""

    id: int
    title: str
    url: str
    source: str
    published_at: str | None = None
    summary: str = ""


class ResearchBundle(BasePolyModel):
    """Aggregated research output for a market question."""

    query: str
    snippets: list[ResearchSnippet] = Field(default_factory=list)
    news_hash: str = ""
    fetched_at: datetime = Field(default_factory=utc_now)
    source_counts: dict[str, int] = Field(default_factory=dict)


class WhyBullet(BasePolyModel):
    """Single LLM reasoning bullet linked to numbered ResearchSnippet IDs."""

    text: str
    sources: list[int] = Field(default_factory=list)


class EnsembleRoleVote(BasePolyModel):
    role: str
    provider: str
    model: str
    p_raw: float = Field(ge=0, le=1)
    confidence: float = Field(ge=0, le=1)
    recommended_action: str = "SKIP"
    cited_source_ids: list[int] = Field(default_factory=list)
    rule_veto: bool = False
    latency_ms: int = Field(default=0, ge=0)
    estimated_cost_usd: float = Field(default=0.0, ge=0, allow_inf_nan=False)


class EnsembleForecastSummary(BasePolyModel):
    p_extremized: float | None = Field(default=None, ge=0, le=1)
    p_market_mid: float | None = Field(default=None, ge=0, le=1)
    p_blended: float | None = Field(default=None, ge=0, le=1)
    disagreement_std: float | None = Field(default=None, ge=0, le=1)
    uncertainty_band: float = Field(default=0.0, ge=0, le=1)
    dispute_haircut: float = Field(default=0.0, ge=0, le=1)
    abstain_code: str = ""
    rules_hash: str = ""
    role_votes: list[EnsembleRoleVote] = Field(default_factory=list)


class ForecastResult(EnsembleForecastSummary):
    """Structured AI probability forecast and calibration metadata."""

    raw_probability_yes: float = Field(ge=0.0, le=1.0)
    calibrated_probability_yes: float = Field(ge=0.0, le=1.0)
    confidence: float = Field(ge=0.0, le=1.0)
    recommended_side: OutcomeSide | None = None
    recommended_action: str = "SKIP"
    why_bullets: list[WhyBullet] = Field(default_factory=list)
    key_risks: list[str] = Field(default_factory=list)
    invalidation_triggers: list[str] = Field(default_factory=list)
    provider_name: str = ""
    model_name: str = ""
    prompt_tokens: int = Field(default=0, ge=0)
    completion_tokens: int = Field(default=0, ge=0)
    estimated_cost_usd: float = Field(default=0.0, ge=0.0)
    latency_ms: int = Field(default=0, ge=0)
    used_fallback: bool = False


# ---------------------------------------------------------------------------
# Strategy, Portfolio & Wallet Records
# ---------------------------------------------------------------------------


class KellySizingResult(BasePolyModel):
    """Fee- and slippage-adjusted Fractional Kelly position sizing output."""

    side: OutcomeSide | None = None
    entry_price: float = 0.0
    fee_per_share: float = 0.0
    slippage_per_share: float = 0.0
    raw_edge: float = 0.0
    net_edge: float = 0.0
    full_kelly_fraction: float = 0.0
    scaled_kelly_fraction: float = 0.0
    uncapped_stake_usd: float = 0.0
    stake_usd: float = 0.0
    shares: float = 0.0
    capped_by: str | None = None
    feasible: bool = False
    reject_reason: str | None = None


class ArbOpportunity(BasePolyModel):
    """Single-condition binary arbitrage quote across YES and NO orderbooks."""

    market_id: str
    condition_id: str
    settlement_route: SettlementRoute = SettlementRoute.V1_STANDARD
    target_shares: float = 0.0
    yes_quote: BookWalkQuote = Field(default_factory=BookWalkQuote)
    no_quote: BookWalkQuote = Field(default_factory=BookWalkQuote)
    combined_cost_usd: float = 0.0
    total_fee_usd: float = 0.0
    gas_reserve_usd: float = 0.0
    expected_payout_usd: float = 0.0
    net_profit_usd: float = 0.0
    net_edge_per_share: float = 0.0
    feasible: bool = False
    reject_reason: str | None = None


class StructuralSignal(BasePolyModel, allow_inf_nan=False):
    kind: Literal["barrier_implication", "negrisk_sum", "endgame_data_bond"]
    market_ids: list[str]
    legs: list[dict[str, Any]]
    min_terminal_payout_usd: float
    all_in_cost_usd: float = Field(ge=0)
    net_edge_usd: float
    rules_verified: bool = False
    notes: list[str] = Field(default_factory=list)


class PromotionGateReport(BasePolyModel, allow_inf_nan=False):
    evaluated_at: datetime = Field(default_factory=utc_now)
    cohort_days: int = Field(default=0, ge=0)
    resolved_clusters: int = Field(default=0, ge=0)
    simulated_cycles: int = Field(default=0, ge=0)
    labeled_ratio: float = Field(default=0, ge=0, le=1)
    model_brier: float | None = Field(default=None, ge=0, le=1)
    market_brier: float | None = Field(default=None, ge=0, le=1)
    paired_brier_delta: float | None = None
    paired_brier_upper_95: float | None = None
    brier_skill_score: float | None = None
    shadow_net_pnl_usd: float = 0.0
    avg_markout_60s_bps: float | None = None
    eligible_for_canary: bool = False
    blocking_reasons: list[str] = Field(default_factory=list)


class PositionRecord(BasePolyModel):
    """Persisted open or closed trading position."""

    id: str
    mode: TradingMode
    market_id: str
    condition_id: str
    event_id: str = ""
    event_title: str = ""
    category: str = ""
    risk_factor: str = "uncategorized"
    market_slug: str
    question: str
    outcome: OutcomeSide
    token_id: str
    position_id_v2: str | None = None
    protocol_version: Literal["v1", "v2"] = "v1"
    settlement_route: SettlementRoute = SettlementRoute.V1_STANDARD
    strategy: StrategyKind = StrategyKind.AI
    pair_id: str | None = None
    decision_id: int | None = None
    status: str = "open"
    shares: float = 0.0
    avg_entry_price: float = 0.0
    current_bid: float = 0.0
    cost_basis_usd: float = 0.0
    fees_paid_usd: float = 0.0
    entry_slippage_bps: float = 0.0
    realized_pnl_usd: float = 0.0
    take_profit_price: float | None = None
    stop_loss_price: float | None = None
    end_date: datetime | None = None
    resolution_status: str | None = None
    marked_at: datetime = Field(default_factory=utc_now)
    opened_at: datetime = Field(default_factory=utc_now)
    closed_at: datetime | None = None


class OrderRecord(BasePolyModel):
    """Persisted order intent and lifecycle state."""

    id: str
    client_intent_id: str
    pair_id: str | None = None
    position_id: str | None = None
    decision_id: int | None = None
    exchange_order_id: str | None = None
    mode: TradingMode
    market_id: str
    condition_id: str = ""
    risk_factor: str = "uncategorized"
    token_id: str
    protocol_version: Literal["v1", "v2"] = "v1"
    settlement_route: SettlementRoute = SettlementRoute.V1_STANDARD
    side: OrderSide
    outcome: OutcomeSide
    order_type: str = "LIMIT"
    post_only: bool = False
    price: float
    requested_size: float
    filled_size: float = 0.0
    fee_usd: float = 0.0
    reserved_usd: float = 0.0
    status: str = "pending"
    reason: str = ""
    expires_at: datetime | None = None
    created_at: datetime = Field(default_factory=utc_now)
    updated_at: datetime = Field(default_factory=utc_now)


class DecisionRecord(BasePolyModel):
    """Persisted AI decision with immutable Decision Inspector trace."""

    id: int | None = None
    mode: TradingMode
    market_id: str
    condition_id: str = ""
    event_id: str = ""
    question: str
    market_price_yes: float
    raw_ai_prob_yes: float | None = None
    calibrated_ai_prob_yes: float | None = None
    confidence: float | None = None
    net_edge: float | None = None
    kelly_stake_usd: float = 0.0
    recommended_action: str = "SKIP"
    skip_code: str | None = None
    rationale: dict[str, Any] = Field(default_factory=dict)
    sources: list[dict[str, Any]] = Field(default_factory=list)
    trace: dict[str, Any] = Field(default_factory=dict)
    news_hash: str = ""
    provider_name: str = ""
    model_name: str = ""
    prompt_tokens: int = 0
    completion_tokens: int = 0
    estimated_cost_usd: float = 0.0
    rules_hash: str = ""
    p_extremized: float | None = Field(default=None, ge=0, le=1)
    p_blended: float | None = Field(default=None, ge=0, le=1)
    disagreement_std: float | None = Field(default=None, ge=0, le=1)
    abstain_code: str = ""
    ensemble: EnsembleForecastSummary | None = None
    resolved_yes: Literal[0, 1] | None = None
    payout_ratio: float | None = Field(default=None, ge=0, le=1)
    uma_state: str = ""
    resolved_at: datetime | None = None
    created_at: datetime = Field(default_factory=utc_now)


class ActionRequestRecord(BasePolyModel):
    """Mode-scoped operator inbox item requiring review or action."""

    id: str
    mode: TradingMode
    kind: ActionRequestKind
    title: str
    payload: dict[str, Any] = Field(default_factory=dict)
    amount_usd: float | None = None
    checks: dict[str, Any] = Field(default_factory=dict)
    status: str = "open"
    snooze_until: datetime | None = None
    expires_at: datetime | None = None
    decided_by: str | None = None
    decided_at: datetime | None = None
    error: str | None = None
    created_at: datetime = Field(default_factory=utc_now)
    resolved_at: datetime | None = None


class WithdrawalRecord(BasePolyModel):
    """Unified idempotent outbound withdrawal record."""

    id: str
    action_request_id: str | None = None
    mode: TradingMode
    token_symbol: str
    token_address: str
    amount_usd: float
    amount_raw: str
    destination_address: str
    checks: dict[str, Any] = Field(default_factory=dict)
    status: WithdrawalStatus = WithdrawalStatus.PENDING
    nonce: int | None = None
    tx_hash: str | None = None
    actor: str
    error: str | None = None
    expires_at: datetime
    created_at: datetime = Field(default_factory=utc_now)
    confirmed_at: datetime | None = None
    completed_at: datetime | None = None


class WalletBalances(BasePolyModel, allow_inf_nan=False):
    """Polygon wallet balance snapshot tracking all 4 assets separately."""

    wallet_address: str
    signer_address: str | None = None
    wallet_type: WalletType = WalletType.EOA
    pusd: float = 0.0
    usdce: float = 0.0
    usdc_native: float = 0.0
    pol: float = 0.0
    updated_at: datetime = Field(default_factory=utc_now)
    eligibility_verified: bool = False

    @property
    def is_proxy(self) -> bool:
        if self.wallet_type != WalletType.EOA:
            return True
        return bool(
            self.signer_address and self.signer_address.lower() != self.wallet_address.lower()
        )

    @property
    def total_stablecoins_usd(self) -> float:
        return float(
            Decimal(str(self.pusd)) + Decimal(str(self.usdce)) + Decimal(str(self.usdc_native))
        )


class EngineStatus(BasePolyModel):
    """Runtime supervisor engine state & loop heartbeat telemetry."""

    mode: TradingMode = TradingMode.PAPER
    state: EngineStateName = EngineStateName.RUNNING
    reason: str = ""
    resumes_at: datetime | None = None
    next_scan_at: datetime | None = None
    loop_heartbeats: dict[str, float] = Field(default_factory=dict)


class ComponentHealth(BasePolyModel):
    """Single subsystem health check entry."""

    name: str
    ok: bool
    status: str = "ok"
    detail: str = ""
    checked_at: datetime = Field(default_factory=utc_now)
    metadata: dict[str, Any] = Field(default_factory=dict)


class DoctorReport(BasePolyModel):
    """Aggregated health report shared by CLI doctor and web API."""

    ok: bool
    mode: TradingMode = TradingMode.PAPER
    components: list[ComponentHealth] = Field(default_factory=list)
    warnings: list[str] = Field(default_factory=list)
    checked_at: datetime = Field(default_factory=utc_now)
