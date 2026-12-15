"""Quant strategy, arbitrage, exits, diagnostics, and 24/7 BotEngine package."""

from polybot.strategy.arbitrage import quote_binary_arbitrage
from polybot.strategy.engine import (
    BotEngine,
    CancelAllResult,
    MergeResult,
    OrderExecutionResult,
    RedeemResult,
    ScanAlreadyRunningError,
    SliceNotifierProtocol,
    TradingAdapterProtocol,
    WithdrawalExecutionResult,
)
from polybot.strategy.exits import ExitSignal, evaluate_position_exit, find_stale_resting_orders
from polybot.strategy.filters import (
    FilterResult,
    TriggerGateResult,
    evaluate_market_filters,
    evaluate_pre_llm_trigger_gate,
)
from polybot.strategy.health import HealthDiagnostics
from polybot.strategy.quant import (
    DirectionalEvaluation,
    apply_log_odds_shrinkage,
    build_decision_trace,
    compute_brier_scores,
    compute_fractional_kelly_stake,
    evaluate_directional_trade,
    is_daily_loss_breached,
    next_utc_midnight,
)

__all__ = [
    "BotEngine",
    "CancelAllResult",
    "DirectionalEvaluation",
    "ExitSignal",
    "FilterResult",
    "HealthDiagnostics",
    "MergeResult",
    "OrderExecutionResult",
    "RedeemResult",
    "ScanAlreadyRunningError",
    "SliceNotifierProtocol",
    "TradingAdapterProtocol",
    "TriggerGateResult",
    "WithdrawalExecutionResult",
    "apply_log_odds_shrinkage",
    "build_decision_trace",
    "compute_brier_scores",
    "compute_fractional_kelly_stake",
    "evaluate_directional_trade",
    "evaluate_market_filters",
    "evaluate_position_exit",
    "evaluate_pre_llm_trigger_gate",
    "find_stale_resting_orders",
    "is_daily_loss_breached",
    "next_utc_midnight",
    "quote_binary_arbitrage",
]
