"""Current market-wide reward budgets and authenticated order diagnostics."""

from collections.abc import Sequence
from decimal import Decimal

from polymarket import AsyncPublicClient, AsyncSecureClient
from polymarket._internal.environment import PRODUCTION_CONFIG

from polybot.models import MarketCandidate, utc_now
from polybot.polymarket.book import condition_key, decimal


def daily_rate(configs, condition_id: str) -> Decimal:
    """Sum active pUSD allocations, never treat them as earned income."""
    now = utc_now()
    total = Decimal(0)
    for config in configs or ():
        if config.asset_address.lower() != PRODUCTION_CONFIG.collateral_token.lower():
            continue
        if hasattr(config, "rewards_daily_rate"):  # Gamma uses dates, CLOB uses timestamps.
            if condition_key(config.condition_id) != condition_key(condition_id):
                continue
            at, rate = now.date(), config.rewards_daily_rate
        else:
            at, rate = now, config.rate_per_day
        if config.start_date <= at and (config.end_date is None or at < config.end_date):
            total += max(Decimal(0), decimal(rate))
    return total


async def refresh_rewards(client: AsyncPublicClient, markets: Sequence[MarketCandidate]) -> None:
    """A positive Gamma cutoff alone is not evidence of a funded program."""
    if not markets:
        return
    wanted = {condition_key(m.condition_id): m for m in markets}
    if len(wanted) == 1 or not hasattr(client, "list_current_rewards"):
        pages = (client.list_market_rewards(condition_id=key) for key in wanted)
    else:
        pages = (client.list_current_rewards(),)
    programs = {}
    for paginator in pages:
        async for page in paginator:
            if page.limit_reached:
                raise RuntimeError("Incomplete reward programs")
            for row in page.items:
                key = condition_key(row.condition_id)
                if key in wanted:
                    programs[key] = row
            if programs.keys() >= wanted.keys():
                break
    for key, market in wanted.items():
        program = programs.get(key)
        market.rewards_daily_rate_usd = 0.0
        if program:
            market.rewards_daily_rate_usd = float(daily_rate(program.rewards_config, key))
            if program.rewards_min_size is not None:
                market.rewards_min_size = float(program.rewards_min_size)
            if program.rewards_max_spread is not None:
                market.rewards_max_spread_cents = program.rewards_max_spread


async def order_scoring(client: AsyncSecureClient, order_ids: Sequence[str]) -> dict[str, bool]:
    ids = list(dict.fromkeys(order_ids))
    if not ids:
        return {}
    if len(ids) == 1:
        scores = {ids[0]: await client.get_order_scoring(order_id=ids[0])}
    else:
        scores = await client.get_orders_scoring(order_ids=ids)
    if scores.keys() != set(ids) or any(type(score) is not bool for score in scores.values()):
        raise ValueError("Incomplete or invalid maker scoring response")
    return scores
