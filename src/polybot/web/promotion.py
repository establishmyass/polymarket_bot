"""Read-only statistical replay for callers without a connected trading account."""

from datetime import datetime

from polybot.config import Settings
from polybot.db import Database
from polybot.models import PromotionGateReport
from polybot.strategy.promotion import evaluate_promotion_gate


async def evaluate_gate(db: Database, settings: Settings, *, now: datetime | None = None) -> PromotionGateReport:
    return await evaluate_promotion_gate(
        db, settings, require_account_readiness=False, persist=False, now=now,
    )
