"""Label decisions independently of trading, positions and redemption."""

import json
from collections import defaultdict
from collections.abc import Sequence
from datetime import UTC, datetime
from decimal import Decimal
from itertools import batched

import httpx
from polymarket import AsyncPublicClient, RequestRejectedError, TokenReference

from polybot.db import Database
from polybot.models import MarketCandidate, utc_now
from polybot.polymarket.book import condition_key, decimal

RESOLUTIONS = "https://data-api.polymarket.com/v2/resolutions"
PROVISIONAL = {"proposed", "challenged", "disputed", "reproposed", "arbitration"}


async def apply_uma_states(db: Database, markets: Sequence[MarketCandidate]) -> None:
    """A V2 market can remain active in Gamma while its oracle is under dispute."""
    candidates = {f"uma:{condition_key(m.condition_id)}": m for m in markets}
    for keys in batched(candidates, 100):
        rows = await db.conn.execute_fetchall(
            f"""SELECT key,json_extract(value_json,'$.state') FROM runtime_settings
                WHERE key IN ({",".join("?" for _ in keys)})""",
            keys,
        )
        for key, state in rows:
            if isinstance(state, str) and state.lower() in PROVISIONAL:
                candidates[key].uma_state = state.lower()
                candidates[key].accepting_orders = False


async def get_raw_resolutions(
    http: httpx.AsyncClient, condition_ids: Sequence[str]
) -> dict[str, dict]:
    """SDK 0.24's Resolution parser silently discards the nested UMA round."""
    keys = dict.fromkeys(condition_key(cid) for cid in condition_ids)
    rows = {}
    for batch in batched(keys, 20):
        response = await http.get(
            RESOLUTIONS, params={"condition": ",".join(batch)}, timeout=10, follow_redirects=False
        )
        response.raise_for_status()
        payload = response.json()
        data = payload.get("data") if isinstance(payload, dict) else payload
        if not isinstance(data, list):
            raise ValueError("Invalid resolution response")
        ambiguous = set()
        for row in data:
            if not isinstance(row, dict) or not isinstance(row.get("condition_id"), str):
                continue
            try:
                key = condition_key(row["condition_id"])
            except ValueError:
                continue
            if key in rows and rows[key] != row:
                ambiguous.add(key)
            if key in batch:
                rows[key] = row
        for key in ambiguous:
            rows.pop(key)
    return rows


def _payout(row: dict, refs: list[TokenReference]) -> Decimal | None:
    if row.get("status") != "resolved" or row.get("extended_review"):
        return None
    labels = {(r.outcome or "").casefold(): r for r in refs}
    if len(refs) != 2 or labels.keys() != {"yes", "no"}:
        return None
    yes, no = labels["yes"], labels["no"]
    if (
        {yes.outcome_index, no.outcome_index} != {0, 1}
        or yes.asset_id == no.asset_id
        or yes.module != no.module
        or not yes.resolved
        or not no.resolved
        or yes.opposite_asset_id not in (None, no.asset_id)
        or no.opposite_asset_id not in (None, yes.asset_id)
    ):
        return None
    vector = row.get("payouts")
    if vector is not None:
        if not isinstance(vector, list) or len(vector) != 2:
            return None
        values = [decimal(v) for v in vector]
        if sum(values) != 1_000_000 or any(v < 0 or v != int(v) for v in values):
            return None
        payouts = [v / 1_000_000 for v in values]
        if any(
            r.final_price is not None and r.final_price != payouts[r.outcome_index] for r in refs
        ):
            return None
        return payouts[yes.outcome_index]
    # Legacy terminal rows can omit the vector. Never substitute a proposal price.
    if all(r.final_price is not None for r in refs) and (
        yes.final_price + no.final_price == 1 and 0 <= yes.final_price <= 1
    ):
        return yes.final_price
    return None


def _resolved_at(value) -> datetime | None:
    if value is None:
        return None
    if isinstance(value, str) and not value.isdecimal():
        stamp = datetime.fromisoformat(value)
        if stamp.tzinfo is None:
            raise ValueError("Ambiguous resolution time")
        return stamp
    seconds = int(value)
    return datetime.fromtimestamp(seconds / 1000 if seconds >= 10**12 else seconds, UTC)


async def label_decisions(
    db: Database, client: AsyncPublicClient, *, http: httpx.AsyncClient | None = None
) -> int:
    """Poll all unresolved markets across modes, including skipped and legacy decisions."""
    if http is None:
        async with httpx.AsyncClient() as session:
            return await label_decisions(db, client, http=session)
    pending = await db.conn.execute_fetchall(
        """SELECT DISTINCT market_id,condition_id FROM ai_decisions
           WHERE resolved_yes IS NULL AND resolved_at IS NULL AND payout_ratio IS NULL"""
    )
    markets = defaultdict(set)
    for market_id, condition in pending:
        if not condition:
            try:
                raw = await client.get_market(id=market_id)
            except RequestRejectedError as exc:
                if exc.status == 404:
                    continue
                raise
            if raw.id != market_id or not raw.condition_id:
                continue
            condition = raw.condition_id
        try:
            key = condition_key(condition)
        except ValueError:
            continue
        markets[key].add((market_id, condition))
    count = 0
    for batch in batched(markets, 20):
        rows = await get_raw_resolutions(http, batch)
        # Retain the full oracle round independently of the immutable forecast trace.
        rounds = [
            (f"uma:{key}", json.dumps(row["uma"], sort_keys=True), utc_now().isoformat())
            for key, row in rows.items()
            if isinstance(row.get("uma"), dict)
        ]
        if rounds:
            async with db.write_tx() as conn:
                await conn.executemany(
                    """INSERT INTO runtime_settings VALUES (?,?,?)
                       ON CONFLICT(key) DO UPDATE SET value_json=excluded.value_json,
                         updated_at=excluded.updated_at WHERE value_json!=excluded.value_json""",
                    rounds,
                )
        references = defaultdict(list)
        terminal = (k for k, row in rows.items() if row.get("status") == "resolved")
        # Token lookup accepts only ten distinct conditions per request in SDK 0.24.
        for conditions in batched(terminal, 10):
            for ref in await client.get_token_references(condition_ids=conditions):
                for key in {
                    condition_key(i) for i in (ref.condition_id, ref.structural_condition_id) if i
                }:
                    if key in conditions:
                        references[key].append(ref)
        for key, row in rows.items():
            uma = row.get("uma") or {}
            if not isinstance(uma, dict) or not isinstance(row.get("status"), str):
                continue
            state = uma.get("state") or row["status"]
            if not isinstance(state, str):
                continue
            state = state.lower()
            if row.get("status") in PROVISIONAL:
                state = row["status"]
            try:
                payout = _payout(row, references[key]) if state in ("resolved", "settled") else None
                stamp = _resolved_at(row.get("resolved_at")) if payout is not None else None
            except (ValueError, TypeError, OverflowError):
                continue
            for market_id, condition in markets[key]:
                if payout is not None:
                    count += await db.update_decision_resolution(
                        market_id=market_id,
                        condition_id=condition,
                        resolved_yes=int(payout) if payout in (0, 1) else None,
                        payout_ratio=float(payout),
                        uma_state=state,
                        resolved_at=stamp,
                    )
                elif state:
                    async with db.write_tx() as conn:
                        await conn.execute(
                            """UPDATE ai_decisions SET uma_state=?
                               WHERE market_id=? AND condition_id IN (?, '') AND resolved_at IS NULL
                                 AND resolved_yes IS NULL AND payout_ratio IS NULL AND uma_state!=?""",
                            (state, market_id, condition, state),
                        )
    return count
