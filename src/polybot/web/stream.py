"""Live dashboard data: the SSE ``Hub`` and the ``Board`` that reads each slice.

The page's data is split into twelve named slices. The first message on a connection
carries every slice, later ones only the slices that changed, and every message carries
``clock``. Each slice replaces the old one whole, so the page never merges anything.

Contract for the trading side (Stage 3), so the views below can explain it:

- ``scan_runs.steps_json`` counts use the keys in ``FUNNEL``; ``skips_json`` maps a skip
  code to a count. Unknown keys are shown with their underscores turned into spaces.
- ``ai_decisions.trace_json`` follows UI-SPEC: ``side``, ``book{bid,ask}``,
  ``prob{raw,used,confidence}``, ``costs{fee,slippage}``, ``kelly{...}``, ``checks[...]``,
  ``model{...}`` and ``min_edge``. ``book`` and ``prob`` are for ``side``, the outcome the
  bot would buy. ``rationale_json`` may carry ``verdict``, ``why_bullets``, ``key_risks``
  and ``invalidation_triggers``.
- v0.3 decisions add ``trace.llm_action`` (the forecaster's own action before any engine
  check) and, when ``market_rule_versions`` has no row for the decision's ``rules_hash``,
  ``trace.rules`` (a ``CompiledMarketRules``). Probabilities in the ``p_*`` columns and in
  ``ensemble_json`` are for YES; the inspector turns them to the side bought.
- Open orders have a status in ``OPEN_ORDER_STATUSES``.
"""

from __future__ import annotations

import json
import logging
import time
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any

from polybot.notify.sse import DATA_SLICE_NAMES, SliceReader
from polybot.notify.sse import Hub as Hub
from polybot.polymarket.execution import CANCELLABLE
from polybot.web.account import SPONSORED, signer_address, wallet_type

if TYPE_CHECKING:
    from polybot.web.api import Runtime

log = logging.getLogger(__name__)

SLICES = DATA_SLICE_NAMES  # plus "clock", which the Hub adds to every message
PING_SECONDS = 15.0  # FastAPI's own keep-alive is a comment that page code never sees
OPEN_ORDER_STATUSES = CANCELLABLE
DECISION_SQL = """
    SELECT d.*,
           EXISTS(SELECT 1 FROM orders o WHERE o.mode=d.mode AND o.decision_id=d.id
                  AND o.side='BUY' AND o.filled_size > 0) AS traded,
           (SELECT o.status FROM orders o WHERE o.mode=d.mode AND o.decision_id=d.id
            ORDER BY o.created_at DESC LIMIT 1) AS order_status
    FROM ai_decisions d
"""
FUNNEL = (
    ("open", "Open markets"),
    ("passed_filters", "Passed your filters"),
    ("researched", "Researched by AI"),
    ("edge", "Edge after costs"),
    ("traded", "Traded"),
)
SKIP_WORDS = {
    "low_liquidity": "Too little liquidity",
    "low_volume": "Too little trading in the last day",
    "wide_spread": "Spread too wide",
    "extreme_price": "Price too close to 0 or 100",
    "too_soon": "Ends too soon",
    "too_far": "Ends too far away",
    "no_fee_schedule": "No fee schedule",
    "blocked": "You blocked this market",
    "market_blocked": "You blocked this market",
    "placeholder": "Placeholder outcome",
    "no_trigger": "No new news or price move since the last look",
    "llm_budget": "Today's AI budget is used up",
    "llm_calls": "Today's AI call limit is used up",
    "low_confidence": "The AI was not confident enough",
    "edge_below_min": "Edge after costs is too small",
    "exposure_cap": "It would pass an exposure limit",
    "daily_loss": "Daily loss limit reached",
    "llm_evaluated": "Evaluated by AI",
    "had_edge": "Edge after costs",
}


def words(code: str) -> str:
    return SKIP_WORDS.get(code, code.replace("_", " ").capitalize())


def ts(value: str | None) -> float | None:
    """ISO text from SQLite as epoch seconds for the page."""
    if not value:
        return None
    try:
        dt = datetime.fromisoformat(value)
    except ValueError:
        return None
    return (dt if dt.tzinfo else dt.replace(tzinfo=UTC)).timestamp()


def loads(text: str | None, default: Any) -> Any:
    try:
        return json.loads(text) if text else default
    except ValueError:
        return default


def iso_now(**delta: float) -> str:
    return (datetime.now(UTC) + timedelta(**delta)).isoformat()


def _pts(x: float) -> str:
    return f"{'−' if x < 0 else ''}{abs(x) * 100:.1f}"


def decision_summary(row: dict[str, Any]) -> dict[str, Any]:
    """One AI decision with the figures saved at decision time, for the side it would buy."""
    trace = loads(row.get("trace_json"), {})
    rationale = loads(row.get("rationale_json"), {})
    side = str(trace.get("side") or "YES").upper()

    def own(p_yes: float | None) -> float | None:
        return None if p_yes is None else (1 - p_yes if side == "NO" else p_yes)

    book, prob, costs = trace.get("book") or {}, trace.get("prob") or {}, trace.get("costs") or {}
    bid, ask = book.get("bid"), book.get("ask")
    traded = bool(row["traded"])
    status = row["order_status"]
    action = "Skipped"
    if traded:
        action = f"Bought {side}"
    elif status in ("open", "resting"):
        action = f"Resting {side}"
    elif status:
        action = f"Order {words(status).lower()}"
    elif row["recommended_action"] != "SKIP" and not row["skip_code"]:
        action = "No fill"
    min_edge = trace.get("min_edge")
    if min_edge is None:
        edge_chk = next(
            (c for c in (trace.get("checks") or []) if c.get("id") == "horizon_adjusted_edge"),
            None,
        )
        if edge_chk is not None:
            min_edge = edge_chk.get("limit")
    why = rationale.get("verdict") if isinstance(rationale, dict) else None
    abstain = row.get("abstain_code") or ""
    if not why:
        failed = next((c for c in trace.get("checks") or [] if not c.get("ok", True)), None)
        code = row["skip_code"]
        if failed and failed.get("text") and not traded:
            why = failed["text"]
        elif abstain and not traded:
            why = f"The AI panel abstained: {words(abstain).lower()}."
        elif code and code != "edge_below_min":  # name the real reason, not the edge
            why = f"{words(code)}."
        elif row["net_edge"] is not None and min_edge is not None:
            why = f"Edge after costs is {_pts(row['net_edge'])} pts; you require {_pts(min_edge)}."
        elif code:
            why = f"{words(code)}."
    return {
        "id": row["id"],
        "q": row["question"],
        "at": ts(row["created_at"]),
        "action": action,
        "why": why or "",
        "traded": traded,
        "skip_code": row["skip_code"],
        "side": side,
        "bid": bid,
        "ask": ask,
        "mid": (bid + ask) / 2 if bid is not None and ask is not None else own(row["market_price_yes"]),
        "ai": prob.get("used", own(row["calibrated_ai_prob_yes"])),
        "raw": prob.get("raw", own(row["raw_ai_prob_yes"])),
        "fee": costs.get("fee"),
        "slip": costs.get("slippage"),
        "min": min_edge,
        "edge": row["net_edge"],
        "stake": row["kelly_stake_usd"],
        "abstain": abstain,
    }


def withdrawal_view(row: dict[str, Any]) -> dict[str, Any]:
    amount = float(row["amount_usd"])
    return {
        "id": row["id"],
        "mode": row["mode"],
        "to": row["destination_address"],
        "amount": f"{amount:.2f}" if round(amount, 2) == amount else f"{amount:.6f}".rstrip("0"),
        "token": row["token_symbol"],
        "status": row["status"],
        "checks": loads(row["checks_json"], {}).get("items", []),
        "expires_at": ts(row["expires_at"]),
        "created": ts(row["created_at"]),
        "tx": row["tx_hash"],
        "error": row["error"],
        "action_id": row["action_request_id"],
    }


class Board:
    """Reads every slice for the current mode from SQLite, plus the attached trader if any."""

    def __init__(self, rt: Runtime) -> None:
        self.rt = rt

    def readers(self) -> dict[str, SliceReader]:
        return {name: getattr(self, name) for name in SLICES}

    async def _value(self) -> tuple[dict[str, Any], list[dict[str, Any]], float]:
        rt = self.rt
        acc = await rt.db.get_account(rt.mode)
        open_rows = await rt.db.list_positions(rt.mode, status="open")
        held = sum(p["shares"] * p["current_bid"] for p in open_rows)
        return acc, open_rows, acc["cash_usd"] + held

    async def engine(self) -> dict[str, Any]:
        rt, s = self.rt, self.rt.settings
        st = await rt.db.get_engine_state()
        tele = await rt.trader.telemetry() if rt.trader else {}
        beats = tele.get("heartbeats") or {}
        loops = [
            {"id": "scan", "label": "Market scan", "every": s.scan_interval_seconds},
            {"id": "guardian", "label": "Exit checks", "every": s.guardian_interval_seconds},
            {"id": "wallet", "label": "Wallet sync", "every": s.wallet_sync_interval_seconds},
        ]
        for loop in loops:
            loop["ok_at"] = beats.get(loop["id"])
        marks = ",".join("?" * len(OPEN_ORDER_STATUSES))
        count = (await rt.rows(
            f"SELECT COUNT(*) AS n FROM orders WHERE mode = ? AND status IN ({marks})",
            rt.mode, *OPEN_ORDER_STATUSES,
        ))[0]["n"]
        return {
            "mode": rt.mode,
            "env_mode": rt.env_mode,
            "ai_configured": s.ai_configured(),
            "state": st["state"],
            "reason": st["reason"],
            "resumes_at": ts(st["resumes_at"]),
            "next_scan_at": tele.get("next_scan_at"),
            "scan_running": bool(tele.get("scan_running")),
            "attached": rt.trader is not None,
            "loops": loops,
            "open_orders": count,
        }

    async def account(self) -> dict[str, Any]:
        rt = self.rt
        acc, open_rows, equity = await self._value()
        closed = [p for p in await rt.db.list_positions(rt.mode) if p["status"] != "open"]
        invested = acc["initial_balance_usd"] + acc["net_flows_usd"]
        today = await self.rt.rows(
            "SELECT daily_pnl_usd FROM equity_snapshots WHERE mode = ? AND created_at >= ? "
            "ORDER BY id DESC LIMIT 1",
            rt.mode, datetime.now(UTC).strftime("%Y-%m-%dT00:00:00"),
        )
        return {
            "mode": rt.mode,
            "equity": equity,
            "cash": acc["cash_usd"],
            "positions": equity - acc["cash_usd"],
            "invested": invested,
            "profit": equity - invested,
            "today": today[0]["daily_pnl_usd"] if today else 0.0,
            "daily_limit": rt.settings.daily_loss_limit(equity),
            "wins": sum(1 for p in closed if p["realized_pnl_usd"] > 0),
            "closed": len(closed),
            "withdrawn": acc["total_withdrawn_usd"],
        }

    async def inbox(self) -> list[dict[str, Any]]:
        now = time.time()
        items = []
        for r in await self.rt.db.list_open_action_requests(self.rt.mode):
            if r["status"] == "snoozed" and (ts(r["snooze_until"]) or 0) > now:
                continue
            if r["expires_at"] and (ts(r["expires_at"]) or 0) <= now:
                continue
            payload = loads(r["payload_json"], {})
            items.append({
                "id": r["id"],
                "kind": r["kind"],
                "title": r["title"],
                "body": payload.get("body") or payload.get("message") or "",
                "amount": r["amount_usd"],
                "created": ts(r["created_at"]),
                "expires": ts(r["expires_at"]),
            })
        return items

    async def positions(self) -> list[dict[str, Any]]:
        def one(r: dict[str, Any]) -> dict[str, Any]:
            return {
                "id": r["id"], "ids": [r["id"]], "kind": "single", "q": r["question"],
                "event": r["event_title"], "side": r["outcome"], "shares": r["shares"],
                "entry": r["avg_entry_price"], "bid": r["current_bid"], "marked_at": ts(r["marked_at"]),
                "stop": r["stop_loss_price"], "take": r["take_profit_price"], "ends": ts(r["end_date"]),
                "resolution": r["resolution_status"], "cost": r["cost_basis_usd"],
                "decision_id": r["decision_id"],
            }

        out, pairs = [], {}
        for r in await self.rt.db.list_positions(self.rt.mode, status="open"):
            if r["pair_id"] and r["strategy"] == "arb":
                pairs.setdefault(r["pair_id"], []).append(r)
            else:
                out.append(one(r))
        for pair_id, legs in pairs.items():
            if len(legs) != 2 or {leg["outcome"] for leg in legs} != {"YES", "NO"}:
                out.extend(one(leg) for leg in legs)  # an unmatched leg is an ordinary position
                continue
            row = one(legs[0]) | {
                "id": pair_id, "ids": [leg["id"] for leg in legs], "kind": "pair", "side": "PAIR",
                "shares": min(leg["shares"] for leg in legs),
                "entry": sum(leg["avg_entry_price"] for leg in legs),
                "bid": sum(leg["current_bid"] for leg in legs),
                "marked_at": min(ts(leg["marked_at"]) or 0 for leg in legs),
                "cost": sum(leg["cost_basis_usd"] for leg in legs),
                "stop": None, "take": None,
            }
            out.append(row)
        return out

    async def orders(self) -> list[dict[str, Any]]:
        marks = ",".join("?" * len(OPEN_ORDER_STATUSES))
        rows = await self.rt.rows(
            "SELECT o.*, COALESCE(p.question, d.question, o.market_id) AS question FROM orders o "
            "LEFT JOIN positions p ON p.id = o.position_id AND p.mode = o.mode "
            "LEFT JOIN ai_decisions d ON d.id = o.decision_id AND d.mode = o.mode "
            f"WHERE o.mode = ? AND o.status IN ({marks}) ORDER BY o.created_at DESC LIMIT 100",
            self.rt.mode, *OPEN_ORDER_STATUSES,
        )
        return [{
            "id": r["id"], "q": r["question"], "side": f"{r['side']} {r['outcome']}",
            "price": r["price"], "size": r["requested_size"], "filled": r["filled_size"],
            "status": r["status"], "expires": ts(r["expires_at"]), "created": ts(r["created_at"]),
        } for r in rows]

    async def exposure(self) -> dict[str, Any]:
        s = self.rt.settings
        _, _, equity = await self._value()
        open_rows = await self.rt.db.exposure_rows(self.rt.mode)
        events: dict[str, float] = {}
        for p in open_rows:
            name = p["event_title"] or p["event_id"] or p["question"]
            events[name] = events.get(name, 0.0) + p["cost_basis_usd"]
        return {
            "total": sum(p["cost_basis_usd"] for p in open_rows),
            "cap": equity * s.max_total_exposure_pct,
            "event_cap": s.max_event_exposure_usd,
            "events": [
                {"name": k, "usd": v}
                for k, v in sorted(events.items(), key=lambda kv: -kv[1])[:8]
            ],
        }

    async def scan(self) -> dict[str, Any] | None:
        row = await self.rt.db.get_latest_scan_run(self.rt.mode)
        if row is None:
            return None
        steps, skips = loads(row["steps_json"], {}), loads(row["skips_json"], {})
        known = dict(FUNNEL)
        ordered = [[label, int(steps[k])] for k, label in FUNNEL if k in steps]
        ordered += [[words(k), int(v)] for k, v in steps.items() if k not in known]
        top = sorted(((words(k), int(v)) for k, v in skips.items()), key=lambda kv: -kv[1])[:5]
        return {
            "at": ts(row["finished_at"] or row["started_at"]),
            "running": row["finished_at"] is None,
            "error": row["error"],
            "steps": ordered,
            "skips": [list(kv) for kv in top],
        }

    async def decisions(self) -> list[dict[str, Any]]:
        rows = await self.rt.rows(DECISION_SQL + " WHERE d.mode=? ORDER BY d.id DESC LIMIT 20", self.rt.mode)
        return [decision_summary(r) for r in rows]

    async def wallet(self) -> dict[str, Any]:
        rt, s = self.rt, self.rt.settings
        live = await rt.trader.wallet() if rt.trader else None
        if live is not None:
            balances = {k: live.get(k) for k in ("pusd", "usdce", "usdc", "pol")}
        elif rt.mode in ("paper", "shadow"):
            balances = {"pusd": (await rt.db.get_account(rt.mode))["cash_usd"], "usdce": 0.0, "usdc": 0.0, "pol": None}
        else:
            balances = None
        kind = (live or {}).get("wallet_type") or (wallet_type(s) or s.polymarket_wallet_type).value
        return {
            "mode": rt.mode,
            "address": await rt.deposit_address(live),
            "wallet_type": kind,
            "gas_sponsored": kind in SPONSORED,
            "connection_mode": s.connection_mode.value,
            "signer": signer_address(s) or None,  # public address only, shown so it is never funded
            "withdraw_blocked": await rt.withdraw_refusal(),
            "connected": live is not None,
            "balances": balances,
            "updated_at": (live or {}).get("updated_at"),
            "min_pol": s.min_pol_gas,
            "default_to": s.default_withdraw_address or None,
            "has_wallet": bool(s.polymarket_private_key or s.keystore_path.exists()),
            "withdrawals": [withdrawal_view(r) for r in await rt.db.list_withdrawals(rt.mode, limit=20)],
        }

    async def health(self) -> dict[str, Any]:
        rt, s = self.rt, self.rt.settings
        checks = await rt.trader.health() if rt.trader else rt.builtin_checks()
        spend, calls = await rt.db.get_daily_llm_spend_and_calls(rt.mode)
        tokens = (await self.rt.rows(
            "SELECT COALESCE(SUM(prompt_tokens), 0) AS t_in, COALESCE(SUM(completion_tokens), 0) AS t_out "
            "FROM ai_decisions WHERE mode = ? AND created_at >= ?",
            rt.mode, datetime.now(UTC).strftime("%Y-%m-%dT00:00:00"),
        ))[0]
        scored = await self.rt.rows(
            "SELECT calibrated_ai_prob_yes AS ai, market_price_yes AS mkt, resolved_yes AS won "
            "FROM ai_decisions WHERE mode = 'paper' AND resolved_yes IS NOT NULL "
            "AND calibrated_ai_prob_yes IS NOT NULL",
        )
        paper = [p for p in await rt.db.list_positions("paper") if p["status"] != "open"]
        n = len(scored)
        return {
            "checks": checks,
            "ai": {
                "calls": calls, "max_calls": s.max_llm_calls_per_day,
                "spend": spend, "budget": s.max_daily_llm_budget_usd,
                "tokens_in": tokens["t_in"], "tokens_out": tokens["t_out"],
            },
            "golive": await rt.golive(),
            "record": {
                "closed": len(paper),
                "wins": sum(1 for p in paper if p["realized_pnl_usd"] > 0),
                "scored": n,
                "ai_brier": sum((r["ai"] - r["won"]) ** 2 for r in scored) / n if n else None,
                "market_brier": sum((r["mkt"] - r["won"]) ** 2 for r in scored) / n if n else None,
            },
        }

    async def log(self) -> list[dict[str, Any]]:
        return [log_view(r) for r in await self.rt.db.list_events(mode=self.rt.mode, limit=50)]


def log_view(r: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": r["id"], "at": ts(r["at"]), "level": r["level"].lower(), "source": r["source"],
        "actor": r["actor"], "message": r["message"],
    }
