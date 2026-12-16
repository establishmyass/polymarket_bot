"""Async SQLite persistence layer with WAL, strict pragmas, and atomic repositories."""

from __future__ import annotations

import asyncio
import json
import math
import sqlite3
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager, nullcontext
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import aiosqlite

from polybot.config import RedactingLogFilter
from polybot.models import (
    ActionRequestRecord,
    DecisionRecord,
    EngineStateName,
    EnsembleForecastSummary,
    OrderRecord,
    PositionRecord,
    TradingMode,
    WithdrawalRecord,
    WithdrawalStatus,
)


def _utc_iso(dt: datetime | str | None = None) -> str:
    if isinstance(dt, str):
        return dt
    val = datetime.now(UTC) if dt is None else dt
    if val.tzinfo is None:
        val = val.replace(tzinfo=UTC)
    return val.astimezone(UTC).isoformat()


def _enum_str(val: Any) -> str:
    return str(val.value) if hasattr(val, "value") else str(val)


def _json_dumps(obj: Any) -> str:
    return json.dumps(obj, separators=(",", ":"), sort_keys=True, default=str)


def _binary_label(resolved_yes: int | None, payout_ratio: float | None) -> int | None:
    """Only terminal zero or unit YES payouts can enter binary calibration."""
    if resolved_yes not in (None, 0, 1):
        raise ValueError("Expected a binary outcome")
    if payout_ratio is None:
        return resolved_yes
    if not 0 <= payout_ratio <= 1:
        raise ValueError("Invalid YES payout ratio")
    if payout_ratio not in (0, 1):
        return None
    if resolved_yes is not None and resolved_yes != payout_ratio:
        raise ValueError("Outcome disagrees with YES payout")
    return int(payout_ratio)


SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS accounts (
    mode TEXT PRIMARY KEY,
    cash_usd REAL NOT NULL,
    initial_balance_usd REAL NOT NULL,
    net_flows_usd REAL NOT NULL DEFAULT 0.0,
    profit_baseline_usd REAL NOT NULL,
    total_withdrawn_usd REAL NOT NULL DEFAULT 0.0,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS runtime_settings (
    key TEXT PRIMARY KEY,
    value_json TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS runtime_secrets (
    key TEXT PRIMARY KEY,
    envelope BLOB NOT NULL
);

CREATE TABLE IF NOT EXISTS account_profiles (
    account_id TEXT PRIMARY KEY,
    chain_id INTEGER NOT NULL DEFAULT 137,
    environment TEXT NOT NULL,
    connection_mode TEXT NOT NULL,
    wallet_type TEXT NOT NULL,
    holder_address TEXT NOT NULL COLLATE NOCASE,
    signer_address TEXT NOT NULL,
    owner_address TEXT NOT NULL,
    builder_code TEXT NOT NULL DEFAULT '',
    policy_hash TEXT NOT NULL DEFAULT '',
    updated_at TEXT NOT NULL,
    UNIQUE(chain_id, environment, holder_address)
);

CREATE TABLE IF NOT EXISTS session_grants (
    grant_id TEXT PRIMARY KEY,
    account_id TEXT NOT NULL REFERENCES account_profiles(account_id),
    signer_address TEXT NOT NULL,
    scopes_json TEXT NOT NULL,
    valid_until TEXT,
    verified_at TEXT,
    registry_active INTEGER NOT NULL DEFAULT 0,
    withdraw_capable INTEGER NOT NULL DEFAULT 0,
    evidence_hash TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS market_rule_versions (
    market_id TEXT NOT NULL,
    rules_hash TEXT NOT NULL,
    description TEXT NOT NULL,
    clarifications_json TEXT NOT NULL DEFAULT '[]',
    oracle_kind TEXT NOT NULL,
    dispute_hazard REAL NOT NULL CHECK(dispute_hazard BETWEEN 0 AND 1),
    observed_at TEXT NOT NULL,
    PRIMARY KEY (market_id, rules_hash)
);

CREATE TABLE IF NOT EXISTS order_markouts (
    order_id TEXT NOT NULL,
    market_id TEXT NOT NULL,
    fill_price REAL NOT NULL,
    mid_at_fill REAL,
    mid_10s REAL,
    mid_60s REAL,
    mid_300s REAL,
    markout_60s_bps REAL,
    is_scoring INTEGER,
    recorded_at TEXT NOT NULL,
    PRIMARY KEY (order_id, recorded_at)
);

CREATE TABLE IF NOT EXISTS promotion_gate_runs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    mode TEXT NOT NULL,
    evaluated_at TEXT NOT NULL,
    eligible_for_canary INTEGER NOT NULL,
    metrics_json TEXT NOT NULL,
    blocking_reasons_json TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS nav_checkpoints (
    mode TEXT NOT NULL,
    utc_date TEXT NOT NULL,
    opening_nav_usd REAL NOT NULL,
    peak_nav_usd REAL NOT NULL,
    net_external_flows_usd REAL NOT NULL,
    latest_nav_usd REAL NOT NULL,
    updated_at TEXT NOT NULL,
    ledger_nav_usd REAL NOT NULL,
    ledger_flows_usd REAL NOT NULL,
    PRIMARY KEY (mode, utc_date)
);

CREATE TABLE IF NOT EXISTS positions (
    id TEXT PRIMARY KEY,
    mode TEXT NOT NULL,
    market_id TEXT NOT NULL,
    condition_id TEXT NOT NULL,
    event_id TEXT NOT NULL DEFAULT '',
    event_title TEXT NOT NULL DEFAULT '',
    category TEXT NOT NULL DEFAULT '',
    market_slug TEXT NOT NULL,
    question TEXT NOT NULL,
    outcome TEXT NOT NULL,
    token_id TEXT NOT NULL,
    position_id_v2 TEXT,
    protocol_version TEXT NOT NULL DEFAULT 'v1',
    settlement_route TEXT NOT NULL DEFAULT 'v1_standard',
    strategy TEXT NOT NULL DEFAULT 'ai',
    pair_id TEXT,
    decision_id INTEGER,
    status TEXT NOT NULL,
    shares REAL NOT NULL,
    avg_entry_price REAL NOT NULL,
    current_bid REAL NOT NULL,
    cost_basis_usd REAL NOT NULL,
    fees_paid_usd REAL NOT NULL DEFAULT 0.0,
    entry_slippage_bps REAL NOT NULL DEFAULT 0.0,
    realized_pnl_usd REAL NOT NULL DEFAULT 0.0,
    take_profit_price REAL,
    stop_loss_price REAL,
    end_date TEXT,
    resolution_status TEXT,
    marked_at TEXT NOT NULL,
    opened_at TEXT NOT NULL,
    closed_at TEXT
);
CREATE INDEX IF NOT EXISTS idx_positions_mode_status ON positions (mode, status);
CREATE INDEX IF NOT EXISTS idx_positions_mode_event ON positions (mode, event_id);
CREATE INDEX IF NOT EXISTS idx_positions_mode_market ON positions (mode, market_id);

CREATE TABLE IF NOT EXISTS orders (
    id TEXT PRIMARY KEY,
    client_intent_id TEXT UNIQUE NOT NULL,
    pair_id TEXT,
    position_id TEXT,
    decision_id INTEGER,
    exchange_order_id TEXT,
    mode TEXT NOT NULL,
    market_id TEXT NOT NULL,
    condition_id TEXT NOT NULL DEFAULT '',
    token_id TEXT NOT NULL,
    protocol_version TEXT NOT NULL DEFAULT 'v1',
    settlement_route TEXT NOT NULL DEFAULT 'v1_standard',
    side TEXT NOT NULL,
    outcome TEXT NOT NULL,
    order_type TEXT NOT NULL DEFAULT 'LIMIT',
    post_only INTEGER NOT NULL DEFAULT 0,
    price REAL NOT NULL,
    requested_size REAL NOT NULL,
    filled_size REAL NOT NULL DEFAULT 0.0,
    fee_usd REAL NOT NULL DEFAULT 0.0,
    reserved_usd REAL NOT NULL DEFAULT 0.0,
    status TEXT NOT NULL,
    reason TEXT NOT NULL DEFAULT '',
    expires_at TEXT,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_orders_mode_status ON orders (mode, status);
CREATE INDEX IF NOT EXISTS idx_orders_exchange_id ON orders (exchange_order_id);
CREATE INDEX IF NOT EXISTS idx_orders_mode_decision ON orders (mode, decision_id);

CREATE TABLE IF NOT EXISTS ai_decisions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    mode TEXT NOT NULL,
    market_id TEXT NOT NULL,
    event_id TEXT NOT NULL DEFAULT '',
    question TEXT NOT NULL,
    market_price_yes REAL NOT NULL,
    raw_ai_prob_yes REAL,
    calibrated_ai_prob_yes REAL,
    confidence REAL,
    net_edge REAL,
    kelly_stake_usd REAL NOT NULL DEFAULT 0.0,
    recommended_action TEXT NOT NULL,
    skip_code TEXT,
    rationale_json TEXT NOT NULL,
    sources_json TEXT NOT NULL,
    trace_json TEXT NOT NULL,
    news_hash TEXT NOT NULL DEFAULT '',
    provider_name TEXT NOT NULL DEFAULT '',
    model_name TEXT NOT NULL DEFAULT '',
    prompt_tokens INTEGER NOT NULL DEFAULT 0,
    completion_tokens INTEGER NOT NULL DEFAULT 0,
    estimated_cost_usd REAL NOT NULL DEFAULT 0.0,
    resolved_yes INTEGER,
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_ai_decisions_mode_created ON ai_decisions (mode, created_at);
CREATE INDEX IF NOT EXISTS idx_ai_decisions_market ON ai_decisions (mode, market_id);

CREATE TABLE IF NOT EXISTS scan_runs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    mode TEXT NOT NULL,
    started_at TEXT NOT NULL,
    finished_at TEXT,
    steps_json TEXT NOT NULL DEFAULT '{}',
    skips_json TEXT NOT NULL DEFAULT '{}',
    error TEXT
);
CREATE INDEX IF NOT EXISTS idx_scan_runs_mode_id ON scan_runs (mode, id DESC);

CREATE TABLE IF NOT EXISTS action_requests (
    id TEXT PRIMARY KEY,
    mode TEXT NOT NULL,
    kind TEXT NOT NULL,
    title TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    amount_usd REAL,
    checks_json TEXT NOT NULL DEFAULT '{}',
    status TEXT NOT NULL,
    snooze_until TEXT,
    expires_at TEXT,
    decided_by TEXT,
    decided_at TEXT,
    error TEXT,
    created_at TEXT NOT NULL,
    resolved_at TEXT
);
CREATE INDEX IF NOT EXISTS idx_action_requests_mode_status ON action_requests (mode, status);

CREATE TABLE IF NOT EXISTS withdrawals (
    id TEXT PRIMARY KEY,
    action_request_id TEXT,
    mode TEXT NOT NULL,
    token_symbol TEXT NOT NULL,
    token_address TEXT NOT NULL,
    amount_usd REAL NOT NULL,
    amount_raw TEXT NOT NULL,
    destination_address TEXT NOT NULL,
    checks_json TEXT NOT NULL,
    status TEXT NOT NULL,
    nonce INTEGER,
    tx_hash TEXT,
    actor TEXT NOT NULL,
    error TEXT,
    expires_at TEXT NOT NULL,
    created_at TEXT NOT NULL,
    confirmed_at TEXT,
    completed_at TEXT
);
CREATE INDEX IF NOT EXISTS idx_withdrawals_mode_status ON withdrawals (mode, status);

CREATE TABLE IF NOT EXISTS chain_tx_journal (
    id TEXT PRIMARY KEY,
    mode TEXT NOT NULL,
    kind TEXT NOT NULL,
    chain_id INTEGER NOT NULL DEFAULT 137,
    signer_address TEXT NOT NULL,
    nonce INTEGER,
    tx_hash TEXT,
    raw_signed_hex TEXT,
    status TEXT NOT NULL,
    metadata_json TEXT NOT NULL DEFAULT '{}',
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(chain_id, signer_address, nonce)
);

CREATE TABLE IF NOT EXISTS equity_snapshots (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    mode TEXT NOT NULL,
    cash_usd REAL NOT NULL,
    positions_usd REAL NOT NULL,
    total_equity_usd REAL NOT NULL,
    net_flows_usd REAL NOT NULL DEFAULT 0.0,
    unrealized_pnl_usd REAL NOT NULL,
    realized_pnl_usd REAL NOT NULL,
    daily_pnl_usd REAL NOT NULL DEFAULT 0.0,
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_equity_snapshots_mode_created ON equity_snapshots (mode, created_at);

CREATE TABLE IF NOT EXISTS market_blocks (
    market_id TEXT NOT NULL,
    mode TEXT NOT NULL,
    blocked_until TEXT NOT NULL,
    reason TEXT NOT NULL,
    created_at TEXT NOT NULL,
    PRIMARY KEY (market_id, mode)
);

CREATE TABLE IF NOT EXISTS event_log (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    mode TEXT,
    at TEXT NOT NULL,
    level TEXT NOT NULL,
    source TEXT NOT NULL,
    actor TEXT NOT NULL DEFAULT 'system',
    message TEXT NOT NULL,
    data_json TEXT NOT NULL DEFAULT '{}'
);
CREATE INDEX IF NOT EXISTS idx_event_log_at ON event_log (at);

CREATE TABLE IF NOT EXISTS processed_telegram_updates (
    update_id INTEGER PRIMARY KEY,
    processed_at TEXT NOT NULL
);
"""


_ADDITIVE_COLUMNS = {
    # Historical events have no trustworthy mode. Keep them outside mode-scoped views.
    "event_log": {"mode": "TEXT"},
    "positions": {"risk_factor": "TEXT NOT NULL DEFAULT 'uncategorized'"},
    "orders": {"risk_factor": "TEXT NOT NULL DEFAULT 'uncategorized'"},
    "ai_decisions": {
        "condition_id": "TEXT NOT NULL DEFAULT ''",
        "rules_hash": "TEXT NOT NULL DEFAULT ''",
        "p_extremized": "REAL",
        "p_blended": "REAL",
        "disagreement_std": "REAL",
        "abstain_code": "TEXT NOT NULL DEFAULT ''",
        "ensemble_json": "TEXT NOT NULL DEFAULT '{}'",
        "payout_ratio": "REAL CHECK(payout_ratio BETWEEN 0 AND 1)",
        "uma_state": "TEXT NOT NULL DEFAULT ''",
        "resolved_at": "TEXT",
    },
}


class Database:
    """Locked async SQLite repository for polybot."""

    def __init__(
        self,
        db_path: str | Path,
        *,
        paper_starting_balance_usd: float = 1000.0,
    ) -> None:
        self.db_path = Path(db_path)
        self.paper_starting_balance_usd = paper_starting_balance_usd
        self._conn: aiosqlite.Connection | None = None
        self.redactor = RedactingLogFilter()
        self._write_lock = asyncio.Lock()
        self._reader: aiosqlite.Connection | None = None
        self._writer: asyncio.Task | None = None

    @property
    def conn(self) -> aiosqlite.Connection:
        if self._conn is None:
            raise RuntimeError("Database is not connected; call await db.connect() first")
        if self._reader is not None and self._writer is not asyncio.current_task():
            return self._reader
        return self._conn

    async def __aenter__(self) -> Database:
        await self.connect()
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        await self.close()

    async def connect(self) -> None:
        """Open SQLite connection, apply durability pragmas, and initialize schema."""
        if self._conn is not None:
            return
        self.db_path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        self._conn = await aiosqlite.connect(str(self.db_path), isolation_level=None)
        try:
            if str(self.db_path) != ":memory:":
                self._reader = await aiosqlite.connect(str(self.db_path), isolation_level=None)
            for conn in (self._conn, self._reader):
                if conn is None:
                    continue
                conn.row_factory = aiosqlite.Row
                await conn.execute("PRAGMA busy_timeout=5000")
                await conn.execute("PRAGMA journal_mode=WAL")
                await conn.execute("PRAGMA synchronous=FULL")
                await conn.execute("PRAGMA foreign_keys=ON")
            if self._reader:
                await self._reader.execute("PRAGMA query_only=ON")
            await self._init_schema()
        except BaseException:
            await self.close()
            raise

    async def close(self) -> None:
        if self._reader is not None:
            await self._reader.close()
            self._reader = None
        if self._conn is not None:
            await self._conn.close()
            self._conn = None

    @asynccontextmanager
    async def write_tx(self) -> AsyncIterator[aiosqlite.Connection]:
        """Only the owning task sees uncommitted intents and engine-state transitions."""
        if self._writer is asyncio.current_task():
            raise RuntimeError("Nested SQLite write transaction")
        async with self._write_lock:
            self._writer = asyncio.current_task()
            try:
                conn = self.conn
                for attempt in range(5):
                    try:
                        await conn.execute("BEGIN IMMEDIATE")
                        break
                    except sqlite3.OperationalError as exc:
                        if "locked" not in str(exc).lower() or attempt == 4:
                            raise
                        await asyncio.sleep(0.05 * (attempt + 1))
                yield conn
                await conn.commit()
            except BaseException:
                # BEGIN may already be queued in aiosqlite even if its await was cancelled.
                if self._conn is not None:
                    await self._conn.rollback()
                raise
            finally:
                self._writer = None

    async def _init_schema(self) -> None:
        now = _utc_iso()
        async with self.write_tx() as conn:
            for stmt in SCHEMA_SQL.split(";"):
                sql = stmt.strip()
                if sql:
                    await conn.execute(sql)

            for table, additions in _ADDITIVE_COLUMNS.items():
                columns = await conn.execute_fetchall(f"PRAGMA table_info({table})")
                existing = {row["name"] for row in columns}
                for name, definition in additions.items():
                    if name not in existing:
                        await conn.execute(f"ALTER TABLE {table} ADD COLUMN {name} {definition}")
            await conn.execute("CREATE INDEX IF NOT EXISTS idx_events_mode_id ON event_log(mode,id)")
            await conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_decisions_unresolved ON ai_decisions(market_id,condition_id) "
                "WHERE resolved_yes IS NULL AND resolved_at IS NULL"
            )

            # Simulated ledgers start funded. Real balances require reconciliation.
            await conn.executemany(
                """
                INSERT OR IGNORE INTO accounts
                    (mode, cash_usd, initial_balance_usd, net_flows_usd,
                     profit_baseline_usd, total_withdrawn_usd, updated_at)
                VALUES (?, ?, ?, 0.0, ?, 0.0, ?)
                """,
                [
                    (mode, balance, balance, balance, now)
                    for mode, balance in (
                        (TradingMode.PAPER, self.paper_starting_balance_usd),
                        (TradingMode.SHADOW, self.paper_starting_balance_usd),
                        (TradingMode.CANARY, 0.0),
                        (TradingMode.LIVE, 0.0),
                    )
                ],
            )

            # Seed default engine_state only if absent (preserves Stop/Pause across restarts)
            default_state = _json_dumps(
                {
                    "state": EngineStateName.RUNNING.value,
                    "reason": "",
                    "resumes_at": None,
                }
            )
            await conn.execute(
                """
                INSERT OR IGNORE INTO runtime_settings (key, value_json, updated_at)
                VALUES ('engine_state', ?, ?)
                """,
                (default_state, now),
            )

    async def get_pragmas(self) -> dict[str, Any]:
        """Inspect active SQLite pragma values."""
        pragmas: dict[str, Any] = {}
        for name in ("journal_mode", "synchronous", "foreign_keys", "busy_timeout"):
            async with self.conn.execute(f"PRAGMA {name};") as cur:
                row = await cur.fetchone()
                pragmas[name] = row[0] if row is not None else None
        return pragmas

    # -----------------------------------------------------------------------
    # Accounts & Runtime Settings / Engine State
    # -----------------------------------------------------------------------

    async def get_account(self, mode: TradingMode | str) -> dict[str, Any]:
        mode_val = _enum_str(mode)
        async with self.conn.execute(
            "SELECT * FROM accounts WHERE mode = ?", (mode_val,)
        ) as cur:
            row = await cur.fetchone()
        if row is None:
            raise KeyError(f"Unknown account mode: {mode_val}")
        return dict(row)

    async def update_account_balances(
        self,
        mode: TradingMode | str,
        *,
        cash_usd: float | None = None,
        initial_balance_usd: float | None = None,
        net_flows_usd: float | None = None,
        profit_baseline_usd: float | None = None,
        total_withdrawn_usd: float | None = None,
    ) -> dict[str, Any]:
        mode_val = _enum_str(mode)
        updates: list[str] = []
        params: list[Any] = []
        for col, val in (
            ("cash_usd", cash_usd),
            ("initial_balance_usd", initial_balance_usd),
            ("net_flows_usd", net_flows_usd),
            ("profit_baseline_usd", profit_baseline_usd),
            ("total_withdrawn_usd", total_withdrawn_usd),
        ):
            if val is not None:
                updates.append(f"{col} = ?")
                params.append(val)
        updates.append("updated_at = ?")
        params.append(_utc_iso())
        params.append(mode_val)
        async with self.write_tx() as conn:
            await conn.execute(
                f"UPDATE accounts SET {', '.join(updates)} WHERE mode = ?",
                params,
            )
        return await self.get_account(mode_val)

    async def get_runtime_setting(self, key: str, default: Any = None) -> Any:
        async with self.conn.execute(
            "SELECT value_json FROM runtime_settings WHERE key = ?", (key,)
        ) as cur:
            row = await cur.fetchone()
        if row is None:
            return default
        return json.loads(row["value_json"])

    async def set_runtime_setting(self, key: str, value: Any) -> None:
        now = _utc_iso()
        payload = _json_dumps(value)
        async with self.write_tx() as conn:
            await conn.execute(
                """
                INSERT INTO runtime_settings (key, value_json, updated_at)
                VALUES (?, ?, ?)
                ON CONFLICT(key) DO UPDATE SET
                    value_json = excluded.value_json,
                    updated_at = excluded.updated_at
                """,
                (key, payload, now),
            )

    async def get_all_runtime_settings(self) -> dict[str, Any]:
        async with self.conn.execute("SELECT key, value_json FROM runtime_settings") as cur:
            rows = await cur.fetchall()
        return {row["key"]: json.loads(row["value_json"]) for row in rows}

    async def get_engine_state(self) -> dict[str, Any]:
        try:
            val = await self.get_runtime_setting("engine_state")
            state = EngineStateName(val["state"])
        except (KeyError, TypeError, ValueError):
            return {"state": "stopped", "reason": "Invalid engine state", "resumes_at": None}
        return {
            "state": state.value,
            "reason": val.get("reason", ""),
            "resumes_at": val.get("resumes_at"),
        }

    async def set_engine_state(
        self,
        state: EngineStateName | str,
        *,
        reason: str = "",
        resumes_at: datetime | str | None = None,
        expected: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        payload = {
            "state": EngineStateName(state).value,
            "reason": reason,
            "resumes_at": _utc_iso(resumes_at) if resumes_at is not None else None,
        }
        async with self.write_tx() as conn:
            current = await self.get_engine_state()
            if (expected is not None and current != expected) or (
                current["state"] == "stopped" and state == "paused"
            ):
                return current
            await conn.execute(
                """INSERT INTO runtime_settings VALUES ('engine_state', ?, ?)
                   ON CONFLICT(key) DO UPDATE SET value_json=excluded.value_json,
                   updated_at=excluded.updated_at""",
                (_json_dumps(payload), _utc_iso()),
            )
        return payload

    # -----------------------------------------------------------------------
    # Positions & Exposure Queries
    # -----------------------------------------------------------------------

    async def upsert_position(self, pos: PositionRecord | dict[str, Any]) -> None:
        data = pos.model_dump() if isinstance(pos, PositionRecord) else dict(pos)
        now = _utc_iso()
        async with self.write_tx() as conn:
            await conn.execute(
                """
                INSERT INTO positions (
                    id, mode, market_id, condition_id, event_id, event_title, category,
                    market_slug, question, outcome, token_id, position_id_v2,
                    protocol_version, settlement_route, strategy, pair_id, decision_id,
                    status, shares, avg_entry_price, current_bid, cost_basis_usd,
                    fees_paid_usd, entry_slippage_bps, realized_pnl_usd,
                    take_profit_price, stop_loss_price, end_date, resolution_status,
                    marked_at, opened_at, closed_at, risk_factor
                ) VALUES (
                    ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
                    ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
                )
                ON CONFLICT(id) DO UPDATE SET
                    risk_factor = COALESCE(NULLIF(excluded.risk_factor, 'uncategorized'), positions.risk_factor),
                    status = excluded.status,
                    shares = excluded.shares,
                    avg_entry_price = excluded.avg_entry_price,
                    current_bid = excluded.current_bid,
                    cost_basis_usd = excluded.cost_basis_usd,
                    fees_paid_usd = excluded.fees_paid_usd,
                    entry_slippage_bps = excluded.entry_slippage_bps,
                    realized_pnl_usd = excluded.realized_pnl_usd,
                    take_profit_price = excluded.take_profit_price,
                    stop_loss_price = excluded.stop_loss_price,
                    end_date = excluded.end_date,
                    resolution_status = excluded.resolution_status,
                    marked_at = excluded.marked_at,
                    closed_at = excluded.closed_at
                WHERE positions.mode = excluded.mode
                """,
                (
                    data["id"],
                    _enum_str(data["mode"]),
                    data["market_id"],
                    data["condition_id"],
                    data.get("event_id", ""),
                    data.get("event_title", ""),
                    data.get("category", ""),
                    data["market_slug"],
                    data["question"],
                    _enum_str(data["outcome"]),
                    data["token_id"],
                    data.get("position_id_v2"),
                    data.get("protocol_version", "v1"),
                    _enum_str(data.get("settlement_route", "v1_standard")),
                    _enum_str(data.get("strategy", "ai")),
                    data.get("pair_id"),
                    data.get("decision_id"),
                    data.get("status", "open"),
                    float(data.get("shares", 0.0)),
                    float(data.get("avg_entry_price", 0.0)),
                    float(data.get("current_bid", 0.0)),
                    float(data.get("cost_basis_usd", 0.0)),
                    float(data.get("fees_paid_usd", 0.0)),
                    float(data.get("entry_slippage_bps", 0.0)),
                    float(data.get("realized_pnl_usd", 0.0)),
                    data.get("take_profit_price"),
                    data.get("stop_loss_price"),
                    _utc_iso(data["end_date"]) if data.get("end_date") is not None else None,
                    data.get("resolution_status"),
                    _utc_iso(data.get("marked_at")) if data.get("marked_at") else now,
                    _utc_iso(data.get("opened_at")) if data.get("opened_at") else now,
                    _utc_iso(data["closed_at"]) if data.get("closed_at") is not None else None,
                    data.get("risk_factor") or "uncategorized",
                ),
            )

    async def get_position(self, position_id: str) -> dict[str, Any] | None:
        async with self.conn.execute(
            "SELECT * FROM positions WHERE id = ?", (position_id,)
        ) as cur:
            row = await cur.fetchone()
        return dict(row) if row is not None else None

    async def list_positions(
        self,
        mode: TradingMode | str,
        *,
        status: str | None = None,
    ) -> list[dict[str, Any]]:
        mode_val = _enum_str(mode)
        if status is not None:
            sql = "SELECT * FROM positions WHERE mode = ? AND status = ? ORDER BY opened_at DESC"
            params: tuple[Any, ...] = (mode_val, status)
        else:
            sql = "SELECT * FROM positions WHERE mode = ? ORDER BY opened_at DESC"
            params = (mode_val,)
        async with self.conn.execute(sql, params) as cur:
            rows = await cur.fetchall()
        return [dict(r) for r in rows]

    async def exposure_rows(self, mode: TradingMode | str) -> list[dict[str, Any]]:
        """Include the unfilled commitment on an order alongside any filled position."""
        rows = await self.conn.execute_fetchall(
            """SELECT market_id, token_id, event_id, event_title, category, question, cost_basis_usd,
                      risk_factor
               FROM positions WHERE mode=? AND status='open'
               UNION ALL
               SELECT o.market_id, o.token_id, json_extract(s.value_json, '$.market.event_id'),
                      json_extract(s.value_json, '$.market.event_title'),
                      json_extract(s.value_json, '$.market.category'),
                      COALESCE(json_extract(s.value_json, '$.market.question'), o.market_id),
                      o.reserved_usd, COALESCE(NULLIF(o.risk_factor, 'uncategorized'),
                          json_extract(s.value_json, '$.market.risk_factor'), 'uncategorized')
               FROM orders o LEFT JOIN runtime_settings s ON s.key='clob:' || o.mode || ':' || o.id
               WHERE o.mode=? AND o.side='BUY' AND o.reserved_usd>0
                 AND o.status NOT IN ('filled','cancelled','failed','rejected')""",
            (mode, mode),
        )
        return [dict(row) for row in rows]

    async def _exposure(self, mode: TradingMode | str, key: str = "", value: str = "") -> float:
        rows = await self.exposure_rows(mode)
        return float(
            sum(Decimal(str(row["cost_basis_usd"])) for row in rows if not key or row[key] == value)
        )

    async def get_market_exposure_usd(self, mode: TradingMode | str, market_id: str) -> float:
        return await self._exposure(mode, "market_id", market_id)

    async def get_event_exposure_usd(self, mode: TradingMode | str, event_id: str) -> float:
        return await self._exposure(mode, "event_id", event_id) if event_id else 0.0

    async def get_category_exposure_usd(self, mode: TradingMode | str, category: str) -> float:
        return await self._exposure(mode, "category", category) if category else 0.0

    async def get_total_exposure_usd(self, mode: TradingMode | str) -> float:
        return await self._exposure(mode)

    async def get_factor_exposure_usd(self, risk_factor: str, mode: TradingMode | str) -> float:
        return await self._exposure(mode, "risk_factor", risk_factor or "uncategorized")

    async def _nav_reference(self, mode: TradingMode | str, day: str) -> sqlite3.Row:
        # Capture ledger changes since the last supplied NAV, including fills between syncs.
        rows = await self.conn.execute_fetchall(
            """SELECT n.*, EXISTS(SELECT 1 FROM nav_checkpoints
                     WHERE mode=a.mode AND utc_date>?) AS historical,
                     a.cash_usd + COALESCE((
                     SELECT SUM(shares*current_bid) FROM positions
                     WHERE mode=a.mode AND status='open'), 0) AS marked_nav,
                     a.net_flows_usd AS flows
               FROM accounts a LEFT JOIN nav_checkpoints n ON n.mode=a.mode AND n.utc_date=(
                   SELECT MAX(utc_date) FROM nav_checkpoints WHERE mode=a.mode AND utc_date<=?)
               WHERE a.mode=?""",
            (day, day, mode),
        )
        if not rows:
            raise KeyError(f"Unknown account mode: {mode}")
        return rows[0]

    async def record_nav_checkpoint(
        self, mode: TradingMode | str, nav_usd: float, external_flow_delta_usd: float = 0.0,
        now: datetime | None = None,
    ) -> None:
        """Record post-flow NAV. Positive flows are deposits, negative flows withdrawals."""
        # Account adjustments and their flow must commit together.
        async with nullcontext() if self._writer is asyncio.current_task() else self.write_tx():
            await self._record_nav(mode, nav_usd, external_flow_delta_usd, _utc_iso(now))

    async def _record_nav(
        self, mode: TradingMode | str, nav: float, flow: float, stamp: str,
        *, cumulative_flows: float | None = None,
    ) -> float:
        day = stamp[:10]
        previous = await self._nav_reference(mode, day)
        if previous["historical"] or (previous["updated_at"] and previous["updated_at"] > stamp):
            raise ValueError("Out-of-order NAV checkpoint")
        if cumulative_flows is not None and previous["utc_date"]:
            # Wallet snapshots supply a running total. Explicit checkpoints already include their delta.
            prior = await self.conn.execute_fetchall(
                "SELECT net_flows_usd FROM equity_snapshots WHERE mode=? AND created_at=? ORDER BY id DESC LIMIT 1",
                (mode, previous["updated_at"]),
            )
            flow = cumulative_flows - (prior[0][0] if prior else previous["ledger_flows_usd"])
        if not math.isfinite(nav) or not math.isfinite(flow) or (
            cumulative_flows is not None and not math.isfinite(cumulative_flows)
        ):
            raise ValueError("NAV and external flows must be finite")
        if previous["utc_date"] == day:
            opening = previous["opening_nav_usd"]
            flows = previous["net_external_flows_usd"] + flow
        else:
            # Carry the closing mark through midnight, including a move before the first sync.
            opening = previous["latest_nav_usd"] if previous["utc_date"] else nav - flow
            flows = flow
        # Shift the high-water mark by each flow so a withdrawal cannot trigger a drawdown.
        peak = max(nav, previous["peak_nav_usd"] + flow) if previous["utc_date"] else nav
        await self.conn.execute(
            """INSERT OR REPLACE INTO nav_checkpoints
               (mode, utc_date, opening_nav_usd, peak_nav_usd, net_external_flows_usd,
                latest_nav_usd, updated_at, ledger_nav_usd, ledger_flows_usd)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (mode, day, opening, peak, flows, nav, stamp, previous["marked_nav"], previous["flows"]),
        )
        return round(nav - opening - flows, 10)

    async def get_daily_nav_risk_metrics(
        self, mode: TradingMode | str, current_nav_usd: float | None = None,
        now: datetime | None = None,
    ) -> dict[str, Any]:
        """Read the UTC baseline and flow-adjusted high-water mark without moving either."""
        day = _utc_iso(now)[:10]
        row = await self._nav_reference(mode, day)
        nav = current_nav_usd
        if nav is not None and not math.isfinite(nav):
            raise ValueError("NAV must be finite")
        if row["utc_date"]:
            today = row["utc_date"] == day
            opening = row["opening_nav_usd"] if today else row["latest_nav_usd"]
            pending_flow = 0.0 if row["historical"] else row["flows"] - row["ledger_flows_usd"]
            flows = (row["net_external_flows_usd"] if today else 0.0) + pending_flow
            if nav is None:
                nav = row["latest_nav_usd"]
                if not row["historical"]:
                    nav += row["marked_nav"] - row["ledger_nav_usd"]
            peak = max(nav, row["peak_nav_usd"] + pending_flow)
            daily = round(nav - opening - flows, 10)
        else:
            # Legacy ledgers have no independent opening mark. Never infer promotion evidence.
            nav = row["marked_nav"] if nav is None else nav
            opening, peak, flows = None, nav, 0.0
            daily = await self._legacy_daily_pnl_usd(mode, day)
        return {
            "utc_date": day, "has_checkpoint": row["utc_date"] is not None,
            "opening_nav_usd": opening, "net_external_flows_usd": flows,
            "latest_nav_usd": row["latest_nav_usd"], "updated_at": row["updated_at"],
            "current_nav_usd": nav, "daily_pnl_usd": daily, "peak_nav_usd": peak,
            "peak_drawdown_usd": round(max(0.0, peak - nav), 10),
        }

    async def get_daily_pnl_usd(
        self, mode: TradingMode | str, *, now: datetime | None = None,
    ) -> float:
        return (await self.get_daily_nav_risk_metrics(mode, now=now))["daily_pnl_usd"]

    daily_pnl_usd = get_daily_pnl_usd

    async def _legacy_daily_pnl_usd(self, mode: TradingMode | str, day: str) -> float:
        rows = await self.conn.execute_fetchall(
            """SELECT COALESCE(SUM(realized_pnl_usd +
                    CASE WHEN status='open' THEN shares*current_bid-cost_basis_usd ELSE 0 END),0)
               FROM positions WHERE mode=? AND (status='open' OR substr(closed_at,1,10)=?)""",
            (mode, day),
        )
        return float(rows[0][0])

    # -----------------------------------------------------------------------
    # Orders
    # -----------------------------------------------------------------------

    async def create_order(self, order: OrderRecord | dict[str, Any]) -> None:
        data = order.model_dump() if isinstance(order, OrderRecord) else dict(order)
        now = _utc_iso()
        async with self.write_tx() as conn:
            await conn.execute(
                """
                INSERT INTO orders (
                    id, client_intent_id, pair_id, position_id, decision_id,
                    exchange_order_id, mode, market_id, condition_id, token_id,
                    protocol_version, settlement_route, side, outcome, order_type,
                    post_only, price, requested_size, filled_size, fee_usd,
                    reserved_usd, status, reason, expires_at, created_at, updated_at, risk_factor
                ) VALUES (
                    ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
                )
                """,
                (
                    data["id"],
                    data["client_intent_id"],
                    data.get("pair_id"),
                    data.get("position_id"),
                    data.get("decision_id"),
                    data.get("exchange_order_id"),
                    _enum_str(data["mode"]),
                    data["market_id"],
                    data.get("condition_id", ""),
                    data["token_id"],
                    data.get("protocol_version", "v1"),
                    _enum_str(data.get("settlement_route", "v1_standard")),
                    _enum_str(data["side"]),
                    _enum_str(data["outcome"]),
                    data.get("order_type", "LIMIT"),
                    1 if data.get("post_only") else 0,
                    float(data["price"]),
                    float(data["requested_size"]),
                    float(data.get("filled_size", 0.0)),
                    float(data.get("fee_usd", 0.0)),
                    float(data.get("reserved_usd", 0.0)),
                    data.get("status", "pending"),
                    data.get("reason", ""),
                    _utc_iso(data["expires_at"]) if data.get("expires_at") is not None else None,
                    _utc_iso(data.get("created_at")) if data.get("created_at") else now,
                    _utc_iso(data.get("updated_at")) if data.get("updated_at") else now,
                    data.get("risk_factor") or "uncategorized",
                ),
            )

    async def update_order_status(
        self,
        order_id: str,
        status: str,
        *,
        exchange_order_id: str | None = None,
        filled_size: float | None = None,
        fee_usd: float | None = None,
        reason: str | None = None,
    ) -> bool:
        updates = ["status = ?", "updated_at = ?"]
        params: list[Any] = [status, _utc_iso()]
        if exchange_order_id is not None:
            updates.append("exchange_order_id = ?")
            params.append(exchange_order_id)
        if filled_size is not None:
            updates.append("filled_size = ?")
            params.append(float(filled_size))
        if fee_usd is not None:
            updates.append("fee_usd = ?")
            params.append(float(fee_usd))
        if reason is not None:
            updates.append("reason = ?")
            params.append(reason)
        params.append(order_id)
        async with self.write_tx() as conn:
            cur = await conn.execute(
                f"UPDATE orders SET {', '.join(updates)} WHERE id = ?",
                params,
            )
            return cur.rowcount == 1

    async def list_orders(
        self,
        mode: TradingMode | str,
        *,
        statuses: Sequence[str] | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        mode_val = _enum_str(mode)
        if statuses:
            placeholders = ", ".join("?" for _ in statuses)
            sql = (
                f"SELECT * FROM orders WHERE mode = ? AND status IN ({placeholders}) "
                "ORDER BY created_at DESC LIMIT ?"
            )
            params: list[Any] = [mode_val, *statuses, limit]
        else:
            sql = "SELECT * FROM orders WHERE mode = ? ORDER BY created_at DESC LIMIT ?"
            params = [mode_val, limit]
        async with self.conn.execute(sql, params) as cur:
            rows = await cur.fetchall()
        return [dict(r) for r in rows]

    # -----------------------------------------------------------------------
    # AI Decisions & Daily LLM Budget / Call Accounting
    # -----------------------------------------------------------------------

    async def insert_ai_decision(self, decision: DecisionRecord | dict[str, Any]) -> int:
        data = decision.model_dump() if isinstance(decision, DecisionRecord) else dict(decision)
        ensemble = data.get("ensemble") or {}
        if isinstance(ensemble, EnsembleForecastSummary):
            ensemble = ensemble.model_dump(mode="json")
        resolved_yes = _binary_label(data.get("resolved_yes"), data.get("payout_ratio"))
        rationale_json = (
            data["rationale_json"]
            if "rationale_json" in data
            else _json_dumps(data.get("rationale", {}))
        )
        sources_json = (
            data["sources_json"]
            if "sources_json" in data
            else _json_dumps(data.get("sources", []))
        )
        trace_json = (
            data["trace_json"]
            if "trace_json" in data
            else _json_dumps(data.get("trace", {}))
        )
        created_at = _utc_iso(data.get("created_at"))
        async with self.write_tx() as conn:
            cur = await conn.execute(
                """
                INSERT INTO ai_decisions (
                    mode, market_id, event_id, question, market_price_yes,
                    raw_ai_prob_yes, calibrated_ai_prob_yes, confidence, net_edge,
                    kelly_stake_usd, recommended_action, skip_code, rationale_json,
                    sources_json, trace_json, news_hash, provider_name, model_name,
                    prompt_tokens, completion_tokens, estimated_cost_usd, resolved_yes,
                    created_at, condition_id, rules_hash, p_extremized, p_blended, disagreement_std,
                    abstain_code, ensemble_json, payout_ratio, uma_state, resolved_at
                ) VALUES (
                    ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
                    ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
                )
                """,
                (
                    _enum_str(data["mode"]),
                    data["market_id"],
                    data.get("event_id", ""),
                    data["question"],
                    float(data["market_price_yes"]),
                    data.get("raw_ai_prob_yes"),
                    data.get("calibrated_ai_prob_yes"),
                    data.get("confidence"),
                    data.get("net_edge"),
                    float(data.get("kelly_stake_usd", 0.0)),
                    data.get("recommended_action", "SKIP"),
                    data.get("skip_code"),
                    rationale_json,
                    sources_json,
                    trace_json,
                    data.get("news_hash", ""),
                    data.get("provider_name", ""),
                    data.get("model_name", ""),
                    int(data.get("prompt_tokens", 0)),
                    int(data.get("completion_tokens", 0)),
                    float(data.get("estimated_cost_usd", 0.0)),
                    resolved_yes,
                    created_at,
                    data.get("condition_id", ""),
                    data.get("rules_hash") or ensemble.get("rules_hash", ""),
                    *(data[key] if data.get(key) is not None else ensemble.get(key)
                      for key in ("p_extremized", "p_blended", "disagreement_std")),
                    data.get("abstain_code") or ensemble.get("abstain_code", ""),
                    data["ensemble_json"] if "ensemble_json" in data else _json_dumps(ensemble),
                    data.get("payout_ratio"),
                    data.get("uma_state", ""),
                    _utc_iso(data["resolved_at"]) if data.get("resolved_at") else None,
                ),
            )
            return int(cur.lastrowid or 0)

    async def update_decision_resolution(
        self,
        *,
        market_id: str = "",
        condition_id: str = "",
        resolved_yes: int | None = None,
        payout_ratio: float | None = None,
        uma_state: str = "",
        resolved_at: datetime | None = None,
    ) -> int:
        """Label all decisions across modes, including skips and pre-condition-id rows."""
        market_id, condition_id = market_id.strip(), condition_id.strip()
        if not (market_id or condition_id) or (payout_ratio is None and resolved_yes is None):
            raise ValueError("Resolution needs a market or condition and a terminal payout")
        label = _binary_label(resolved_yes, payout_ratio)
        if payout_ratio is None:
            payout_ratio = resolved_yes
        async with self.write_tx() as conn:
            cur = await conn.execute(
                """UPDATE ai_decisions
                   SET resolved_yes=?, payout_ratio=?, uma_state=?, resolved_at=?
                   WHERE resolved_yes IS NULL AND resolved_at IS NULL AND payout_ratio IS NULL
                     AND (?='' OR market_id=?)
                     AND (?='' OR condition_id=? OR (condition_id='' AND ?!=''))""",
                (label, payout_ratio, uma_state, _utc_iso(resolved_at),
                 market_id, market_id, condition_id, condition_id, market_id),
            )
            return cur.rowcount

    async def get_ai_decision(self, decision_id: int) -> dict[str, Any] | None:
        async with self.conn.execute(
            "SELECT * FROM ai_decisions WHERE id = ?", (decision_id,)
        ) as cur:
            row = await cur.fetchone()
        return dict(row) if row is not None else None

    async def list_ai_decisions(
        self,
        mode: TradingMode | str,
        *,
        limit: int = 20,
        before_id: int | None = None,
        action: str | None = None,
        skip_code: str | None = None,
    ) -> list[dict[str, Any]]:
        clauses = ["mode = ?"]
        params: list[Any] = [_enum_str(mode)]
        if before_id is not None:
            clauses.append("id < ?")
            params.append(before_id)
        if action is not None:
            clauses.append("recommended_action = ?")
            params.append(action)
        if skip_code is not None:
            clauses.append("skip_code = ?")
            params.append(skip_code)
        params.append(limit)
        sql = f"SELECT * FROM ai_decisions WHERE {' AND '.join(clauses)} ORDER BY id DESC LIMIT ?"
        async with self.conn.execute(sql, params) as cur:
            rows = await cur.fetchall()
        return [dict(r) for r in rows]

    async def get_daily_llm_spend_and_calls(
        self,
        mode: TradingMode | str | None = None,
        *,
        day_utc: str | None = None,
    ) -> tuple[float, int]:
        """Return ``(total_estimated_cost_usd, call_count)`` for the given UTC YYYY-MM-DD day."""
        day_prefix = day_utc or datetime.now(UTC).strftime("%Y-%m-%d")
        start_iso = f"{day_prefix}T00:00:00"
        end_iso = f"{day_prefix}T23:59:59.999999+00:00"
        if mode is not None:
            sql = """
                SELECT COALESCE(SUM(estimated_cost_usd), 0.0) AS spend,
                       COUNT(*) AS calls
                FROM ai_decisions
                WHERE mode = ? AND created_at >= ? AND created_at <= ?
                  AND (provider_name != '' OR prompt_tokens > 0 OR estimated_cost_usd > 0)
            """
            params: tuple[Any, ...] = (_enum_str(mode), start_iso, end_iso)
        else:
            sql = """
                SELECT COALESCE(SUM(estimated_cost_usd), 0.0) AS spend,
                       COUNT(*) AS calls
                FROM ai_decisions
                WHERE created_at >= ? AND created_at <= ?
                  AND (provider_name != '' OR prompt_tokens > 0 OR estimated_cost_usd > 0)
            """
            params = (start_iso, end_iso)
        async with self.conn.execute(sql, params) as cur:
            row = await cur.fetchone()
        if row is None:
            return 0.0, 0
        spend, calls = float(row["spend"]), int(row["calls"])
        for scope in (mode,) if mode else TradingMode:
            cost, count = await self.get_runtime_setting(f"ai_tests:{scope}:{day_prefix}", [0, 0])
            spend += cost
            calls += count
        return spend, calls

    # -----------------------------------------------------------------------
    # Scan Runs
    # -----------------------------------------------------------------------

    async def start_scan_run(self, mode: TradingMode | str) -> int:
        now = _utc_iso()
        async with self.write_tx() as conn:
            cur = await conn.execute(
                "INSERT INTO scan_runs (mode, started_at) VALUES (?, ?)",
                (_enum_str(mode), now),
            )
            return int(cur.lastrowid or 0)

    async def finish_scan_run(
        self,
        scan_id: int,
        *,
        steps: dict[str, Any],
        skips: dict[str, Any],
        error: str | None = None,
    ) -> None:
        async with self.write_tx() as conn:
            await conn.execute(
                """
                UPDATE scan_runs
                SET finished_at = ?, steps_json = ?, skips_json = ?, error = ?
                WHERE id = ?
                """,
                (_utc_iso(), _json_dumps(steps), _json_dumps(skips), error, scan_id),
            )

    async def get_latest_scan_run(self, mode: TradingMode | str) -> dict[str, Any] | None:
        async with self.conn.execute(
            "SELECT * FROM scan_runs WHERE mode = ? ORDER BY id DESC LIMIT 1",
            (_enum_str(mode),),
        ) as cur:
            row = await cur.fetchone()
        return dict(row) if row is not None else None

    # -----------------------------------------------------------------------
    # Action Requests (Mode-Scoped)
    # -----------------------------------------------------------------------

    async def create_action_request(self, req: ActionRequestRecord | dict[str, Any]) -> None:
        data = req.model_dump() if isinstance(req, ActionRequestRecord) else dict(req)
        payload_json = (
            data["payload_json"]
            if "payload_json" in data
            else _json_dumps(data.get("payload", {}))
        )
        checks_json = (
            data["checks_json"]
            if "checks_json" in data
            else _json_dumps(data.get("checks", {}))
        )
        now = _utc_iso()
        async with self.write_tx() as conn:
            await conn.execute(
                """
                INSERT INTO action_requests (
                    id, mode, kind, title, payload_json, amount_usd, checks_json,
                    status, snooze_until, expires_at, decided_by, decided_at,
                    error, created_at, resolved_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    data["id"],
                    _enum_str(data["mode"]),
                    _enum_str(data["kind"]),
                    data["title"],
                    payload_json,
                    data.get("amount_usd"),
                    checks_json,
                    data.get("status", "open"),
                    _utc_iso(data["snooze_until"]) if data.get("snooze_until") else None,
                    _utc_iso(data["expires_at"]) if data.get("expires_at") else None,
                    data.get("decided_by"),
                    _utc_iso(data["decided_at"]) if data.get("decided_at") else None,
                    data.get("error"),
                    _utc_iso(data.get("created_at")) if data.get("created_at") else now,
                    _utc_iso(data["resolved_at"]) if data.get("resolved_at") else None,
                ),
            )

    async def list_open_action_requests(self, mode: TradingMode | str) -> list[dict[str, Any]]:
        async with self.conn.execute(
            """
            SELECT * FROM action_requests
            WHERE mode = ? AND status IN ('open', 'snoozed')
            ORDER BY created_at DESC
            """,
            (_enum_str(mode),),
        ) as cur:
            rows = await cur.fetchall()
        return [dict(r) for r in rows]

    async def resolve_action_request(
        self,
        request_id: str,
        mode: TradingMode | str,
        status: str,
        *,
        decided_by: str,
        snooze_until: datetime | str | None = None,
        error: str | None = None,
    ) -> bool:
        now = _utc_iso()
        resolved_at = None if status == "snoozed" else now
        async with self.write_tx() as conn:
            cur = await conn.execute(
                """
                UPDATE action_requests
                SET status = ?, decided_by = ?, decided_at = ?,
                    snooze_until = ?, error = ?, resolved_at = ?
                WHERE id = ? AND mode = ? AND status IN ('open', 'snoozed')
                  AND NOT EXISTS (
                    SELECT 1 FROM withdrawals w WHERE w.action_request_id=action_requests.id
                      AND w.mode=action_requests.mode AND w.status IN ('sending','sent')
                  )
                """,
                (
                    status,
                    decided_by,
                    now,
                    _utc_iso(snooze_until) if snooze_until is not None else None,
                    error,
                    resolved_at,
                    request_id,
                    _enum_str(mode),
                ),
            )
            return cur.rowcount == 1

    async def close_open_requests_for_mode_switch(
        self,
        old_mode: TradingMode | str,
        *,
        actor: str = "system",
        new_mode: TradingMode | str | None = None,
    ) -> int:
        """Close all open/snoozed action_requests and expire pending withdrawals for ``old_mode``."""
        now = _utc_iso()
        mode_val = _enum_str(old_mode)
        async with self.write_tx() as conn:
            cur = await conn.execute(
                """
                UPDATE action_requests
                SET status = 'closed_mode_switch',
                    decided_by = ?,
                    decided_at = ?,
                    resolved_at = ?
                WHERE mode = ? AND status IN ('open', 'snoozed')
                """,
                (actor, now, now, mode_val),
            )
            await conn.execute(
                """
                UPDATE withdrawals
                SET status = 'expired', error = 'mode_switched', completed_at = ?
                WHERE mode = ? AND status = 'pending'
                """,
                (now, mode_val),
            )
            if new_mode is not None:
                await conn.execute(
                    """INSERT INTO runtime_settings VALUES ('trading_mode', ?, ?)
                       ON CONFLICT(key) DO UPDATE SET value_json=excluded.value_json,
                       updated_at=excluded.updated_at""",
                    (_json_dumps(TradingMode(new_mode).value), now),
                )
            return int(cur.rowcount)

    # -----------------------------------------------------------------------
    # Unified Idempotent Withdrawals
    # -----------------------------------------------------------------------

    async def create_withdrawal(self, withdrawal: WithdrawalRecord | dict[str, Any]) -> None:
        data = withdrawal.model_dump() if isinstance(withdrawal, WithdrawalRecord) else dict(withdrawal)
        checks_json = (
            data["checks_json"]
            if "checks_json" in data
            else _json_dumps(data.get("checks", {}))
        )
        now = _utc_iso()
        async with self.write_tx() as conn:
            await conn.execute(
                """
                INSERT INTO withdrawals (
                    id, action_request_id, mode, token_symbol, token_address,
                    amount_usd, amount_raw, destination_address, checks_json,
                    status, nonce, tx_hash, actor, error, expires_at,
                    created_at, confirmed_at, completed_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    data["id"],
                    data.get("action_request_id"),
                    _enum_str(data["mode"]),
                    data["token_symbol"],
                    data["token_address"],
                    float(data["amount_usd"]),
                    str(data["amount_raw"]),
                    data["destination_address"],
                    checks_json,
                    _enum_str(data.get("status", WithdrawalStatus.PENDING)),
                    data.get("nonce"),
                    data.get("tx_hash"),
                    data["actor"],
                    data.get("error"),
                    _utc_iso(data["expires_at"]),
                    _utc_iso(data.get("created_at")) if data.get("created_at") else now,
                    _utc_iso(data["confirmed_at"]) if data.get("confirmed_at") else None,
                    _utc_iso(data["completed_at"]) if data.get("completed_at") else None,
                ),
            )

    async def get_withdrawal(self, withdrawal_id: str) -> dict[str, Any] | None:
        async with self.conn.execute(
            "SELECT * FROM withdrawals WHERE id = ?", (withdrawal_id,)
        ) as cur:
            row = await cur.fetchone()
        return dict(row) if row is not None else None

    async def list_withdrawals(
        self,
        mode: TradingMode | str,
        *,
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        async with self.conn.execute(
            "SELECT * FROM withdrawals WHERE mode = ? ORDER BY created_at DESC LIMIT ?",
            (_enum_str(mode), limit),
        ) as cur:
            rows = await cur.fetchall()
        return [dict(r) for r in rows]

    async def claim_pending_withdrawal(
        self,
        withdrawal_id: str,
        mode: TradingMode | str,
        now_iso: str | None = None,
    ) -> bool:
        """Atomically transition ``pending -> sending`` if mode matches and not expired.

        Guarantees at most one concurrent caller wins (``rowcount == 1``).
        """
        async with self.write_tx() as conn:
            ts = _utc_iso(now_iso)
            cur = await conn.execute(
                """
                UPDATE withdrawals
                SET status = ?, confirmed_at = ?
                WHERE id = ?
                  AND mode = ?
                  AND status = ?
                  AND expires_at > ?
                  AND (mode != 'live' OR (
                    SELECT json_extract(value_json, '$.state') FROM runtime_settings WHERE key='engine_state'
                  ) IN ('running','paused'))
                  AND NOT EXISTS (
                    SELECT 1 FROM runtime_settings WHERE key='trading_mode'
                    AND json_extract(value_json, '$') != withdrawals.mode
                  )
                  AND (action_request_id IS NULL OR (
                    EXISTS (
                      SELECT 1 FROM action_requests a WHERE a.id=withdrawals.action_request_id
                      AND a.mode=withdrawals.mode AND a.status IN ('open','snoozed')
                      AND a.kind='PROFIT_AVAILABLE' AND a.amount_usd >= withdrawals.amount_usd
                      AND (a.expires_at IS NULL OR a.expires_at > ?)
                    ) AND NOT EXISTS (
                      SELECT 1 FROM withdrawals w WHERE w.action_request_id=withdrawals.action_request_id
                      AND w.mode=withdrawals.mode AND w.status IN ('sending','sent','confirmed')
                    )
                  ))
                """,
                (
                    WithdrawalStatus.SENDING.value,
                    ts,
                    withdrawal_id,
                    _enum_str(mode),
                    WithdrawalStatus.PENDING.value,
                    ts,
                    ts,
                ),
            )
            return cur.rowcount == 1

    async def update_withdrawal_state(
        self,
        withdrawal_id: str,
        status: WithdrawalStatus | str,
        *,
        nonce: int | None = None,
        tx_hash: str | None = None,
        error: str | None = None,
        completed_at: datetime | str | None = None,
        expected: str,
        mode: TradingMode | str,
    ) -> bool:
        updates = ["status = ?"]
        params: list[Any] = [_enum_str(status)]
        if nonce is not None:
            updates.append("nonce = ?")
            params.append(nonce)
        if tx_hash is not None:
            updates.append("tx_hash = ?")
            params.append(tx_hash)
        if error is not None:
            updates.append("error = ?")
            params.append(error)
        if completed_at is not None:
            updates.append("completed_at = ?")
            params.append(_utc_iso(completed_at))
        params.extend((withdrawal_id, mode, expected))
        async with self.write_tx() as conn:
            cur = await conn.execute(
                f"UPDATE withdrawals SET {', '.join(updates)} WHERE id = ? AND mode = ? AND status = ?",
                params,
            )
            return cur.rowcount == 1

    async def has_confirmed_destination(
        self,
        mode: TradingMode | str,
        destination_address: str,
    ) -> bool:
        """Return True if ``destination_address`` has a previously confirmed withdrawal in ``mode``."""
        async with self.conn.execute(
            """
            SELECT 1 FROM withdrawals
            WHERE mode = ? AND LOWER(destination_address) = LOWER(?) AND status = 'confirmed'
            LIMIT 1
            """,
            (_enum_str(mode), destination_address),
        ) as cur:
            row = await cur.fetchone()
        return row is not None

    # -----------------------------------------------------------------------
    # Chain TX Journal
    # -----------------------------------------------------------------------

    async def record_chain_tx(
        self,
        *,
        tx_id: str,
        mode: TradingMode | str,
        kind: str,
        signer_address: str,
        nonce: int | None,
        chain_id: int = 137,
        tx_hash: str | None = None,
        raw_signed_hex: str | None = None,
        status: str = "reserved",
        metadata: dict[str, Any] | None = None,
    ) -> None:
        now = _utc_iso()
        async with self.write_tx() as conn:
            await conn.execute(
                """
                INSERT INTO chain_tx_journal (
                    id, mode, kind, chain_id, signer_address, nonce,
                    tx_hash, raw_signed_hex, status, metadata_json,
                    created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    tx_id,
                    _enum_str(mode),
                    kind,
                    chain_id,
                    signer_address,
                    nonce,
                    tx_hash,
                    raw_signed_hex,
                    status,
                    _json_dumps(metadata or {}),
                    now,
                    now,
                ),
            )

    async def update_chain_tx(
        self,
        tx_id: str,
        *,
        status: str,
        tx_hash: str | None = None,
        raw_signed_hex: str | None = None,
        metadata: dict[str, Any] | None = None,
    ) -> bool:
        updates = ["status = ?", "updated_at = ?"]
        params: list[Any] = [status, _utc_iso()]
        if tx_hash is not None:
            updates.append("tx_hash = ?")
            params.append(tx_hash)
        if raw_signed_hex is not None:
            updates.append("raw_signed_hex = ?")
            params.append(raw_signed_hex)
        if metadata is not None:
            updates.append("metadata_json = ?")
            params.append(_json_dumps(metadata))
        params.append(tx_id)
        async with self.write_tx() as conn:
            cur = await conn.execute(
                f"UPDATE chain_tx_journal SET {', '.join(updates)} WHERE id = ?",
                params,
            )
            return cur.rowcount == 1

    async def get_highest_journal_nonce(self, chain_id: int, signer_address: str) -> int | None:
        async with self.conn.execute(
            """
            SELECT MAX(nonce) AS max_nonce
            FROM chain_tx_journal
            WHERE chain_id = ? AND LOWER(signer_address) = LOWER(?) AND nonce IS NOT NULL
            """,
            (chain_id, signer_address),
        ) as cur:
            row = await cur.fetchone()
        if row is None or row["max_nonce"] is None:
            return None
        return int(row["max_nonce"])

    # -----------------------------------------------------------------------
    # Equity Snapshots
    # -----------------------------------------------------------------------

    async def record_equity_snapshot(
        self,
        mode: TradingMode | str,
        *,
        cash_usd: float,
        positions_usd: float,
        total_equity_usd: float,
        net_flows_usd: float = 0.0,
        unrealized_pnl_usd: float = 0.0,
        realized_pnl_usd: float = 0.0,
        daily_pnl_usd: float = 0.0,
        created_at: datetime | str | None = None,
    ) -> int:
        stamp = _utc_iso(datetime.fromisoformat(created_at) if isinstance(created_at, str) else created_at)
        async with self.write_tx() as conn:
            daily_pnl_usd = await self._record_nav(
                mode, total_equity_usd, 0.0, stamp, cumulative_flows=net_flows_usd,
            )
            cur = await conn.execute(
                """
                INSERT INTO equity_snapshots (
                    mode, cash_usd, positions_usd, total_equity_usd, net_flows_usd,
                    unrealized_pnl_usd, realized_pnl_usd, daily_pnl_usd, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    _enum_str(mode),
                    float(cash_usd),
                    float(positions_usd),
                    float(total_equity_usd),
                    float(net_flows_usd),
                    float(unrealized_pnl_usd),
                    float(realized_pnl_usd),
                    float(daily_pnl_usd),
                    stamp,
                ),
            )
            return int(cur.lastrowid or 0)

    async def get_equity_curve(
        self,
        mode: TradingMode | str,
        *,
        range_key: str = "24h",
        max_points: int = 300,
    ) -> list[dict[str, Any]]:
        now = datetime.now(UTC)
        delta_map = {
            "24h": timedelta(hours=24),
            "7d": timedelta(days=7),
            "30d": timedelta(days=30),
        }
        mode_val = _enum_str(mode)
        if range_key in delta_map:
            since = (now - delta_map[range_key]).isoformat()
            sql = """
                SELECT * FROM equity_snapshots
                WHERE mode = ? AND created_at >= ?
                ORDER BY created_at ASC
            """
            params: tuple[Any, ...] = (mode_val, since)
        else:
            sql = "SELECT * FROM equity_snapshots WHERE mode = ? ORDER BY created_at ASC"
            params = (mode_val,)

        async with self.conn.execute(sql, params) as cur:
            rows = [dict(r) for r in await cur.fetchall()]

        if len(rows) <= max_points or max_points < 2:
            return rows

        # Evenly downsample preserving first and last point
        step = (len(rows) - 1) / (max_points - 1)
        indices = [round(i * step) for i in range(max_points)]
        return [rows[idx] for idx in indices]

    # -----------------------------------------------------------------------
    # Market Blocks
    # -----------------------------------------------------------------------

    async def block_market(
        self,
        market_id: str,
        mode: TradingMode | str,
        *,
        blocked_until: datetime | str,
        reason: str,
    ) -> None:
        now = _utc_iso()
        async with self.write_tx() as conn:
            await conn.execute(
                """
                INSERT INTO market_blocks (market_id, mode, blocked_until, reason, created_at)
                VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(market_id, mode) DO UPDATE SET
                    blocked_until = excluded.blocked_until,
                    reason = excluded.reason,
                    created_at = excluded.created_at
                """,
                (market_id, _enum_str(mode), _utc_iso(blocked_until), reason, now),
            )

    async def is_market_blocked(
        self,
        market_id: str,
        mode: TradingMode | str,
        *,
        now_iso: str | None = None,
    ) -> bool:
        ts = _utc_iso(now_iso)
        async with self.conn.execute(
            """
            SELECT 1 FROM market_blocks
            WHERE market_id = ? AND mode = ? AND blocked_until > ?
            LIMIT 1
            """,
            (market_id, _enum_str(mode), ts),
        ) as cur:
            row = await cur.fetchone()
        return row is not None

    # -----------------------------------------------------------------------
    # Event Log & Telegram Deduplication
    # -----------------------------------------------------------------------

    async def log_event(
        self,
        level: str,
        source: str,
        message: str,
        *,
        actor: str = "system",
        data: dict[str, Any] | None = None,
        at: datetime | str | None = None,
        mode: TradingMode | str | None = None,
    ) -> int:
        scrub = self.redactor.scrub_text
        async with self.write_tx() as conn:
            if mode is None:
                mode = await self.get_runtime_setting("trading_mode", "paper")
            cur = await conn.execute(
                """INSERT INTO event_log (mode, at, level, source, actor, message, data_json)
                   VALUES (?, ?, ?, ?, ?, ?, ?)""",
                (mode, _utc_iso(at), level.upper(), scrub(source), scrub(actor), scrub(message),
                 scrub(_json_dumps(self.redactor.scrub_public(data or {})))),
            )
            return int(cur.lastrowid or 0)

    async def list_events(
        self,
        *,
        mode: TradingMode | str | None = None,
        level: str | None = None,
        before_id: int | None = None,
        limit: int = 50,
    ) -> list[dict[str, Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        if mode is not None:
            clauses.append("mode = ?")
            params.append(mode)
        if level is not None:
            clauses.append("level = ?")
            params.append(level.upper())
        if before_id is not None:
            clauses.append("id < ?")
            params.append(before_id)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(limit)
        sql = f"SELECT * FROM event_log {where} ORDER BY id DESC LIMIT ?"
        async with self.conn.execute(sql, params) as cur:
            rows = await cur.fetchall()
        return [dict(r) for r in rows]

    async def prune_old_events(self, retention_days: int = 30) -> int:
        cutoff = (datetime.now(UTC) - timedelta(days=retention_days)).isoformat()
        async with self.write_tx() as conn:
            cur = await conn.execute("DELETE FROM event_log WHERE at < ?", (cutoff,))
            return int(cur.rowcount)

    async def mark_telegram_update_processed(self, update_id: int) -> bool:
        """Record a Telegram update_id idempotently. Returns True if new, False if duplicate."""
        now = _utc_iso()
        async with self.write_tx() as conn:
            cur = await conn.execute(
                """
                INSERT OR IGNORE INTO processed_telegram_updates (update_id, processed_at)
                VALUES (?, ?)
                """,
                (update_id, now),
            )
            return cur.rowcount == 1
