"""Durable order reservations and atomic fill accounting shared by paper and live."""

import json
from datetime import timedelta
from decimal import Decimal
from uuid import uuid4

import aiosqlite

from polybot.config import Settings
from polybot.db import Database
from polybot.models import (
    AccountReadiness,
    MarketCandidate,
    OrderBookSnapshot,
    OrderRecord,
    OrderSide,
    OutcomeSide,
    PositionRecord,
    TradingMode,
    utc_now,
)
from polybot.polymarket.book import (
    Number,
    decimal,
    fee_usd,
    is_fresh,
    quantize_price,
    quantize_shares,
    validate_book,
)
from polybot.polymarket.discovery import asset_id, validate_tradable

ACTIVE = (
    "pending",
    "submitting",
    "open",
    "partial",
    "resting",
    "partially_filled",
    "matched",
    "delayed",
    "quarantined",
    "cancelling",
)

CANCELLABLE = tuple(status for status in ACTIVE if status != "matched")


def can_submit(state: str, mode: TradingMode, side: OrderSide) -> bool:
    return state == "running" or (
        side == OrderSide.SELL and (state == "paused" or not TradingMode(mode).uses_real_funds)
    )


def order_intent(
    settings: Settings,
    market: MarketCandidate,
    book: OrderBookSnapshot,
    outcome: OutcomeSide,
    side: OrderSide,
    shares: Number,
    price: Number,
    *,
    client_intent_id: str,
    position_id: str | None = None,
    decision_id: int | None = None,
    post_only: bool = False,
    order_type: str = "FOK",
    pair_id: str | None = None,
) -> OrderRecord:
    validate_tradable(market)
    validate_book(book, market)
    if not is_fresh(book, settings.max_book_age_ms):
        raise ValueError("stale_book")
    if book.token_id != asset_id(market, outcome):
        raise ValueError("wrong_outcome_book")
    qty = quantize_shares(shares, book.min_order_size)
    limit = quantize_price(price, book.tick_size, side)
    if order_type not in ("FOK", "GTC", "LIMIT"):
        raise ValueError("unsupported_order_type")
    resting = post_only or order_type != "FOK"
    reserved = Decimal(0)
    if side == OrderSide.BUY:
        if position_id:
            raise ValueError("a_buy_creates_its_own_position")
        position_id = uuid4().hex
        reserved = qty * limit + fee_usd(
            qty, min(limit, Decimal("0.5")), market.fee_schedule, post_only=post_only
        )
    elif not position_id:
        raise ValueError("sell_requires_position_id")
    return OrderRecord(
        id=uuid4().hex,
        client_intent_id=client_intent_id,
        mode=settings.trading_mode,
        market_id=market.market_id,
        condition_id=market.condition_id,
        risk_factor=market.risk_factor or "general",
        token_id=book.token_id,
        protocol_version=market.protocol_version,
        settlement_route=market.settlement_route,
        outcome=outcome,
        side=side,
        price=float(limit),
        requested_size=float(qty),
        order_type="GTC" if resting else "FOK",
        post_only=post_only,
        position_id=position_id,
        decision_id=decision_id,
        pair_id=pair_id,
        reserved_usd=float(reserved),
        expires_at=utc_now() + timedelta(seconds=settings.resting_order_ttl_seconds)
        if resting
        else None,
    )


async def find_order(
    db: Database, mode: TradingMode, *, intent: str | None = None, order_id: str | None = None
) -> OrderRecord | None:
    async with db.conn.execute(
        "SELECT * FROM orders WHERE mode=? AND (client_intent_id=? OR id=?)",
        (mode, intent, order_id),
    ) as cur:
        row = await cur.fetchone()
    return OrderRecord.model_validate(dict(row)) if row else None


async def insert(conn: aiosqlite.Connection, record: OrderRecord | PositionRecord) -> None:
    table = "orders" if isinstance(record, OrderRecord) else "positions"
    fields = record.model_dump(mode="json")
    await conn.execute(
        f"INSERT INTO {table} ({','.join(fields)}) VALUES ({','.join('?' for _ in fields)})",
        tuple(fields.values()),
    )


def context_key(order: OrderRecord) -> str:
    return f"clob:{order.mode}:{order.id}"


async def order_market(db: Database, order: OrderRecord) -> MarketCandidate:
    context = await db.get_runtime_setting(context_key(order))
    if not context:
        raise ValueError("missing_order_context")
    return MarketCandidate.model_validate(context["market"])


async def pending_cash(
    db: Database, mode: TradingMode, token: str = "pUSD", *, exclude_withdrawal: str = ""
) -> Decimal:
    orders = await db.list_orders(mode, statuses=ACTIVE, limit=-1) if token == "pUSD" else []
    withdrawals = await db.conn.execute_fetchall(
        """SELECT amount_raw FROM withdrawals WHERE mode=? AND token_symbol=?
           AND status IN ('sending','sent') AND id != ?""",
        (mode, token, exclude_withdrawal),
    )
    return sum((decimal(o["reserved_usd"]) for o in orders), Decimal(0)) + sum(
        decimal(w["amount_raw"]) for w in withdrawals
    ) / Decimal(1_000_000)


async def spendable_profit(
    db: Database, mode: TradingMode, *, exclude_withdrawal: str = ""
) -> Decimal:
    account = await db.get_account(mode)
    baseline = decimal(account["profit_baseline_usd"])
    cash = decimal(account["cash_usd"]) - await pending_cash(
        db, mode, exclude_withdrawal=exclude_withdrawal
    )
    surplus = cash - baseline
    if TradingMode(mode).uses_real_funds:
        # Deposits and collateral conversions cannot create trading income.
        positions = await db.list_positions(mode)
        realized = sum(decimal(p["realized_pnl_usd"]) for p in positions)
        compounded = max(0, baseline - decimal(account["initial_balance_usd"]))
        earned = realized - compounded - decimal(account["total_withdrawn_usd"])
        reserved = await pending_cash(db, mode, "USDC.e", exclude_withdrawal=exclude_withdrawal)
        surplus = min(surplus, earned) - reserved
    return max(Decimal(0), surplus)


async def available_shares(db: Database, position: PositionRecord) -> Decimal:
    orders = await db.list_orders(position.mode, statuses=ACTIVE, limit=-1)
    return decimal(position.shares) - sum(
        decimal(o["requested_size"]) - decimal(o["filled_size"])
        for o in orders
        if o["position_id"] == position.id and o["side"] == "SELL"
    )


async def canary_entry_issue(
    db: Database,
    settings: Settings,
    orders: list[OrderRecord],
) -> str:
    """Check the same loss budget at reservation and after asynchronous signing."""
    mode = TradingMode.CANARY
    if len(orders) != settings.canary_max_open_positions:
        return "canary_max_open_positions"
    order = orders[0]
    metrics = await db.get_daily_nav_risk_metrics(mode)
    if not metrics["has_checkpoint"]:
        return "canary_nav_unverified"
    nav = metrics["current_nav_usd"]
    cash = (await db.get_account(mode))["cash_usd"]
    if not 0 < nav <= settings.canary_max_bankroll_usd or cash > settings.canary_max_bankroll_usd:
        return "canary_max_bankroll_usd"
    positions = await db.list_positions(mode, status="open")
    working = sum(
        row["side"] == "BUY" and row["id"] != order.id
        for row in await db.list_orders(mode, statuses=ACTIVE, limit=-1)
    )
    if positions or working:
        return "canary_max_open_positions"
    if metrics["daily_pnl_usd"] <= -settings.daily_loss_limit(nav):
        return "daily_loss_limit_reached"
    if metrics["peak_drawdown_usd"] >= settings.canary_max_drawdown_usd:
        return "canary_max_drawdown_usd"
    limit = settings.canary_order_risk_limit(
        current_nav_usd=nav,
        daily_pnl_usd=metrics["daily_pnl_usd"],
        peak_drawdown_usd=metrics["peak_drawdown_usd"],
        open_positions=len(positions),
        working_orders=working,
    )
    spend = decimal(order.reserved_usd)
    if not 0 < decimal(order.requested_size) * decimal(order.price) <= spend <= decimal(limit):
        return "canary_max_order_risk_usd"
    if spend > decimal(min(nav, cash)) * decimal(settings.max_factor_exposure_pct):
        return "max_factor_exposure_pct"
    return ""


async def _buy_limit(
    db: Database,
    settings: Settings,
    market: MarketCandidate,
    orders: list[OrderRecord],
    wrappable: Decimal,
) -> str:
    """Recheck aggregate commitments while the transaction owns the ledger."""
    mode = settings.trading_mode
    if await db.is_market_blocked(market.market_id, mode):
        return "market_blocked"
    spend = sum(decimal(o.reserved_usd) for o in orders)
    cash = decimal((await db.get_account(mode))["cash_usd"])
    if settings.can_auto_wrap:
        cash += max(Decimal(0), wrappable - await pending_cash(db, mode, "USDC.e"))
    if spend > cash - await pending_cash(db, mode):
        return "insufficient_cash"
    positions = await db.list_positions(mode, status="open")
    equity = cash + sum(decimal(p["shares"]) * decimal(p["current_bid"]) for p in positions)
    if mode != TradingMode.CANARY and await db.daily_pnl_usd(mode) <= -settings.daily_loss_limit(
        float(equity)
    ):
        return "daily_loss_limit_reached"
    if mode == TradingMode.CANARY:
        issue = await canary_entry_issue(db, settings, orders)
        if issue:
            return issue
    if spend > decimal(settings.max_trade_usd):
        return "max_trade_usd"
    rows = await db.exposure_rows(mode)
    if settings.max_position_usd:
        for token_id in {order.token_id for order in orders}:
            committed = sum(decimal(r["cost_basis_usd"]) for r in rows if r["token_id"] == token_id)
            reserved = sum(decimal(o.reserved_usd) for o in orders if o.token_id == token_id)
            if committed + reserved > decimal(settings.max_position_usd):
                return "max_position_usd"
    for reason, key, value, cap in (
        (
            "max_market_exposure_usd",
            "market_id",
            market.market_id,
            decimal(settings.max_market_exposure_usd),
        ),
        (
            "max_event_exposure_usd",
            "event_id",
            market.event_id,
            decimal(settings.max_event_exposure_usd),
        ),
        (
            "max_category_exposure_pct",
            "category",
            market.category,
            equity * decimal(settings.max_category_exposure_pct),
        ),
        (
            "max_factor_exposure_pct",
            "risk_factor",
            market.risk_factor or "general",
            equity * decimal(settings.max_factor_exposure_pct),
        ),
        ("max_total_exposure_pct", None, None, equity * decimal(settings.max_total_exposure_pct)),
    ):
        if key and not value:
            continue
        existing = sum(
            decimal(row["cost_basis_usd"]) for row in rows if key is None or row[key] == value
        )
        if spend + existing > cap:
            return reason
    return ""


async def real_entry_issue(
    db: Database, settings: Settings, readiness: AccountReadiness | None, *, check_state: bool = True,
) -> str:
    # Imported here because the strategy package also uses execution for order accounting.
    from polybot.strategy.promotion import may_increase_risk

    allowed, reasons, _ = await may_increase_risk(
        db, settings, account_readiness=readiness, check_engine_state=check_state,
    )
    return "" if allowed else reasons[0]


async def reserve_orders(
    db: Database,
    orders: list[OrderRecord],
    market: MarketCandidate,
    settings: Settings,
    *,
    wrappable: Decimal = Decimal(0),
    readiness: AccountReadiness | None = None,
) -> bool:
    """Caller owns db.write_tx(). Both FOK legs reserve together, before signing or POST."""
    if not db.conn.in_transaction:
        raise RuntimeError("Order reservation requires a write transaction")
    mode = settings.trading_mode
    if not orders or any(order.mode != mode or order.side != orders[0].side for order in orders):
        raise ValueError("mode_mismatch")
    previous = [await find_order(db, mode, intent=o.client_intent_id) for o in orders]
    if any(previous):
        if not all(previous):
            raise ValueError("incomplete_duplicate_pair")
        for order, old in zip(orders, previous, strict=True):
            if (
                any(
                    getattr(order, key) != getattr(old, key)
                    for key in (
                        "market_id",
                        "condition_id",
                        "token_id",
                        "outcome",
                        "side",
                        "price",
                        "requested_size",
                        "order_type",
                        "post_only",
                        "pair_id",
                        "settlement_route",
                    )
                )
                or order.side == "SELL"
                and order.position_id != old.position_id
            ):
                raise ValueError("intent_reused_for_different_order")
        orders[:] = previous
        return False
    reason = ""
    if not can_submit((await db.get_engine_state())["state"], mode, orders[0].side):
        reason = "engine_not_running"
    elif orders[0].side == OrderSide.BUY:
        reason = await _buy_limit(db, settings, market, orders, wrappable)
        if not reason and mode.uses_real_funds:
            reason = await real_entry_issue(db, settings, readiness)
    for order in orders:
        if order.side == "SELL":
            row = await db.get_position(order.position_id)
            if (
                not row
                or row["mode"] != mode
                or row["status"] != "open"
                or any(
                    row[key] != getattr(order, key)
                    for key in (
                        "market_id",
                        "condition_id",
                        "outcome",
                        "token_id",
                        "protocol_version",
                        "settlement_route",
                    )
                )
            ):
                raise ValueError("invalid_sell_position")
            pos = PositionRecord.model_validate(row)
            if pos.pair_id and pos.pair_id != order.pair_id:
                raise ValueError("cannot_split_matched_pair")
            if await available_shares(db, pos) < decimal(order.requested_size):
                reason = "insufficient_shares"
    for order in orders:
        if reason:
            order.status, order.reason, order.reserved_usd = "rejected", reason, 0
        await insert(db.conn, order)
        if not reason:
            # The intent must remain executable after a restart or a Gamma metadata change.
            await db.conn.execute(
                "INSERT INTO runtime_settings VALUES(?,?,?)",
                (
                    context_key(order),
                    json.dumps({"market": market.model_dump(mode="json")}),
                    utc_now().isoformat(),
                ),
            )
    return not reason


async def save_order(
    conn: aiosqlite.Connection, order: OrderRecord, status: str, reason: str = ""
) -> None:
    order.status, order.reason, order.updated_at = status, reason, utc_now()
    if status not in ACTIVE:
        order.reserved_usd = 0
        if not order.mode.uses_real_funds:
            await conn.execute("DELETE FROM runtime_settings WHERE key=?", (context_key(order),))
    cur = await conn.execute(
        """UPDATE orders SET status=?, reason=?, exchange_order_id=?, filled_size=?, fee_usd=?,
           reserved_usd=?, updated_at=? WHERE id=? AND mode=?""",
        (
            status,
            reason,
            order.exchange_order_id,
            order.filled_size,
            order.fee_usd,
            order.reserved_usd,
            order.updated_at.isoformat(),
            order.id,
            order.mode,
        ),
    )
    if cur.rowcount != 1:
        raise RuntimeError("missing_order_intent")


async def reduce_position(
    conn: aiosqlite.Connection,
    pos: PositionRecord,
    qty: Decimal,
    proceeds: Decimal,
    fee: Decimal,
    status: str,
) -> None:
    shares = decimal(pos.shares)
    if not 0 < qty <= shares or pos.status != "open":
        raise ValueError("insufficient_position")
    cost = decimal(pos.cost_basis_usd)
    allocated = cost * qty / shares
    closed = qty == shares
    now = utc_now().isoformat()
    cur = await conn.execute(
        """UPDATE positions SET status=?, shares=?, cost_basis_usd=?, fees_paid_usd=?,
           realized_pnl_usd=?, marked_at=?, closed_at=? WHERE id=? AND mode=? AND status='open'
           AND shares=?""",
        (
            status if closed else "open",
            float(shares - qty),
            float(cost - allocated),
            float(decimal(pos.fees_paid_usd) + fee),
            float(decimal(pos.realized_pnl_usd) + proceeds - fee - allocated),
            now,
            now if closed else None,
            pos.id,
            pos.mode,
            pos.shares,
        ),
    )
    if cur.rowcount != 1:
        raise RuntimeError("position_changed")


async def book_fill(
    db: Database,
    order: OrderRecord,
    market: MarketCandidate,
    qty: Decimal,
    notional: Decimal,
    fee: Decimal,
    *,
    current_bid: float = 0,
    slippage: float = 0,
) -> None:
    """Apply an incremental confirmed fill inside the same transaction as its order update."""
    if qty <= 0 or notional <= 0 or notional >= qty or fee < 0:
        raise ValueError("invalid_fill")
    conn = db.conn
    row = await db.get_position(order.position_id)
    if row and (
        row["mode"] != order.mode or row["token_id"] != order.token_id or row["status"] != "open"
    ):
        raise ValueError("position_identity_changed")
    old = PositionRecord.model_validate(row) if row else None
    cash = decimal((await db.get_account(order.mode))["cash_usd"])
    if order.side == OrderSide.BUY:
        if notional > decimal(order.price) * qty:
            raise ValueError("fill_above_price_cap")
        if old is None:
            pos = PositionRecord(
                id=order.position_id,
                mode=order.mode,
                market_id=order.market_id,
                condition_id=order.condition_id,
                protocol_version=order.protocol_version,
                settlement_route=order.settlement_route,
                event_id=market.event_id,
                event_title=market.event_title,
                category=market.category,
                risk_factor=order.risk_factor,
                market_slug=market.slug,
                end_date=market.end_date,
                question=market.question,
                outcome=order.outcome,
                token_id=order.token_id,
                position_id_v2=order.token_id if order.protocol_version == "v2" else None,
                strategy="arb" if order.pair_id else "ai",
                pair_id=order.pair_id,
                decision_id=order.decision_id,
                shares=float(qty),
                avg_entry_price=float(notional / qty),
                current_bid=current_bid,
                cost_basis_usd=float(notional + fee),
                fees_paid_usd=float(fee),
                entry_slippage_bps=slippage,
            )
            await insert(conn, pos)
        else:
            size = decimal(old.shares) + qty
            average = (decimal(old.shares) * decimal(old.avg_entry_price) + notional) / size
            await conn.execute(
                """UPDATE positions SET shares=?, avg_entry_price=?, cost_basis_usd=?,
                   fees_paid_usd=?, marked_at=? WHERE id=? AND mode=?""",
                (
                    float(size),
                    float(average),
                    float(decimal(old.cost_basis_usd) + notional + fee),
                    float(decimal(old.fees_paid_usd) + fee),
                    utc_now().isoformat(),
                    old.id,
                    old.mode,
                ),
            )
        cash -= notional + fee
        order.reserved_usd = float(max(Decimal(0), decimal(order.reserved_usd) - notional - fee))
    else:
        if old is None or notional < decimal(order.price) * qty:
            raise ValueError("unknown_position_or_fill_below_floor")
        await reduce_position(conn, old, qty, notional, fee, "closed")
        cash += notional - fee
    if not order.mode.uses_real_funds and cash < 0:
        raise ValueError("insufficient_cash")
    await conn.execute(
        "UPDATE accounts SET cash_usd=?, updated_at=? WHERE mode=?",
        (float(cash), utc_now().isoformat(), order.mode),
    )
    order.filled_size = float(decimal(order.filled_size) + qty)
    order.fee_usd = float(decimal(order.fee_usd) + fee)


async def pair_inventory(
    db: Database, pair_id: str
) -> tuple[list[OrderRecord], list[PositionRecord], Decimal]:
    rows = await db.conn.execute_fetchall(
        "SELECT * FROM orders WHERE mode='live' AND pair_id=? ORDER BY created_at", (pair_id,)
    )
    orders = [OrderRecord.model_validate(dict(row)) for row in rows]
    rows = await db.conn.execute_fetchall(
        "SELECT * FROM positions WHERE mode='live' AND status='open' AND pair_id=?", (pair_id,)
    )
    held = [PositionRecord.model_validate(dict(row)) for row in rows]
    delta = sum(
        (decimal(pos.shares) * (1 if pos.outcome == "YES" else -1) for pos in held), Decimal(0)
    )
    return orders, held, delta


async def freeze_pair(db: Database, pair_id: str, reason: str) -> None:
    """Persist the alert and pause together, without downgrading an emergency Stop."""
    async with db.write_tx() as conn:
        orders, held, delta = await pair_inventory(db, pair_id)
        payload = dict(
            pair_id=pair_id,
            reason=reason,
            yes_minus_no=str(delta),
            orders=[
                dict(
                    id=o.id,
                    exchange_id=o.exchange_order_id,
                    status=o.status,
                    outcome=o.outcome,
                    filled=o.filled_size,
                )
                for o in orders
            ],
            positions={p.id: p.shares for p in held},
        )
        now = utc_now().isoformat()
        await conn.execute(
            """INSERT OR IGNORE INTO action_requests
               (id,mode,kind,title,payload_json,status,created_at)
               VALUES (?,'live','UNMATCHED_ARB_LEG','Review unmatched arbitrage exposure',?,'open',?)""",
            (f"live:unmatched:{pair_id}", json.dumps(payload), now),
        )
        if (await db.get_engine_state())["state"] == "running":
            await conn.execute(
                "UPDATE runtime_settings SET value_json=?,updated_at=? WHERE key='engine_state'",
                (
                    json.dumps(dict(state="paused", reason="UNMATCHED_ARB_LEG", resumes_at=None)),
                    now,
                ),
            )
