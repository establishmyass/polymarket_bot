"""Replay-safe account reconciliation. The exchange owns trade finality, SQLite owns intents."""

import asyncio
import json
from collections import defaultdict
from dataclasses import dataclass
from decimal import Decimal

from polymarket import AsyncSecureClient, ClobTrade

from polybot.db import Database
from polybot.models import (
    MarketCandidate,
    OrderRecord,
    TradingMode,
    WalletBalances,
    WalletType,
    utc_now,
)
from polybot.polymarket.book import condition_key, decimal, fee_usd
from polybot.polymarket.execution import ACTIVE, CANCELLABLE, book_fill, context_key, save_order
from polybot.polymarket.wallet_chain import EXCHANGES, SCALE, WalletChain

LIVE = TradingMode.LIVE


@dataclass
class Reconciliation:
    balances: WalletBalances
    issues: set[str]
    has_allowance: bool


async def _all(paginator) -> list:
    rows = []
    async for page in paginator:
        if page.limit_reached:
            raise RuntimeError("Incomplete exchange pagination")
        rows.extend(page.items)
    return rows


async def cancel_owned_orders(
    db: Database, client: AsyncSecureClient | None, *, order_ids: set[str] | None = None
) -> dict[str, list[str]]:
    owned = [
        OrderRecord.model_validate(row)
        for row in await db.list_orders(LIVE, statuses=CANCELLABLE, limit=-1)
        if order_ids is None or row["id"] in order_ids
    ]
    requested = [o.exchange_order_id for o in owned if o.exchange_order_id]
    confirmed = set()
    if requested and client:
        try:
            async with asyncio.timeout(10):
                reply = await client.cancel_orders(order_ids=requested)
                confirmed = (
                    set(reply.canceled).intersection(requested).difference(reply.not_canceled)
                )
        except Exception:
            pass
    report = {"cancelled": [], "not_cancelled": []}
    async with db.write_tx() as conn:
        for order in owned:
            if order.exchange_order_id in confirmed:
                report["cancelled"].append(order.exchange_order_id)
                # A cancellation can race a fill. Release reservations only after reconciliation.
                await save_order(conn, order, "cancelling")
            else:
                report["not_cancelled"].append(order.exchange_order_id or order.id)
    return report


def _allocations(trades: list[ClobTrade], holder: str, issues: set[str]) -> dict:
    by_order = defaultdict(dict)
    seen = {}
    for trade in trades:
        if trade.id in seen:
            if seen[trade.id] != trade:
                issues.add("conflicting_trade_pages")
            continue
        seen[trade.id] = trade
        if trade.status not in ("CONFIRMED", "FAILED"):
            issues.add("unsettled_trade")
        if trade.trader_side == "TAKER":
            by_order[trade.taker_order_id][trade.id] = (trade, trade, decimal(trade.size))
        else:
            for leg in trade.maker_orders:
                if leg.maker_address.lower() == holder.lower():
                    by_order[leg.order_id][trade.id] = (trade, leg, decimal(leg.matched_amount))
    return by_order


async def save_context(db: Database, order: OrderRecord, context: dict) -> None:
    cur = await db.conn.execute(
        "UPDATE runtime_settings SET value_json=?,updated_at=? WHERE key=?",
        (json.dumps(context), utc_now().isoformat(), context_key(order)),
    )
    if cur.rowcount != 1:
        raise RuntimeError("Missing live order context")


async def _apply_order(
    db: Database, order: OrderRecord, trades: dict, remote, issues: set[str]
) -> None:
    if order.status == "pending" and not order.exchange_order_id:
        await save_order(db.conn, order, "rejected", "interrupted_before_post")
        return
    context = await db.get_runtime_setting(context_key(order))
    if not context:
        issues.add("missing_order_context")
        return
    fills = context.setdefault("fills", {})
    if order.status not in ACTIVE and trades.keys() <= fills.keys() and remote is None:
        return
    market = MarketCandidate.model_validate(context["market"])
    pending = failed = False
    for tid, (trade, leg, qty) in trades.items():
        if (
            leg.asset_id != order.token_id
            or leg.side != order.side
            or condition_key(trade.condition_id) != condition_key(order.condition_id)
        ):
            raise RuntimeError("Inconsistent trade identity")
        if trade.status == "FAILED":
            failed = True
        elif trade.status != "CONFIRMED":
            pending = True
        elif tid not in fills:
            price = decimal(leg.price)
            fee = fee_usd(qty, price, market.fee_schedule, post_only=trade.trader_side == "MAKER")
            # A late fill may arrive after the cancellation released its reservation.
            already_paid = sum(decimal(f["qty"]) * decimal(f["price"]) for f in fills.values())
            if (
                order.side == "BUY"
                and qty * price + already_paid
                > decimal(order.requested_size) * decimal(order.price)
                or order.side == "SELL"
                and qty + decimal(order.filled_size) > decimal(order.requested_size)
            ):
                raise RuntimeError("Fill exceeded original intent")
            await book_fill(db, order, market, qty, qty * price, fee, current_bid=float(price))
            fills[tid] = {
                "qty": str(qty),
                "price": str(price),
                "fee": str(fee),
                "fee_rate_bps": str(leg.fee_rate_bps),
            }
    await save_context(db, order, context)
    reason = ""
    if remote:
        if (
            remote.id != order.exchange_order_id
            or remote.maker_address.lower() != context["holder"].lower()
            or remote.asset_id != order.token_id
            or remote.side != order.side
            or condition_key(remote.condition_id) != condition_key(order.condition_id)
            or decimal(remote.price) != decimal(order.price)
            or decimal(remote.original_size) != decimal(order.requested_size)
        ):
            raise RuntimeError("Unexpected exchange order identity")
        exchange_status = remote.status.upper().removeprefix("ORDER_STATUS_")
        if pending or decimal(remote.size_matched) != decimal(order.filled_size):
            status = "quarantined"
            reason = "unexpected_open_quantity"
        elif exchange_status in ("CANCELED", "CANCELLED", "EXPIRED", "CANCELED_MARKET_RESOLVED"):
            status = "cancelled"
        elif (
            exchange_status == "LIVE"
            and order.order_type == "GTC"
            and order.status != "cancelling"
            and not failed
        ):
            status = "partial" if order.filled_size else "open"
        elif exchange_status == "MATCHED" and order.filled_size:
            status = "filled"
        else:
            status = "quarantined"
            reason = "unverified_exchange_status"
    elif pending or (not failed and set(context.get("trade_ids", ())) - fills.keys()):
        status = "matched"
    elif failed:
        status = "failed"
        reason = "trade_failed"
    elif order.status == "cancelling":
        status = "cancelled"
    elif order.filled_size and (
        decimal(order.filled_size) >= decimal(order.requested_size)
        or (
            order.order_type == "FOK"
            and decimal(order.filled_size) == decimal(context.get("matched", 0))
        )
    ):
        status = "filled"
    elif order.status in ("cancelled", "failed", "rejected"):
        status = order.status
    else:
        status = "quarantined"
        reason = "unverified_order_outcome"
    if status in ("quarantined", "matched"):
        issues.add("unsettled_order")
    await save_order(db.conn, order, status, reason)


async def reconcile_account(
    db: Database, client: AsyncSecureClient, wallet: WalletChain
) -> Reconciliation:
    await wallet.reconcile_pending()
    holder = wallet.holder
    opens, trades, positions, balances, collateral = await asyncio.gather(
        _all(client.list_open_orders()),
        _all(client.list_account_trades()),
        _all(client.list_positions(user=holder, full_history=True, include_archived=True)),
        wallet.get_balances(),
        client.get_balance_allowance(asset_type="COLLATERAL"),
    )
    if wallet.wallet_type == WalletType.DEPOSIT_WALLET:
        opens += await _all(client.list_wallet_open_orders())
    issues = set()
    remote = {o.id: o for o in opens}
    trades_by_order = _allocations(trades, holder, issues)
    # A disappeared order may have expired while offline. Absence alone is not a cancellation.
    for row in await db.list_orders(LIVE, statuses=CANCELLABLE, limit=-1):
        oid = row["exchange_order_id"]
        if oid and oid not in remote and row["status"] != "cancelling":
            try:
                remote[oid] = await client.get_order(order_id=oid)
            except Exception:
                continue
    if collateral.balance != decimal(balances.pusd) * SCALE:
        issues.add("collateral_mismatch")
    observed = {}
    for pos in positions:
        if pos.wallet.lower() != holder.lower():
            raise RuntimeError("Exchange returned another wallet's holdings")
        if pos.current_size:
            key = (condition_key(pos.condition_id), pos.asset_id)
            if key in observed and observed[key] != pos.current_size:
                issues.add("conflicting_position_pages")
            observed[key] = decimal(pos.current_size)
    async with db.write_tx() as conn:
        orders = [OrderRecord.model_validate(row) for row in await db.list_orders(LIVE, limit=-1)]
        owned = {o.exchange_order_id for o in orders if o.exchange_order_id}
        if remote.keys() - owned:
            issues.add("unowned_open_order")
        for order in orders:
            oid = order.exchange_order_id
            if order.status in ACTIVE or oid in trades_by_order or oid in remote:
                await _apply_order(db, order, trades_by_order.get(oid, {}), remote.get(oid), issues)
        held = defaultdict(Decimal)
        for pos in await db.list_positions(LIVE, status="open"):
            held[condition_key(pos["condition_id"]), pos["token_id"]] += decimal(pos["shares"])
        if dict(held) != observed:
            issues.add("position_mismatch")
        required = defaultdict(Decimal)
        for row in await db.list_orders(LIVE, statuses=ACTIVE, limit=-1):
            if row["side"] == "BUY":
                required[EXCHANGES[row["settlement_route"]].lower()] += (
                    decimal(row["reserved_usd"]) * SCALE
                )
        allowances = {k.lower(): v for k, v in collateral.allowances.items()}
        if sum(required.values()) > collateral.balance or any(
            allowances.get(k, 0) < v for k, v in required.items()
        ):
            issues.add("insufficient_reservation")
        await conn.execute(
            """UPDATE accounts SET cash_usd=?,updated_at=?,
               initial_balance_usd=CASE WHEN initial_balance_usd=0 THEN ? ELSE initial_balance_usd END,
               profit_baseline_usd=CASE WHEN initial_balance_usd=0 THEN ? ELSE profit_baseline_usd END
               WHERE mode='live'""",
            (balances.pusd, utc_now().isoformat(), balances.pusd, balances.pusd),
        )
    authorized = any(allowances.get(s.lower(), 0) > 0 for s in EXCHANGES.values())
    return Reconciliation(balances, issues, authorized)
