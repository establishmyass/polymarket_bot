"""Replay-safe account reconciliation. The exchange owns trade finality, SQLite owns intents."""

import asyncio
import json
from collections import defaultdict
from dataclasses import dataclass
from decimal import Decimal

from polymarket import AsyncSecureClient, ClobTrade
from polymarket.calls import MAX_UINT256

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
    db: Database,
    client: AsyncSecureClient | None,
    *,
    order_ids: set[str] | None = None,
    mode: TradingMode = TradingMode.LIVE,
) -> dict[str, list[str]]:
    owned = [
        OrderRecord.model_validate(row)
        for row in await db.list_orders(mode, statuses=CANCELLABLE, limit=-1)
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


def _allocations(trades: list[ClobTrade], holder: str) -> dict:
    by_order = defaultdict(dict)
    for trade in trades:
        if trade.trader_side == "TAKER":
            legs = [(trade.taker_order_id, trade, decimal(trade.size))]
        else:
            legs = [
                (leg.order_id, leg, decimal(leg.matched_amount))
                for leg in trade.maker_orders
                if leg.maker_address.lower() == holder.lower()
            ]
        for oid, leg, qty in legs:
            previous = by_order[oid].get(trade.id)
            if previous:
                prior, old, amount = previous
                if (
                    prior.condition_id,
                    prior.trader_side,
                    old.asset_id,
                    old.side,
                    old.price,
                    amount,
                ) != (
                    trade.condition_id,
                    trade.trader_side,
                    leg.asset_id,
                    leg.side,
                    leg.price,
                    qty,
                ):
                    raise ValueError("Conflicting trade allocations")
                if prior.status == "CONFIRMED" and trade.status != "CONFIRMED":
                    continue
            by_order[oid][trade.id] = (trade, leg, qty)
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
    already_settled = (
        order.status not in ACTIVE and trades.keys() <= fills.keys() and remote is None
    )
    market = MarketCandidate.model_validate(context["market"])
    pending = failed = False
    updated = False
    for tid, (trade, leg, qty) in trades.items():
        if (
            leg.asset_id != order.token_id
            or leg.side != order.side
            or condition_key(trade.condition_id) != condition_key(order.condition_id)
        ):
            raise RuntimeError("Inconsistent trade identity")
        tx_hash = getattr(trade, "transaction_hash", None)
        if tid in fills:
            fill = fills[tid]
            if qty != decimal(fill["qty"]) or decimal(leg.price) != decimal(fill["price"]):
                raise RuntimeError("Confirmed trade allocation changed")
            if trade.status == "CONFIRMED" and tx_hash and tx_hash != fill.get("tx_hash"):
                fill["tx_hash"] = tx_hash
                updated = True
            continue
        if trade.status == "FAILED":
            failed = True
        elif trade.status != "CONFIRMED":
            pending = True
        else:
            price = decimal(leg.price)
            fee = fee_usd(qty, price, market.fee_schedule, post_only=trade.trader_side == "MAKER")
            fee += (
                qty
                * price
                * decimal(context.get("builder_fee_rates", {}).get(trade.trader_side, 0))
            )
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
                "tx_hash": tx_hash,
            }
            updated = True
    unseen = trades.keys() - set(context.get("trade_ids", ()))
    if unseen:
        context.setdefault("trade_ids", []).extend(sorted(unseen))
        updated = True
    if updated:
        await save_context(db, order, context)
    if already_settled:
        return
    pending = pending or bool(set(context.get("trade_ids", ())) - fills.keys())
    reason = ""
    if failed:
        # NEX can reverse FAILED to CONFIRMED. Keep both the cash and the leg reserved.
        status, reason = "quarantined", "trade_failed_pending_confirmation"
    elif remote:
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
            exchange_status == "LIVE" and order.order_type == "GTC" and order.status != "cancelling"
        ):
            status = "partial" if order.filled_size else "open"
        elif exchange_status == "MATCHED" and order.filled_size:
            status = "filled"
        else:
            status = "quarantined"
            reason = "unverified_exchange_status"
    elif pending:
        status = "matched"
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
    holder, mode = wallet.holder, wallet.mode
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
    trades_by_order = _allocations(trades, holder)
    # A disappeared order may have expired while offline. Absence alone is not a cancellation.
    for row in await db.list_orders(mode, statuses=CANCELLABLE, limit=-1):
        oid = row["exchange_order_id"]
        if oid and oid not in remote and row["status"] != "cancelling":
            try:
                remote[oid] = await client.get_order(order_id=oid)
            except Exception:
                continue
    if collateral.balance != decimal(balances.pusd) * SCALE:
        issues.add("collateral_mismatch")
    allowances = {k.lower(): v for k, v in collateral.allowances.items()}
    authorized = any(allowances.get(s.lower(), 0) == MAX_UINT256 for s in EXCHANGES.values())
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
        bound = await db.get_runtime_setting("live_holder")
        if bound and bound.lower() != holder.lower():
            raise PermissionError("Live ledger belongs to another holder")
        orders = [OrderRecord.model_validate(row) for row in await db.list_orders(mode, limit=-1)]
        owned = {o.exchange_order_id for o in orders if o.exchange_order_id}
        if any(
            trade.status != "CONFIRMED"
            for oid in trades_by_order.keys() - owned
            for trade, _, _ in trades_by_order[oid].values()
        ):
            issues.add("unsettled_trade")
        if not bound:
            # Stage opening cash with the holder. A trial may still fail gas, grants or mode checks.
            if orders or await db.list_positions(mode):
                issues.add("unbound_ledger")
            if remote:
                issues.add("unowned_open_order")
            if observed:
                issues.add("position_mismatch")
            return Reconciliation(balances, issues, authorized)
        if remote.keys() - owned:
            issues.add("unowned_open_order")
        for order in orders:
            oid = order.exchange_order_id
            if order.status in ACTIVE or oid in trades_by_order or oid in remote:
                await _apply_order(db, order, trades_by_order.get(oid, {}), remote.get(oid), issues)
        held = defaultdict(Decimal)
        positions = await db.list_positions(mode, status="open")
        for pos in positions:
            held[condition_key(pos["condition_id"]), pos["token_id"]] += decimal(pos["shares"])
        if dict(held) != observed:
            issues.add("position_mismatch")
        required = defaultdict(Decimal)
        for row in await db.list_orders(mode, statuses=ACTIVE, limit=-1):
            if row["side"] == "BUY":
                required[EXCHANGES[row["settlement_route"]].lower()] += (
                    decimal(row["reserved_usd"]) * SCALE
                )
        if sum(required.values()) > collateral.balance or any(
            allowances.get(k, 0) != MAX_UINT256 for k in required
        ):
            issues.add("insufficient_reservation")
        account = await db.get_account(mode)
        await conn.execute(
            """UPDATE accounts SET cash_usd=?,updated_at=?,
               initial_balance_usd=CASE WHEN initial_balance_usd=0 THEN ? ELSE initial_balance_usd END,
               profit_baseline_usd=CASE WHEN initial_balance_usd=0 THEN ? ELSE profit_baseline_usd END
               WHERE mode=?""",
            (balances.pusd, utc_now().isoformat(), balances.pusd, balances.pusd, mode),
        )
        if mode == TradingMode.CANARY and not issues:
            prior = await conn.execute_fetchall(
                "SELECT ledger_flows_usd FROM nav_checkpoints WHERE mode=? ORDER BY utc_date DESC LIMIT 1",
                (mode,),
            )
            nav = balances.pusd + sum(p["shares"] * p["current_bid"] for p in positions)
            # Unexplained credits must not expand the day's loss budget. Debits count as loss.
            flows = account["net_flows_usd"]
            if prior and balances.pusd > account["cash_usd"]:
                flows += balances.pusd - account["cash_usd"]
                await conn.execute(
                    "UPDATE accounts SET net_flows_usd=? WHERE mode=?", (flows, mode)
                )
            await db.record_nav_checkpoint(mode, nav, flows - prior[0][0] if prior else 0)
    return Reconciliation(balances, issues, authorized)
