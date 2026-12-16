"""Full-set merges and final payouts through the position's original ledger."""

import hashlib
import json
from decimal import Decimal
from typing import Literal

from polymarket.calls import (
    TransactionCall,
    ctf_merge_positions_call,
    ctf_redeem_positions_call,
    router_merge_call,
    router_redeem_call,
)

from polybot.db import Database
from polybot.models import MarketCandidate, OutcomeSide, PositionRecord, TradingMode, utc_now
from polybot.polymarket.book import Number, decimal
from polybot.polymarket.discovery import asset_id, validate_identity
from polybot.polymarket.execution import ACTIVE, reduce_position
from polybot.polymarket.wallet_chain import (
    ADAPTERS,
    CTF,
    POSITION_MANAGER,
    PUSD,
    ROUTER,
    SCALE,
    WalletChain,
    ledger,
    raw_units,
)

type Operation = Literal["merge", "redeem"]


def settlement_call(
    market: MarketCandidate,
    kind: Operation,
    units: int,
    *,
    outcome: OutcomeSide | str | None = None,
) -> TransactionCall:
    validate_identity(market)
    if kind not in ("merge", "redeem") or units <= 0:
        raise ValueError("Invalid settlement operation")
    condition = market.condition_id
    if market.protocol_version == "v2":
        if kind == "merge":
            return router_merge_call(router=ROUTER, condition_id=condition, amount=units)
        return router_redeem_call(
            router=ROUTER,
            condition_id=condition,
            outcome_index=int(OutcomeSide(outcome) == OutcomeSide.NO),
            amount=units,
        )
    adapter = ADAPTERS[market.settlement_route]
    if kind == "merge":
        return ctf_merge_positions_call(
            target=adapter, collateral=PUSD, condition_id=condition, amount=units
        )
    return ctf_redeem_positions_call(ctf=adapter, collateral=PUSD, condition_id=condition)


async def book_settlement(db: Database, mode: TradingMode, kind: Operation, meta: dict) -> None:
    """Called within paper settlement or the atomic journal finalization transaction."""
    if sum(lot["proceeds"] for lot in meta["lots"]) != meta["received_units"]:
        raise RuntimeError("Settlement proceeds do not match receipt")
    for lot in meta["lots"]:
        row = await db.get_position(lot["id"])
        if not row or row["mode"] != mode or raw_units(row["shares"]) != lot["before"]:
            raise RuntimeError("Settlement position changed. Review required.")
        await reduce_position(
            db.conn,
            PositionRecord.model_validate(row),
            Decimal(lot["qty"]) / SCALE,
            Decimal(lot["proceeds"]) / SCALE,
            Decimal(0),
            "merged" if kind == "merge" else "redeemed",
        )
    cash = (
        decimal((await db.get_account(mode))["cash_usd"]) + Decimal(meta["received_units"]) / SCALE
    )
    await db.conn.execute(
        "UPDATE accounts SET cash_usd=?,updated_at=? WHERE mode=?",
        (float(cash), utc_now().isoformat(), mode),
    )


async def _payout(
    wallet: WalletChain | None, market: MarketCandidate, side: OutcomeSide, qty: int
) -> int:
    if wallet is None:
        if (market.yes_price, market.no_price) not in ((1, 0), (0, 1), (0.5, 0.5)):
            raise ValueError("Unverified final payout")
        return int(qty * decimal(market.yes_price if side == "YES" else market.no_price))
    if market.protocol_version == "v2":
        return await wallet.read_uint(
            POSITION_MANAGER,
            "getPayout(uint256,uint256)",
            int(asset_id(market, side)),
            qty,
            block="finalized",
        )
    condition = bytes.fromhex(market.condition_id[2:])
    denominator = await wallet.read_uint(
        CTF, "payoutDenominator(bytes32)", condition, block="finalized"
    )
    numerator = await wallet.read_uint(
        CTF, "payoutNumerators(bytes32,uint256)", condition, int(side == "NO"), block="finalized"
    )
    if not denominator or numerator > denominator:
        raise ValueError("No final conditional token payout")
    return qty * numerator // denominator


async def settle(
    db: Database,
    mode: TradingMode,
    market: MarketCandidate,
    kind: Operation,
    *,
    shares: Number | None = None,
    pair_id: str | None = None,
    wallet: WalletChain | None = None,
    allow_operator_approvals: bool = False,
) -> Decimal:
    validate_identity(market)
    mode = TradingMode(mode)
    if (
        mode.uses_real_funds != (wallet is not None)
        or wallet
        and (wallet.db is not db or wallet.mode != mode)
    ):
        raise PermissionError("Settlement mode mismatch")
    if kind == "redeem":
        if (
            market.resolution_status not in ("settled", "resolved")
            or shares is not None
            or pair_id is not None
        ):
            raise ValueError("Redemption requires a final resolution and all holdings")
    elif (
        kind != "merge"
        or market.is_augmented_placeholder
        or market.is_other_or_placeholder
        or market.resolution_status in ("settled", "resolved")
    ):
        raise ValueError("Cannot merge these positions")
    if wallet:
        wallet.require_sender()
    async with wallet.lock if wallet else db.write_tx():
        all_positions = [
            PositionRecord.model_validate(p)
            for p in await db.list_positions(mode, status="open")
            if p["condition_id"] == market.condition_id
            and p["protocol_version"] == market.protocol_version
        ]
        selected = [p for p in all_positions if pair_id is None or pair_id == p.pair_id]
        if not selected:
            return Decimal(0)
        for pos in all_positions:
            if (
                pos.market_id != market.market_id
                or pos.settlement_route != market.settlement_route
                or pos.token_id != asset_id(market, pos.outcome)
                or market.protocol_version == "v2"
                and pos.position_id_v2 != pos.token_id
            ):
                raise ValueError("Inconsistent settlement ledger")
        if any(
            o["condition_id"] == market.condition_id
            for o in await db.list_orders(mode, statuses=ACTIVE, limit=-1)
        ):
            raise RuntimeError("Open orders still reserve these positions")
        sizes = {
            side: sum(raw_units(p.shares) for p in selected if p.outcome == side)
            for side in OutcomeSide
        }
        if kind == "merge":
            qty = min(sizes.values()) if shares is None else raw_units(shares)
            if qty > min(sizes.values()):
                raise ValueError("Insufficient matched positions")
            if not qty:
                return Decimal(0)
            sizes = dict.fromkeys(OutcomeSide, qty)
        if wallet:
            balances = {}
            for side in OutcomeSide:
                actual = await wallet.read_uint(
                    ledger(market.settlement_route),
                    "balanceOf(address,uint256)",
                    wallet.holder,
                    int(asset_id(market, side)),
                )
                expected = sum(raw_units(p.shares) for p in all_positions if p.outcome == side)
                if actual != expected:
                    raise RuntimeError(
                        "Holder balance changed or externally redeemed. Review required."
                    )
                balances[side] = actual
        if kind == "merge":
            payouts = {OutcomeSide.YES: qty // 2, OutcomeSide.NO: qty - qty // 2}
        else:
            payouts = {
                side: await _payout(wallet, market, side, size)
                for side, size in sizes.items()
                if size
            }
        if wallet:
            await wallet._operator(
                market.settlement_route, ADAPTERS[market.settlement_route], allow_operator_approvals
            )
        groups = (
            [[s] for s in payouts]
            if kind == "redeem" and market.protocol_version == "v2"
            else [list(payouts)]
        )
        for group in groups:
            lots = []
            for side in group:
                remaining, proceeds = sizes[side], payouts[side]
                for pos in selected:
                    if pos.outcome != side or not remaining:
                        continue
                    before = raw_units(pos.shares)
                    take = min(before, remaining)
                    paid = proceeds * take // remaining
                    lots.append(dict(id=pos.id, qty=take, before=before, proceeds=paid))
                    remaining -= take
                    proceeds -= paid
            total = sum(payouts[side] for side in group)
            if wallet:
                call = settlement_call(market, kind, sizes[group[0]], outcome=group[0])
                fingerprint = hashlib.sha256(json.dumps(lots, sort_keys=True).encode()).hexdigest()
                await wallet._send_locked(
                    kind,
                    f"{kind}:{fingerprint}",
                    call,
                    dict(
                        lots=lots,
                        receive_token=PUSD,
                        recipient=wallet.holder,
                        expected_units=total,
                        condition_id=market.condition_id,
                        route=market.settlement_route,
                        expected_positions={
                            asset_id(market, s): balances[s] - sizes[s] for s in group
                        },
                    ),
                )
            else:
                await book_settlement(db, mode, kind, dict(lots=lots, received_units=total))
        return Decimal(sum(payouts.values())) / SCALE
