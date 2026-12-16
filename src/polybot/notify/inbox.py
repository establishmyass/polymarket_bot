"""Mode-scoped Action Inbox and unified idempotent Withdrawal orchestration."""

from __future__ import annotations

import json
import re
import uuid
from collections.abc import Awaitable, Callable, Iterable
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

from eth_utils import is_checksum_address, to_checksum_address

from polybot.config import Settings
from polybot.db import Database
from polybot.models import (
    ActionRequestKind,
    ActionRequestRecord,
    TradingMode,
    WalletBalances,
    WithdrawalRecord,
    WithdrawalStatus,
)
from polybot.polymarket.wallet_chain import (
    CONTRACTS,
    PUSD,
    TOKENS,
    USDCE,
    claim_withdrawal,
    raw_units,
    request_withdrawal,
    settle_paper_withdrawal,
)
from polybot.strategy.engine import SliceNotifierProtocol, WithdrawalExecutionResult
from polybot.strategy.health import requires_direct_pol_gas

_ETH_ADDR_RE = re.compile(r"^0x[a-fA-F0-9]{40}$")
ZERO_ADDRESS = "0x0000000000000000000000000000000000000000"

# Known Polygon / Polymarket token & exchange contract addresses that must never be withdrawal targets
KNOWN_BLOCKED_CONTRACTS: frozenset[str] = frozenset(
    addr.lower()
    for addr in (
        ZERO_ADDRESS,
        *CONTRACTS,
        "0x4bFb41d5B3570DeFd03C39a9A4D8dE6Bd8B8982E",  # Legacy CTF Exchange
        "0xC5d563A36AE78145C45a50134d48A1215220f80a",  # Legacy NegRisk Exchange
    )
)

DEFAULT_USDCE_ADDRESS = USDCE
DEFAULT_PUSD_ADDRESS = PUSD


class WithdrawalValidationError(ValueError):
    """Raised when a withdrawal destination, amount, or policy check fails."""


class WithdrawalClaimError(RuntimeError):
    """Raised when a pending withdrawal cannot be claimed atomically."""


def format_grouped_address(address: str) -> str:
    """Format an EIP-55 address in unshortened 4-character groups (never truncated)."""
    raw = address.strip()
    if not _ETH_ADDR_RE.match(raw):
        return raw
    checksummed = to_checksum_address(raw)
    body = checksummed[2:]
    groups = [body[i : i + 4] for i in range(0, len(body), 4)]
    return "0x " + " ".join(groups)


def validate_withdrawal_destination(
    address: str,
    *,
    bot_address: str = "",
    extra_blocked_contracts: Iterable[str] = (),
) -> dict[str, Any]:
    """Validate destination address, EIP-55 checksum, and forbidden targets.

    Refuses: malformed address, bad mixed-case checksum, zero address, bot's own address,
    and known token/exchange contracts.
    """
    raw = (address or "").strip()
    if not _ETH_ADDR_RE.match(raw):
        raise WithdrawalValidationError("Destination address must be a valid 42-char 0x hex address")

    lower = raw.lower()
    if lower == ZERO_ADDRESS:
        raise WithdrawalValidationError("Refusing withdrawal to the zero address")

    if bot_address and lower == bot_address.strip().lower():
        raise WithdrawalValidationError("Refusing withdrawal to the bot's own address")

    blocked = set(KNOWN_BLOCKED_CONTRACTS)
    blocked.update(a.strip().lower() for a in extra_blocked_contracts if a.strip())
    if lower in blocked:
        raise WithdrawalValidationError("Refusing withdrawal to a known token or exchange contract")

    body = raw[2:]
    is_all_lower = body == body.lower()
    is_all_upper = body == body.upper()
    checksummed = to_checksum_address(raw)

    if is_all_lower or is_all_upper:
        checksum_status = "missing_checksum"
        checksum_note = "pasted without a checksum, so a typo would not be caught"
    elif is_checksum_address(raw):
        checksum_status = "valid"
        checksum_note = "EIP-55 checksum valid"
    else:
        raise WithdrawalValidationError(
            "Invalid EIP-55 mixed-case checksum; refusing to send to potentially mistyped address"
        )

    return {
        "destination_address": checksummed,
        "grouped_address": format_grouped_address(checksummed),
        "checksum_status": checksum_status,
        "checksum_note": checksum_note,
    }


class InboxService:
    """Coordinates mode-scoped ActionRequests and unified idempotent Withdrawals."""

    def __init__(
        self,
        *,
        db: Database,
        settings: Settings,
        hub: SliceNotifierProtocol | None = None,
    ) -> None:
        self.db = db
        self.settings = settings
        self.hub = hub

    def _emit(self, *names: str) -> None:
        if self.hub is not None and names:
            self.hub.changed(*names)

    # -----------------------------------------------------------------------
    # Action Requests (Mode-Scoped & Deduplicated)
    # -----------------------------------------------------------------------

    async def create_or_dedup_request(
        self,
        *,
        mode: TradingMode | str,
        kind: ActionRequestKind,
        title: str,
        payload: dict[str, Any] | None = None,
        amount_usd: float | None = None,
        checks: dict[str, Any] | None = None,
        expires_at: datetime | None = None,
        dedup_key: str | None = None,
    ) -> ActionRequestRecord | None:
        """Create an open ActionRequest if an active/snoozed one of the same kind does not exist."""
        mode_enum = mode if isinstance(mode, TradingMode) else TradingMode(str(mode))
        now = datetime.now(UTC)
        existing = await self.db.list_open_action_requests(mode_enum)
        for item in existing:
            if item.get("kind") != kind.value:
                continue
            # If snoozed and snooze hasn't expired yet, respect snooze and skip duplicate
            if item.get("status") == "snoozed" and item.get("snooze_until"):
                try:
                    until = datetime.fromisoformat(str(item["snooze_until"]).replace("Z", "+00:00"))
                    if now < until:
                        return None
                except ValueError:
                    return None
            if dedup_key is None:
                return None
            if dedup_key in str(item.get("payload_json", "")):
                return None

        record = ActionRequestRecord(
            id=f"act_{uuid.uuid4().hex[:12]}",
            mode=mode_enum,
            kind=kind,
            title=title,
            payload=payload or {},
            amount_usd=amount_usd,
            checks=checks or {},
            status="open",
            expires_at=expires_at,
            created_at=now,
        )
        await self.db.create_action_request(record)
        self._emit("inbox")
        return record

    async def resolve_action(
        self,
        request_id: str,
        mode: TradingMode | str,
        resolution: str,
        *,
        actor: str = "operator",
        snooze_minutes: int = 60,
    ) -> bool:
        """Resolve an ActionRequest via ``compound``, ``dismiss``, or ``snooze``."""
        action = resolution.strip().lower()
        mode_enum = mode if isinstance(mode, TradingMode) else TradingMode(str(mode))
        if action not in ("compound", "dismiss", "snooze"):
            raise ValueError(f"Unsupported action resolution: {resolution}")

        if action == "snooze":
            until = datetime.now(UTC) + timedelta(minutes=max(1, snooze_minutes))
            ok = await self.db.resolve_action_request(
                request_id,
                mode_enum,
                "snoozed",
                decided_by=actor,
                snooze_until=until,
            )
            if ok:
                await self.db.log_event(
                    "INFO",
                    "inbox",
                    f"Snoozed request {request_id} for {snooze_minutes}m",
                    actor=actor,
                )
                self._emit("inbox", "log")
            return ok

        if action == "compound":
            account = await self.db.get_account(mode_enum)
            new_baseline = max(float(account["profit_baseline_usd"]), float(account["cash_usd"]))
            ok = await self.db.resolve_action_request(
                request_id,
                mode_enum,
                "compounded",
                decided_by=actor,
            )
            if ok:
                await self.db.update_account_balances(
                    mode_enum,
                    profit_baseline_usd=round(new_baseline, 4),
                )
                await self.db.log_event(
                    "INFO",
                    "inbox",
                    f"Compounded profits (baseline raised to ${new_baseline:.2f})",
                    actor=actor,
                )
                self._emit("inbox", "account", "log")
            return ok

        # dismiss
        ok = await self.db.resolve_action_request(
            request_id,
            mode_enum,
            "dismissed",
            decided_by=actor,
        )
        if ok:
            await self.db.log_event(
                "INFO",
                "inbox",
                f"Dismissed request {request_id}",
                actor=actor,
            )
            self._emit("inbox", "log")
        return ok

    # -----------------------------------------------------------------------
    # Unified Idempotent Withdrawals (Inbox + Wallet + Telegram)
    # -----------------------------------------------------------------------

    async def is_known_destination(
        self,
        mode: TradingMode | str,
        destination_address: str,
    ) -> bool:
        """Return True ONLY if address matches DEFAULT_WITHDRAW_ADDRESS or a prior confirmed payout."""
        cleaned = (destination_address or "").strip()
        if not cleaned:
            return False
        default_addr = self.settings.default_withdraw_address.strip()
        if default_addr and cleaned.lower() == default_addr.lower():
            return True
        return await self.db.has_confirmed_destination(mode, cleaned)

    async def draft_withdrawal(
        self,
        *,
        mode: TradingMode | str,
        amount_usd: Decimal | float,
        destination_address: str,
        actor: str,
        available_balance_usd: float,
        token_symbol: str | None = None,
        token_address: str | None = None,
        action_request_id: str | None = None,
        balances: WalletBalances | None = None,
        bot_address: str = "",
        source: str = "dashboard",
        ttl_minutes: int = 10,
    ) -> WithdrawalRecord:
        """Validate address/amount/policy and create a pending 10-minute WithdrawalRecord."""
        mode_enum = mode if isinstance(mode, TradingMode) else TradingMode(str(mode))

        if self.settings.trading_mode != mode_enum:
            raise WithdrawalValidationError("Trading mode changed")
        if block := self.settings.withdrawal_block:
            raise WithdrawalValidationError(block)
        token_symbol = token_symbol or ("USDC.e" if mode_enum.uses_real_funds else "pUSD")
        if token_symbol not in TOKENS or token_address and token_address != TOKENS[token_symbol]:
            raise WithdrawalValidationError("Unrecognized withdrawal token")
        try:
            raw_units(amount_usd)
        except ValueError as exc:
            raise WithdrawalValidationError(str(exc)) from exc
        if Decimal(str(amount_usd)) > Decimal(str(available_balance_usd)):
            raise WithdrawalValidationError(
                f"Requested ${amount_usd:.2f} exceeds available balance ${available_balance_usd:.2f}"
            )

        effective_bot_addr = bot_address or (
            balances.wallet_address if balances else self.settings.holder_address or self.settings.polymarket_funder_address
        )
        addr_checks = validate_withdrawal_destination(
            destination_address,
            bot_address=effective_bot_addr,
        )
        checksummed = addr_checks["destination_address"]
        known = await self.is_known_destination(mode_enum, checksummed)

        if source == "telegram":
            if not self.settings.enable_telegram_withdrawals:
                raise WithdrawalValidationError(
                    "Telegram withdrawals are disabled by configuration"
                )
            if not known:
                raise WithdrawalValidationError(
                    "Telegram withdrawals are restricted to known/previously confirmed addresses"
                )

        gas_ok = True
        pol_left = balances.pol if balances is not None else None
        if mode_enum.uses_real_funds and pol_left is not None and requires_direct_pol_gas(self.settings, balances):
            gas_ok = pol_left >= self.settings.min_pol_gas

        checks = {
            **addr_checks,
            "previously_used": known,
            "balance_ok": True,
            "available_balance_usd": round(available_balance_usd, 4),
            "gas_ok": gas_ok,
            "pol_balance": pol_left,
            "arriving_token": token_symbol,
            "channel": source,
        }
        try:
            record = await request_withdrawal(
                self.db,
                mode_enum,
                effective_bot_addr if mode_enum.uses_real_funds else "paper",
                amount_usd,
                checksummed,
                actor=actor,
                token_symbol=token_symbol,
                action_request_id=action_request_id,
                checks=checks,
                ttl_minutes=ttl_minutes,
            )
        except ValueError as exc:
            raise WithdrawalValidationError(str(exc)) from exc
        await self.db.log_event(
            "INFO",
            "withdrawals",
            f"Drafted {mode_enum.value} withdrawal {record.id} for {amount_usd:.2f} {token_symbol}",
            actor=actor,
            data={"withdrawal_id": record.id, "destination": checksummed, "source": source},
        )
        self._emit("wallet", "inbox", "log")
        return record

    async def confirm_withdrawal(
        self,
        withdrawal_id: str,
        mode: TradingMode | str,
        *,
        actor: str,
        source: str = "dashboard",
        execute_fn: Callable[[dict[str, Any]], Awaitable[WithdrawalExecutionResult]],
        reauthenticate: Callable[[], Awaitable[None]] | None = None,
    ) -> dict[str, Any]:
        """Atomically claim ``pending -> sending`` and execute the outbound payout once."""
        mode_enum = mode if isinstance(mode, TradingMode) else TradingMode(str(mode))
        if block := self.settings.withdrawal_block:
            raise WithdrawalValidationError(block)
        existing = await self.db.get_withdrawal(withdrawal_id)
        if (
            existing is None
            or existing["mode"] != mode_enum.value
            or self.settings.trading_mode != mode_enum
        ):
            raise WithdrawalClaimError(
                f"Withdrawal {withdrawal_id} not found in {mode_enum.value} mode"
            )

        if source == "telegram":
            checks = json.loads(existing["checks_json"])
            if (
                not self.settings.enable_telegram_withdrawals
                or checks.get("channel") != "telegram"
                or existing["actor"] != actor
                or actor != f"telegram:{self.settings.telegram_user_id.strip()}"
            ):
                raise WithdrawalValidationError("This withdrawal requires dashboard confirmation")
            if not await self.is_known_destination(mode_enum, str(existing["destination_address"])):
                raise WithdrawalValidationError(
                    "Telegram withdrawal confirmation refused for untrusted destination address"
                )

        elif mode_enum.uses_real_funds:
            if reauthenticate is None:
                raise WithdrawalValidationError("Dashboard password re-entry required")
            await reauthenticate()
        if self.settings.trading_mode != mode_enum:
            raise WithdrawalClaimError("Trading mode changed")
        if block := self.settings.withdrawal_block:
            raise WithdrawalValidationError(block)
        if not await claim_withdrawal(self.db, withdrawal_id, mode_enum):
            raise WithdrawalClaimError("Withdrawal already processed, expired, or unavailable")

        self._emit("wallet", "inbox")
        claimed = await self.db.get_withdrawal(withdrawal_id)
        try:
            result = await execute_fn(claimed)
        except Exception:
            # A timeout can follow a successful broadcast. Only reconciliation may decide.
            result = WithdrawalExecutionResult(
                status="sending",
                error="Outcome unknown. Check the transaction log before retrying.",
            )
        if mode_enum == TradingMode.PAPER and result.status == "confirmed":
            await settle_paper_withdrawal(self.db, withdrawal_id)
        else:
            # Only a finalized receipt can book a live outflow or mark it confirmed.
            status = "sent" if result.status == "confirmed" else result.status
            if status not in ("sent", "sending", "failed"):
                status = "sending"
            await self.db.update_withdrawal_state(
                withdrawal_id,
                status,
                mode=mode_enum,
                expected="sending",
                nonce=result.nonce,
                tx_hash=result.tx_hash,
                error=result.error,
                completed_at=datetime.now(UTC) if status == "failed" else None,
            )

        updated = await self.db.get_withdrawal(withdrawal_id)
        await self.db.log_event(
            "INFO" if updated["status"] in ("sent", "confirmed") else "ERROR",
            "withdrawals",
            f"Withdrawal {withdrawal_id} {updated['status']} ({updated['amount_usd']} {updated['token_symbol']})",
            actor=actor,
        )
        self._emit("wallet", "account", "inbox", "log")
        return updated

    async def reject_withdrawal(
        self,
        withdrawal_id: str,
        mode: TradingMode | str,
        *,
        actor: str,
    ) -> bool:
        """Reject a pending withdrawal without sending funds."""
        mode_enum = mode if isinstance(mode, TradingMode) else TradingMode(str(mode))
        ok = await self.db.update_withdrawal_state(
            withdrawal_id,
            WithdrawalStatus.REJECTED,
            mode=mode_enum,
            expected="pending",
            completed_at=datetime.now(UTC),
        )
        if ok:
            await self.db.log_event(
                "INFO",
                "withdrawals",
                f"Rejected withdrawal {withdrawal_id}",
                actor=actor,
            )
            self._emit("wallet", "inbox", "log")
        return ok
