"""Bidirectional Telegram notifier & control client with strict chat+user+private-chat auth."""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import time
from typing import Any

import httpx

from polybot.config import Settings, sanitize_url
from polybot.db import Database
from polybot.models import ActionRequestRecord
from polybot.notify.inbox import (
    InboxService,
    WithdrawalClaimError,
    WithdrawalValidationError,
    format_grouped_address,
)
from polybot.polymarket.book import decimal
from polybot.polymarket.wallet_chain import raw_units
from polybot.strategy.engine import BotEngine

logger = logging.getLogger(__name__)


def build_dashboard_link(settings: Settings, fragment: str) -> str:
    """Build an operator deep link to the web dashboard (e.g. https://<domain>/#/inbox/<id>)."""
    clean_frag = fragment.lstrip("#/")
    if settings.caddy_domain.strip():
        base = f"https://{settings.caddy_domain.strip().rstrip('/')}"
    else:
        base = settings.public_origin.strip().rstrip("/") or "http://127.0.0.1:8090"
    return f"{base}/#/{clean_frag}"


def _recent_original(message: dict[str, Any]) -> bool:
    sent = message.get("date")
    return (
        isinstance(sent, int)
        and -30 <= time.time() - sent <= 600
        and not any(k in message for k in ("edit_date", "forward_origin", "forward_date", "forward_from"))
    )


class TelegramBotClient:
    """Optional Telegram long-polling + alerting client.

    Security invariants:
    - Verifies BOTH ``TELEGRAM_CHAT_ID`` and ``TELEGRAM_USER_ID`` on every command/callback.
    - Deduplicates ``update_id`` in ``processed_telegram_updates``.
    - Restricts money actions (``/withdraw``, confirmation callbacks) strictly to private chats
      AND known/previously confirmed addresses when ``ENABLE_TELEGRAM_WITHDRAWALS=true``.
    - Supports ``/stop`` emergency halt even when the web dashboard is unreachable.
    """

    def __init__(
        self,
        *,
        settings: Settings,
        db: Database,
        engine: BotEngine,
        inbox: InboxService,
        api_base: str = "https://api.telegram.org",
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        self.settings = settings
        self.db = db
        self.engine = engine
        self.inbox = inbox
        self.api_base = api_base.rstrip("/")
        self._owns_client = http_client is None
        self._client = http_client or httpx.AsyncClient(timeout=35.0)
        self._offset: int | None = None
        self._stop_event = asyncio.Event()
        self._poll_task: asyncio.Task[Any] | None = None

    @property
    def is_configured(self) -> bool:
        token = self._bot_token()
        return bool(token and self.settings.telegram_chat_id.strip() and self.settings.telegram_user_id.strip())

    def _bot_token(self) -> str:
        if self.settings.telegram_bot_token is None:
            return ""
        return self.settings.telegram_bot_token.get_secret_value().strip()

    def _method_url(self, method: str) -> str:
        return f"{self.api_base}/bot{self._bot_token()}/{method}"

    async def aclose(self) -> None:
        await self.stop_polling()
        if self._owns_client:
            await self._client.aclose()

    def _is_authorized(
        self,
        *,
        chat_id: Any,
        user_id: Any,
        chat_type: str = "",
        require_private: bool = False,
    ) -> tuple[bool, str]:
        expected_chat = self.settings.telegram_chat_id.strip()
        expected_user = self.settings.telegram_user_id.strip()
        if not expected_chat or not expected_user:
            return False, "telegram_auth_not_configured"
        if str(chat_id) != expected_chat:
            return False, "unauthorized_chat_id"
        if str(user_id) != expected_user:
            return False, "unauthorized_user_id"
        if require_private and chat_type.strip().lower() != "private":
            return False, "private_chat_required"
        return True, "ok"

    async def send_message(
        self,
        text: str,
        *,
        chat_id: str | None = None,
        reply_markup: dict[str, Any] | None = None,
    ) -> bool:
        """Send a plain-text Telegram message (redacting bot token in all logs)."""
        token = self._bot_token()
        target_chat = (chat_id or self.settings.telegram_chat_id).strip()
        if not token or not target_chat:
            return False
        url = self._method_url("sendMessage")
        payload: dict[str, Any] = {
            "chat_id": target_chat,
            "text": text,
            "disable_web_page_preview": True,
        }
        if reply_markup is not None:
            payload["reply_markup"] = reply_markup
        try:
            resp = await self._client.post(url, json=payload)
            if resp.status_code >= 400:
                logger.warning(
                    "Telegram sendMessage HTTP %d (%s)",
                    resp.status_code,
                    sanitize_url(url),
                )
                return False
            return True
        except Exception as exc:
            logger.warning("Telegram sendMessage failed (%s): %s", sanitize_url(url), type(exc).__name__)
            return False

    async def answer_callback_query(self, callback_query_id: str, text: str) -> None:
        token = self._bot_token()
        if not token or not callback_query_id:
            return
        url = self._method_url("answerCallbackQuery")
        with contextlib.suppress(Exception):
            await self._client.post(
                url,
                json={"callback_query_id": callback_query_id, "text": text[:180]},
            )

    async def send_action_request_alert(self, req: ActionRequestRecord) -> bool:
        """Send an alert linking directly to ``https://<domain>/#/inbox/<id>``."""
        link = build_dashboard_link(self.settings, f"inbox/{req.id}")
        lines = [
            f"[{req.mode.value.upper()}] {req.title}",
            f"Kind: {req.kind.value}",
        ]
        if req.amount_usd is not None:
            lines.append(f"Amount: ${req.amount_usd:,.2f}")
        lines.append(f"Review: {link}")
        return await self.send_message("\n".join(lines))

    async def send_decision_alert(self, decision_id: int, summary: str) -> bool:
        """Send a decision notification linking to ``https://<domain>/#/decisions/<id>``."""
        link = build_dashboard_link(self.settings, f"decisions/{decision_id}")
        return await self.send_message(f"{summary}\nInspect: {link}")

    async def handle_update(self, update: dict[str, Any]) -> dict[str, Any]:
        """Process a single Telegram update with idempotency, strict auth, and money guardrails."""
        update_id = update.get("update_id")
        if not isinstance(update_id, int):
            return {"handled": False, "reason": "missing_update_id"}

        is_new = await self.db.mark_telegram_update_processed(update_id)
        if not is_new:
            return {"handled": False, "reason": "duplicate_update"}

        if "callback_query" in update and isinstance(update["callback_query"], dict):
            return await self._handle_callback(update["callback_query"])

        message = update.get("message")
        if not isinstance(message, dict):
            return {"handled": False, "reason": "unsupported_update"}

        chat = message.get("chat") if isinstance(message.get("chat"), dict) else {}
        sender = message.get("from") if isinstance(message.get("from"), dict) else {}
        chat_id = chat.get("id")
        chat_type = str(chat.get("type", "") or "")
        user_id = sender.get("id")
        text = str(message.get("text", "") or "").strip()

        if not text.startswith("/"):
            return {"handled": False, "reason": "not_a_command"}

        parts = text.split()
        cmd = parts[0].split("@", 1)[0].lower()
        args = parts[1:]

        is_money_cmd = cmd == "/withdraw"
        authorized, auth_reason = self._is_authorized(
            chat_id=chat_id,
            user_id=user_id,
            chat_type=chat_type,
            require_private=is_money_cmd,
        )
        if not authorized:
            await self.db.log_event(
                "WARNING",
                "telegram",
                f"Rejected Telegram command {cmd} ({auth_reason})",
                actor=f"telegram:{user_id}",
                data={"chat_id": str(chat_id), "chat_type": chat_type},
            )
            return {"handled": False, "reason": auth_reason}

        actor = f"telegram:{user_id}"

        if cmd in ("/withdraw", "/resume", "/pause") and not _recent_original(message):
            return {"handled": False, "reason": "stale_or_forwarded_message"}

        if cmd == "/status":
            account = await self.db.get_account(self.engine.mode)
            open_positions = await self.db.list_positions(self.engine.mode, status="open")
            last_scan = await self.db.get_latest_scan_run(self.engine.mode)
            reply = (
                f"Mode: {self.engine.mode.value.upper()} | State: {self.engine.state.value.upper()}\n"
                f"Cash: ${float(account['cash_usd']):,.2f} | Open positions: {len(open_positions)}\n"
                f"Last scan: {last_scan['finished_at'] if last_scan and last_scan.get('finished_at') else 'none'}"
            )
            await self.send_message(reply, chat_id=str(chat_id))
            return {"handled": True, "command": "/status", "reply": reply}

        if cmd == "/positions":
            open_positions = await self.db.list_positions(self.engine.mode, status="open")
            if not open_positions:
                reply = f"[{self.engine.mode.value.upper()}] No open positions."
            else:
                lines = [f"[{self.engine.mode.value.upper()}] Open positions ({len(open_positions)}):"]
                for pos in open_positions[:10]:
                    val = float(pos["shares"]) * float(pos["current_bid"])
                    pnl = val - float(pos["cost_basis_usd"])
                    lines.append(
                        f"- {pos['outcome']} {pos['question'][:45]}: "
                        f"{float(pos['shares']):.1f} sh @ bid {float(pos['current_bid']):.3f} ({pnl:+.2f})"
                    )
                reply = "\n".join(lines)
            await self.send_message(reply, chat_id=str(chat_id))
            return {"handled": True, "command": "/positions", "reply": reply}

        if cmd == "/stop":
            halt_res = await self.engine.halt(actor=actor, reason="Stopped via Telegram /stop")
            reply = (
                f"Trading STOPPED.\n"
                f"Cancelled orders: {len(halt_res['cancelled'])}\n"
                f"Still retrying cancel: {len(halt_res['not_cancelled'])}"
            )
            await self.send_message(reply, chat_id=str(chat_id))
            return {"handled": True, "command": "/stop", "result": halt_res, "reply": reply}

        if cmd == "/pause":
            status = await self.engine.pause(reason="Paused via Telegram /pause", actor=actor)
            reply = "Trading PAUSED. Automatic exits remain active." if status.state == "paused" else "Trading is still stopped."
            await self.send_message(reply, chat_id=str(chat_id))
            return {"handled": True, "command": "/pause", "reply": reply}

        if cmd == "/resume":
            status = await self.engine.resume(actor=actor)
            if status.state == "running":
                reply = "Trading RESUMED."
            elif status.state == "stopped":
                reply = "Use the dashboard to resume stopped real-money trading."
            else:
                reply = "Trading remains paused. Review the promotion and account checks on the dashboard."
            await self.send_message(reply, chat_id=str(chat_id))
            return {"handled": True, "command": "/resume", "reply": reply}

        if cmd == "/withdraw":
            return await self._handle_withdraw_command(args, chat_id=str(chat_id), actor=actor)

        return {"handled": False, "reason": "unknown_command"}

    async def _handle_withdraw_command(
        self,
        args: list[str],
        *,
        chat_id: str,
        actor: str,
    ) -> dict[str, Any]:
        if not self.settings.enable_telegram_withdrawals:
            reply = "Telegram withdrawals are disabled. Use the web dashboard instead."
            await self.send_message(reply, chat_id=chat_id)
            return {"handled": False, "reason": "telegram_withdrawals_disabled", "reply": reply}

        if not args:
            reply = "Usage: /withdraw <amount_usd> [known_address]"
            await self.send_message(reply, chat_id=chat_id)
            return {"handled": False, "reason": "missing_amount", "reply": reply}

        try:
            amount_usd = decimal(args[0])
            raw_units(amount_usd)
        except ValueError:
            reply = "Invalid withdrawal amount."
            await self.send_message(reply, chat_id=chat_id)
            return {"handled": False, "reason": "invalid_amount", "reply": reply}

        destination = args[1] if len(args) >= 2 else self.settings.default_withdraw_address.strip()
        if not destination:
            reply = "No destination address provided and DEFAULT_WITHDRAW_ADDRESS is not set."
            await self.send_message(reply, chat_id=chat_id)
            return {"handled": False, "reason": "missing_destination", "reply": reply}

        account = await self.db.get_account(self.engine.mode)
        available = float(account["cash_usd"])
        if self.engine.mode.uses_real_funds and self.engine.latest_balances:
            balances = self.engine.latest_balances
            available = balances.usdce + (balances.pusd if balances.wallet_type == "eoa" else 0)
        try:
            record = await self.inbox.draft_withdrawal(
                mode=self.engine.mode,
                amount_usd=amount_usd,
                destination_address=destination,
                actor=actor,
                available_balance_usd=available,
                balances=self.engine.latest_balances,
                source="telegram",
            )
        except WithdrawalValidationError as exc:
            reply = f"Withdrawal refused: {exc}"
            await self.send_message(reply, chat_id=chat_id)
            return {"handled": False, "reason": "validation_rejected", "error": str(exc), "reply": reply}

        grouped = format_grouped_address(record.destination_address)
        exact = format(amount_usd, ".6f").rstrip("0").rstrip(".")
        reply = (
            f"[{self.engine.mode.value.upper()}] Review withdrawal {record.id}\n"
            f"Amount: {exact} {record.token_symbol}\n"
            f"Destination (full):\n{grouped}\n"
            f"Expires in 10 minutes. Confirm below:"
        )
        keyboard = {
            "inline_keyboard": [
                [
                    {
                        "text": f"Confirm {exact} {record.token_symbol}",
                        "callback_data": f"wd_confirm:{record.id}",
                    },
                    {
                        "text": "Don't send",
                        "callback_data": f"wd_reject:{record.id}",
                    },
                ]
            ]
        }
        await self.send_message(reply, chat_id=chat_id, reply_markup=keyboard)
        return {"handled": True, "command": "/withdraw", "withdrawal_id": record.id, "reply": reply}

    async def _handle_callback(self, callback: dict[str, Any]) -> dict[str, Any]:
        cb_id = str(callback.get("id", ""))
        sender = callback.get("from") if isinstance(callback.get("from"), dict) else {}
        message = callback.get("message") if isinstance(callback.get("message"), dict) else {}
        chat = message.get("chat") if isinstance(message.get("chat"), dict) else {}
        chat_id = chat.get("id")
        chat_type = str(chat.get("type", "") or "")
        user_id = sender.get("id")
        data = str(callback.get("data", "") or "").strip()

        authorized, auth_reason = self._is_authorized(
            chat_id=chat_id,
            user_id=user_id,
            chat_type=chat_type,
            require_private=True,
        )
        if not authorized:
            await self.answer_callback_query(cb_id, "Unauthorized")
            return {"handled": False, "reason": auth_reason}

        actor = f"telegram:{user_id}"
        if not _recent_original(message):
            return {"handled": False, "reason": "stale_or_forwarded_message"}
        if data.startswith("wd_confirm:"):
            wd_id = data.split(":", 1)[1].strip()
            try:
                updated = await self.inbox.confirm_withdrawal(
                    wd_id,
                    self.engine.mode,
                    actor=actor,
                    source="telegram",
                    execute_fn=self.engine.adapter.execute_withdrawal,
                )
            except (WithdrawalValidationError, WithdrawalClaimError) as exc:
                await self.answer_callback_query(cb_id, f"Refused: {exc}")
                return {"handled": False, "reason": "confirm_refused", "error": str(exc)}
            msg = f"Withdrawal {wd_id}: {updated['status']} (tx={updated.get('tx_hash') or 'n/a'})"
            await self.answer_callback_query(cb_id, msg)
            await self.send_message(msg, chat_id=str(chat_id))
            return {"handled": True, "action": "wd_confirm", "withdrawal_id": wd_id, "status": updated["status"]}

        if data.startswith("wd_reject:"):
            wd_id = data.split(":", 1)[1].strip()
            ok = await self.inbox.reject_withdrawal(wd_id, self.engine.mode, actor=actor)
            msg = f"Withdrawal {wd_id} cancelled." if ok else f"Withdrawal {wd_id} already closed."
            await self.answer_callback_query(cb_id, msg)
            await self.send_message(msg, chat_id=str(chat_id))
            return {"handled": True, "action": "wd_reject", "withdrawal_id": wd_id, "rejected": ok}

        return {"handled": False, "reason": "unknown_callback"}

    async def poll_once(self, *, timeout: int = 20) -> int:
        """Fetch and process one batch of updates via Telegram getUpdates."""
        if not self.is_configured:
            return 0
        url = self._method_url("getUpdates")
        params: dict[str, Any] = {"timeout": timeout, "allowed_updates": json.dumps(["message", "callback_query"])}
        if self._offset is not None:
            params["offset"] = self._offset
        resp = await self._client.get(url, params=params)
        resp.raise_for_status()
        payload = resp.json()
        updates = payload.get("result", []) if isinstance(payload, dict) else []
        processed = 0
        for upd in updates:
            if isinstance(upd, dict) and isinstance(upd.get("update_id"), int):
                self._offset = max(self._offset or 0, upd["update_id"] + 1)
                await self.handle_update(upd)
                processed += 1
        return processed

    async def start_polling(self) -> None:
        if not self.is_configured or self._poll_task is not None:
            return
        self._stop_event.clear()
        self._poll_task = asyncio.create_task(self._poll_loop(), name="polybot-telegram-poll")

    async def stop_polling(self) -> None:
        self._stop_event.set()
        if self._poll_task is not None:
            self._poll_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._poll_task
            self._poll_task = None

    async def _poll_loop(self) -> None:
        while not self._stop_event.is_set():
            try:
                await self.poll_once(timeout=20)
            except Exception as exc:
                logger.warning("Telegram poll error (%s): %s", sanitize_url(self.api_base), type(exc).__name__)
                with contextlib.suppress(TimeoutError):
                    await asyncio.wait_for(self._stop_event.wait(), timeout=5.0)
