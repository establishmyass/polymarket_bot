"""Validated panel overrides. A provider and its credential share one authenticated record."""

from __future__ import annotations

import json
import logging
import re
import secrets
from typing import Any

from Crypto.Cipher import AES
from Crypto.Hash import SHA256
from Crypto.Protocol.KDF import HKDF
from pydantic import SecretStr, ValidationError

from polybot.config import ACCOUNT_SECRETS, MODELS, SECRET_FIELDS, SLOTS, AIProvider, Settings
from polybot.db import Database
from polybot.endpoints import validate_endpoint
from polybot.notify.inbox import validate_withdrawal_destination

log = logging.getLogger(__name__)
ACCOUNT_ADDRESSES = {"holder_address", "owner_address", "relayer_api_key_address"}
WALLET_FIELDS = ACCOUNT_ADDRESSES | ACCOUNT_SECRETS | {
    "connection_mode", "builder_code",
    "polymarket_funder_address", "polymarket_verified_eoa",
    "polymarket_allow_approvals", "polymarket_allow_operator_approvals",
}
TELEGRAM_FIELDS = {"telegram_chat_id", "telegram_user_id", "telegram_bot_token", "enable_telegram_withdrawals"}
RESEARCH_FIELDS = {"enable_rss_news", "extra_rss_feeds", "searxng_base_url", "tavily_api_key", "exa_api_key", "brave_api_key"}


def _credential(value: Any) -> str:
    if value is None:
        return ""
    if not isinstance(value, str) or len(value) > 8192 or not re.fullmatch(r"[!-~]*", value) or value.startswith("****"):
        raise ValueError("Supply a new credential or clear the saved value.")
    return value


def _provider(old: AIProvider, patch: Any) -> AIProvider:
    if not isinstance(patch, dict):
        raise ValueError("Expected a provider configuration.")
    values = old.model_dump()
    name = patch.get("provider", old.provider)
    if not isinstance(name, str) or name not in MODELS:
        raise ValueError("Unknown AI provider.")
    oauth = name.endswith("_oauth")
    if name != old.provider:
        values = {
            "model": MODELS[name][0], "auth_mode": "oauth" if oauth else "api_key",
            "effort": "high" if oauth else None,
            "base_url": "https://api.openai.com/v1" if name == "openai_compat" else "",
        }
    values.update(patch)
    if "api_key" in patch:
        values["api_key"] = _credential(patch["api_key"])
    config = AIProvider.model_validate(values)
    if (config.auth_mode == "oauth") != oauth or (oauth and config.api_key):
        raise ValueError("Choose a provider matching this sign-in method.")
    if name == "openai_compat":
        config.base_url = validate_endpoint(config.base_url, allow_local=config.allow_local).rstrip("/")
        if old.api_key and name == old.provider and config.base_url != old.base_url.rstrip("/") and "api_key" not in patch:
            raise ValueError("Clear or re-enter the API key when changing the base URL.")
    elif config.base_url or config.allow_local:
        raise ValueError("Only OpenAI-compatible servers have a custom base URL.")
    return config


def changes_for(settings: Settings, changes: dict[str, Any]) -> dict[str, Any]:
    """Validate the whole patch before writing anything, including cross-field restrictions."""
    trial = settings.model_copy()
    # Keep the endpoint and key bound in the same authenticated provider record.
    fields = {"tertiary_llm_provider", "tertiary_llm_model", "tertiary_llm_base_url"}
    if fields & changes.keys() or (
        "tertiary_llm_api_key" in changes and (settings.tertiary or "tertiary" in changes)
    ):
        changes = changes.copy()
        patch = changes.get("tertiary", {})
        if not isinstance(patch, dict):
            raise ValueError("Expected a provider configuration.")
        flat = {
            name.removeprefix("tertiary_llm_"): changes.pop(name)
            for name in fields | {"tertiary_llm_api_key"} if name in changes
        }
        if flat.keys() & patch.keys():
            raise ValueError("Supply each third provider setting only once.")
        if "provider" in flat:
            flat["enabled"] = bool(flat["provider"])
            if flat["provider"] == "":
                del flat["provider"]
        changes["tertiary"] = flat | patch
    allowed = set(settings.to_public_dict()["mutable"]) | SECRET_FIELDS | set(SLOTS)
    updates = {}
    for name, value in changes.items():
        if name not in allowed:
            raise ValueError("This setting cannot be changed here.")
        if name in SLOTS:
            value = _provider(settings.ai_provider(name), value)
        elif name in SECRET_FIELDS:
            value = _credential(value)
            if name == "webhook_url" and value:
                validate_endpoint(value, query=True)
            if name == "telegram_bot_token" and value and not re.fullmatch(r"[1-9]\d*:[A-Za-z0-9_-]+", value):
                raise ValueError("Invalid Telegram bot token.")
        elif name in ACCOUNT_ADDRESSES or name in {"default_withdraw_address", "polymarket_funder_address", "polymarket_verified_eoa"}:
            if not isinstance(value, str):
                raise ValueError("Expected a Polygon address.")
            if value:
                value = validate_withdrawal_destination(value)["destination_address"]
        elif isinstance(value, str) and len(value) > 8192:
            raise ValueError("Setting is too long.")
        Settings.__pydantic_validator__.validate_assignment(trial, name, value)
        if getattr(trial, name) != getattr(settings, name):
            updates[name] = getattr(trial, name)
    if "paper_starting_balance_usd" in updates and settings.trading_mode != "paper":
        raise ValueError("Set the starting balance in paper mode.")
    if "searxng_base_url" in updates and trial.searxng_base_url:
        validate_endpoint(trial.searxng_base_url, allow_local=True)
    if "extra_rss_feeds" in updates:
        if len(trial.extra_rss_feed_list) > 32:
            raise ValueError("Use at most 32 RSS feeds.")
        for url in trial.extra_rss_feed_list:
            validate_endpoint(url)
    if updates.keys() & TELEGRAM_FIELDS:
        if (trial.telegram_chat_id and not re.fullmatch(r"-?[1-9]\d{0,19}", trial.telegram_chat_id)) or (
            trial.telegram_user_id and not re.fullmatch(r"[1-9]\d{0,19}", trial.telegram_user_id)
        ):
            raise ValueError("Telegram chat and user IDs must be numeric.")
        if trial.enable_telegram_withdrawals and not (
            trial.telegram_bot_token and trial.telegram_chat_id and trial.telegram_user_id
        ):
            raise ValueError("Set the Telegram token and both IDs before enabling confirmations.")
    if updates.keys() & WALLET_FIELDS:
        if settings.trading_mode in {"live", "canary"}:
            raise ValueError("Switch to paper before changing wallet identity or approval permissions.")
        if trial.polymarket_verified_eoa and trial.polymarket_verified_eoa != trial.polymarket_funder_address:
            raise ValueError("The verified EOA must match the funding holder.")
    if updates.keys() & {"default_withdraw_address", "polymarket_funder_address", "holder_address"} and trial.default_withdraw_address and (
        trial.default_withdraw_address.lower() in {trial.polymarket_funder_address.lower(), trial.holder_address.lower()}
    ):
        raise ValueError("Choose a destination other than this wallet.")
    return updates


class RuntimeStore:
    def __init__(self, settings: Settings, db: Database, session_secret: bytes) -> None:
        self.settings = settings
        self.db = db
        self.key = HKDF(session_secret, 32, b"", SHA256, context=b"polybot/runtime-secrets/v1")
        if settings._redactor is not None:
            db.redactor = settings._redactor

    def _encrypt(self, name: str, value: Any) -> bytes:
        if isinstance(value, AIProvider):
            value = value.model_dump(mode="json") | {"api_key": value.api_key.get_secret_value()}
        elif isinstance(value, SecretStr):
            value = value.get_secret_value()
        nonce = secrets.token_bytes(12)
        cipher = AES.new(self.key, AES.MODE_GCM, nonce=nonce)
        cipher.update(name.encode())
        ciphertext, tag = cipher.encrypt_and_digest(json.dumps(value).encode())
        return nonce + tag + ciphertext

    def _decrypt(self, name: str, data: bytes) -> Any:
        cipher = AES.new(self.key, AES.MODE_GCM, nonce=data[:12])
        cipher.update(name.encode())
        return json.loads(cipher.decrypt_and_verify(data[28:], data[12:28]))

    async def load(self) -> None:
        mutable = self.settings.to_public_dict()["mutable"]
        # v0.1 only supported scalar risk overrides in this table.
        legacy = await self.db.get_runtime_setting("settings_overrides", {})
        for name, value in (legacy or {}).items():
            if name in mutable and isinstance(mutable[name], (int, float)) and name not in WALLET_FIELDS:
                try:
                    Settings.__pydantic_validator__.validate_assignment(self.settings, name, value)
                except ValidationError:
                    log.warning("Ignoring a saved limit that is no longer valid")
        allowed = set(mutable) | SECRET_FIELDS | set(SLOTS) | {"claude_code_oauth_token", "wallet_password_file"}
        for row in await self.db.conn.execute_fetchall("SELECT key, envelope FROM runtime_secrets"):
            name = row["key"]
            if name in allowed:
                try:
                    value = self._decrypt(name, row["envelope"])
                    Settings.__pydantic_validator__.validate_assignment(self.settings, name, value)
                except (TypeError, ValueError, KeyError):
                    raise RuntimeError("Cannot open runtime settings. Restore the original session secret and database.") from None
        self.db.redactor.update(self.settings.collect_secret_values())

    async def save(self, updates: dict[str, Any]) -> None:
        async with self.db.write_tx() as conn:
            if "paper_starting_balance_usd" in updates:
                amount = updates["paper_starting_balance_usd"]
                previous = (await self.db.get_account("paper"))["cash_usd"]
                result = await conn.execute(
                    """UPDATE accounts SET cash_usd=?, initial_balance_usd=?, profit_baseline_usd=?
                       WHERE mode='paper' AND cash_usd=initial_balance_usd AND net_flows_usd=0
                       AND total_withdrawn_usd=0 AND profit_baseline_usd=initial_balance_usd
                       AND NOT EXISTS (SELECT 1 FROM orders WHERE mode='paper')
                       AND NOT EXISTS (SELECT 1 FROM positions WHERE mode='paper')
                       AND NOT EXISTS (SELECT 1 FROM withdrawals WHERE mode='paper')""",
                    (amount, amount, amount),
                )
                if not result.rowcount:
                    raise ValueError("The paper balance can only be set before the first order or withdrawal.")
                await self.db.record_nav_checkpoint("paper", amount, amount - previous)
            await conn.executemany(
                "INSERT OR REPLACE INTO runtime_secrets (key, envelope) VALUES (?, ?)",
                [(name, self._encrypt(name, value)) for name, value in updates.items()],
            )
        for name, value in updates.items():
            setattr(self.settings, name, value)
        self.db.redactor.update(self.settings.collect_secret_values())
