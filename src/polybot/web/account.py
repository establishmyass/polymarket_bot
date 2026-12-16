"""V2 account readiness that the panel and CLI can show without the engine.

The attached ``Trader`` is the authority: it reads the chain, the session registry and the
Universal Bridge. Without one, these fallbacks work from configuration and recorded evidence
only. They never sign, never claim a capability they cannot see, and return public
addresses only.
"""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime
from typing import Any

from eth_account import Account
from pydantic import SecretStr

from polybot.config import Settings
from polybot.db import Database
from polybot.models import (
    AccountReadiness,
    BridgeAssetInfo,
    ConnectionMode,
    GeoblockMode,
    SessionGrantEvidence,
    WalletType,
    utc_now,
)
from polybot.polymarket.wallet_chain import CHAIN_ID, PUSD, USDCE

CM, GM = ConnectionMode, GeoblockMode
V2 = frozenset({CM.SESSION_KEY, CM.RELAYER_ACCOUNT, CM.BUILDER_BOT})
LEGACY = frozenset({CM.LEGACY_SMART_WALLET, CM.ALLOWLISTED_EOA})
SPONSORED = frozenset({WalletType.DEPOSIT_WALLET, WalletType.POLY_PROXY, WalletType.GNOSIS_SAFE})
# polymarket.com is close-only in these countries, but the CLOB API still takes orders.
FRONTEND_ONLY = frozenset({"NL", "IE", "JP", "KR"})
FULLY_BLOCKED = frozenset({"CU", "IR", "KP", "SY"})  # sanctioned: no closing either
REGION_WORDS = {
    GM.UNRESTRICTED: "API Unrestricted",
    GM.FRONTEND_CLOSE_ONLY_API_OPEN: "Frontend Close-Only / API Open (e.g. NL, IE, JP, KR)",
    GM.CLOSE_ONLY: "Close-Only — New Orders Blocked (e.g. US, DE, GB, FR)",
    GM.FULLY_BLOCKED: "Fully Blocked",
    GM.UNKNOWN: "Region not checked",
}
SESSION_ONLY = (
    "This bot holds a CLOB-only session key, which cannot withdraw. "
    "Move funds with the owner wallet on polymarket.com."
)
# Polygon pUSD and USDC.e need no bridge: they go straight to the holder.
DIRECT = tuple(
    BridgeAssetInfo(
        chain_id=str(CHAIN_ID), chain_name="Polygon", token_address=address, token_symbol=symbol,
        token_name=name, decimals=6, min_checkout_usd=0,
    )
    for address, symbol, name in ((PUSD, "pUSD", "Polymarket USD"), (USDCE, "USDC.e", "Bridged USDC"))
)


def has(secret: SecretStr | None) -> bool:
    return bool(secret and secret.get_secret_value().strip())


def signer_address(settings: Settings) -> str:
    """Public address of the configured session key, or "" when there is none."""
    if not has(settings.session_private_key):
        return ""
    try:
        return Account.from_key(settings.session_private_key.get_secret_value().strip()).address
    except Exception:  # a malformed key reports no signer and is never echoed
        return ""


def new_session_key() -> tuple[str, str]:
    account = Account.create()
    return "0x" + bytes(account.key).hex(), account.address


def region(probe: dict[str, Any] | None) -> tuple[GeoblockMode, str]:
    """Classify the last region check. Only a well-formed answer moves it off unknown."""
    if not probe or type(probe.get("blocked")) is not bool:
        return GM.UNKNOWN, ""
    country = str(probe.get("country") or "").upper()
    if not probe["blocked"]:
        return GM.UNRESTRICTED, country
    if country in FULLY_BLOCKED:
        return GM.FULLY_BLOCKED, country
    return (GM.FRONTEND_CLOSE_ONLY_API_OPEN if country in FRONTEND_ONLY else GM.CLOSE_ONLY), country


def direct_deposit(chain_id: str, token_address: str) -> bool:
    return any(a.chain_id == chain_id and a.token_address.lower() == token_address.lower() for a in DIRECT)


def wallet_type(settings: Settings) -> WalletType | None:
    if settings.connection_mode in V2:
        return WalletType.DEPOSIT_WALLET
    return settings.polymarket_wallet_type if settings.connection_mode in LEGACY else None


# --- Recorded grant evidence -------------------------------------------------------------


async def record_grant(db: Database, settings: Settings, evidence: SessionGrantEvidence) -> None:
    """Keep the latest evidence per holder and signer. Public addresses and flags only."""
    now = utc_now().isoformat()
    holder = evidence.holder_address
    kind = (wallet_type(settings) or WalletType.DEPOSIT_WALLET).value
    digest = hashlib.sha256(json.dumps(evidence.model_dump(mode="json"), sort_keys=True).encode()).hexdigest()
    async with db.write_tx() as conn:
        found = await conn.execute_fetchall(
            "SELECT account_id FROM account_profiles WHERE chain_id = ? AND environment = 'mainnet' AND holder_address = ?",
            (CHAIN_ID, holder),
        )
        account = found[0]["account_id"] if found else f"{CHAIN_ID}:{holder.lower()}"
        await conn.execute(
            """INSERT INTO account_profiles (account_id, chain_id, environment, connection_mode, wallet_type,
                   holder_address, signer_address, owner_address, builder_code, updated_at)
               VALUES (?, ?, 'mainnet', ?, ?, ?, ?, ?, ?, ?)
               ON CONFLICT(account_id) DO UPDATE SET connection_mode = excluded.connection_mode,
                   wallet_type = excluded.wallet_type, signer_address = excluded.signer_address,
                   owner_address = excluded.owner_address, builder_code = excluded.builder_code,
                   updated_at = excluded.updated_at""",
            (account, CHAIN_ID, settings.connection_mode.value, kind, holder, evidence.signer_address,
             evidence.owner_address, settings.builder_code, now),
        )
        await conn.execute(
            "INSERT OR REPLACE INTO session_grants VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (f"{account}:{evidence.signer_address.lower()}", account, evidence.signer_address,
             json.dumps(list(evidence.scopes)),
             evidence.valid_until.isoformat() if evidence.valid_until else None,
             evidence.verified_at.isoformat() if evidence.verified_at else None,
             int(evidence.registry_active), int(evidence.withdraw_capable), digest),
        )


async def stored_grant(db: Database, holder: str, signer: str) -> SessionGrantEvidence | None:
    if not (holder and signer):
        return None
    rows = await db.conn.execute_fetchall(
        """SELECT p.holder_address, p.owner_address, g.* FROM session_grants g
           JOIN account_profiles p USING (account_id)
           WHERE p.holder_address = ? AND g.signer_address = ? COLLATE NOCASE
           ORDER BY g.verified_at IS NULL, g.verified_at DESC""",
        (holder, signer),
    )
    if not rows:
        return None
    r = rows[0]
    return SessionGrantEvidence(
        holder_address=r["holder_address"], signer_address=r["signer_address"], owner_address=r["owner_address"],
        scopes=tuple(json.loads(r["scopes_json"])), valid_until=r["valid_until"], verified_at=r["verified_at"],
        registry_active=bool(r["registry_active"]), withdraw_capable=bool(r["withdraw_capable"]),
    )


async def verified_holder(db: Database, holder: str) -> bool:
    """True once the engine verified any grant or provisioning for this holder."""
    if not holder:
        return False
    rows = await db.conn.execute_fetchall(
        """SELECT 1 FROM session_grants g JOIN account_profiles p USING (account_id)
           WHERE p.holder_address = ? AND g.verified_at IS NOT NULL AND g.registry_active = 1
           UNION ALL
           SELECT 1 FROM account_profiles p
           WHERE p.environment = 'production'
             AND p.connection_mode IN ('builder_bot', 'relayer_account')
             AND p.holder_address = ?
           LIMIT 1""",
        (holder, holder),
    )
    return bool(rows)


def grant_problem(grant: SessionGrantEvidence | None, holder: str, signer: str, now: datetime) -> str | None:
    if grant is None:
        return "Authorize the session signer for CLOB trading on the Deposit Wallet, then verify it."
    if not (grant.verified_at and grant.registry_active):
        return "The session grant is recorded but not verified on-chain yet."
    until = grant.valid_until
    if until and (until if until.tzinfo else until.replace(tzinfo=UTC)) <= now:
        return "The session grant has expired. Ask the owner to renew it."
    if "clob" not in {scope.lower() for scope in grant.scopes}:
        return "The session grant does not include the CLOB trading scope."
    if grant.signer_address.lower() != signer.lower() or grant.holder_address.lower() != holder.lower():
        return "The session grant is for a different signer or holder."
    return None


# --- Readiness from configuration ---------------------------------------------------------


def fallback_readiness(
    settings: Settings, *, grant: SessionGrantEvidence | None, probe: dict[str, Any] | None,
    now: datetime | None = None,
) -> AccountReadiness:
    """What the configuration alone allows. Unverified evidence never enables trading."""
    s, mode = settings, settings.connection_mode
    geo, country = region(probe)
    signer = signer_address(s)
    holder = s.holder_address or (s.polymarket_funder_address if mode in LEGACY else "")
    blocking: list[str] = []
    warnings: list[str] = []
    trade = settle = withdraw = False
    if mode == CM.OBSERVE:
        blocking.append("Observe mode only records decisions. Choose how the bot connects to trade.")
    elif mode in V2:
        if not holder:
            blocking.append("Provision the dedicated bot Deposit Wallet." if mode == CM.BUILDER_BOT
                            else "Enter the Deposit Wallet holder address.")
        if not signer:
            blocking.append("Generate the session signer on this server.")
        if mode == CM.BUILDER_BOT:
            if not all(has(getattr(s, f"builder_api_{k}")) for k in ("key", "secret", "passphrase")):
                blocking.append("Enter the Builder API key, secret and passphrase.")
            trade = settle = withdraw = not blocking
        else:
            problem = grant_problem(grant, holder, signer, now or utc_now())
            if problem and holder and signer:
                blocking.append(problem)
            trade = not problem and bool(holder and signer)
            if mode == CM.RELAYER_ACCOUNT:
                relayer = has(s.relayer_api_key) and bool(s.relayer_api_key_address)
                if not relayer:
                    blocking.append("Enter the Relayer API key and the address that owns it.")
                settle = relayer and bool(holder)
            else:
                warnings.append("Merges and redemptions need the owner or a relayer key. A CLOB session cannot run them.")
            if grant and grant.withdraw_capable:
                warnings.append("This session grant can also withdraw. Ask the owner for a CLOB-only grant.")
    else:
        if not holder:
            blocking.append("Set the funding holder address.")
        if not (has(s.polymarket_private_key) or s.keystore_path.exists()):
            blocking.append("Create or configure the wallet key.")
        if mode == CM.ALLOWLISTED_EOA and s.polymarket_verified_eoa.lower() != holder.lower():
            blocking.append("Enter the independently verified EOA. It must match the holder.")
        trade = settle = withdraw = not blocking
    if geo == GM.CLOSE_ONLY:
        blocking.append(f"Region {country or 'unknown'} is close-only: new orders are blocked.")
    elif geo == GM.FULLY_BLOCKED:
        blocking.append(f"Region {country} is fully blocked.")
    elif geo == GM.FRONTEND_CLOSE_ONLY_API_OPEN:
        warnings.append(f"polymarket.com is close-only in {country}; the API still takes orders.")
    elif geo == GM.UNKNOWN:
        warnings.append("Run the region check before trading.")
    kind = wallet_type(s)
    return AccountReadiness(
        connection_mode=mode, wallet_type=kind, holder_address=holder, signer_address=signer,
        geoblock_mode=geo, country_code=country,
        can_buy=trade and geo in (GM.UNRESTRICTED, GM.FRONTEND_CLOSE_ONLY_API_OPEN, GM.UNKNOWN),
        can_sell=trade and geo != GM.FULLY_BLOCKED, can_merge=settle, can_redeem=settle,
        can_withdraw=withdraw,
        gas_sponsored=kind in SPONSORED, session_grant=grant, blocking_reasons=blocking, warnings=warnings,
    )
