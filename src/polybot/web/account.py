"""V2 account readiness that the panel and CLI can show without the engine.

The attached ``Trader`` is the authority: it reads the chain, the session registry and the
Universal Bridge. Without one, these fallbacks work from configuration and recorded evidence
only. They never sign, never claim a capability they cannot see, and return public
addresses only.
"""

from __future__ import annotations

import hashlib
import json
from datetime import datetime
from typing import Any

from eth_account import Account
from pydantic import SecretStr

from polybot.config import SESSION_ONLY as SESSION_ONLY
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
from polybot.polymarket.account import (
    API_OPEN,
    account_wallet_type,
    checked_address,
    classify_geoblock,
    load_session_grant,
    save_session_grant,
    sponsorship_key,
)
from polybot.polymarket.wallet_chain import CHAIN_ID, PUSD, USDCE
from polybot.strategy.health import live_configuration_issues

CM, GM = ConnectionMode, GeoblockMode
V2 = frozenset({CM.SESSION_KEY, CM.RELAYER_ACCOUNT, CM.BUILDER_BOT})
LEGACY = frozenset({CM.LEGACY_SMART_WALLET, CM.ALLOWLISTED_EOA})
SPONSORED = frozenset({WalletType.DEPOSIT_WALLET, WalletType.POLY_PROXY, WalletType.GNOSIS_SAFE})
REGION_WORDS = {
    GM.UNRESTRICTED: "API Unrestricted",
    GM.FRONTEND_CLOSE_ONLY_API_OPEN: "Frontend Close-Only / API Open (e.g. NL, IE, JP, KR)",
    GM.CLOSE_ONLY: "Close-Only — New Orders Blocked (e.g. US, DE, GB, FR)",
    GM.FULLY_BLOCKED: "Fully Blocked",
    GM.UNKNOWN: "Region not checked",
}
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
    classification = classify_geoblock(probe or {})
    return classification, (probe["country"].upper() if classification != GM.UNKNOWN else "")


def direct_deposit(chain_id: str, token_address: str) -> bool:
    return any(a.chain_id == chain_id and a.token_address.lower() == token_address.lower() for a in DIRECT)


def wallet_type(settings: Settings) -> WalletType | None:
    if settings.connection_mode in V2:
        return WalletType.DEPOSIT_WALLET
    return settings.polymarket_wallet_type if settings.connection_mode in LEGACY else None


# --- Recorded grant evidence -------------------------------------------------------------


async def record_grant(db: Database, settings: Settings, evidence: SessionGrantEvidence) -> None:
    """Keep the latest evidence per holder and signer. Public addresses and flags only."""
    if evidence.verified_at or evidence.registry_active:
        await save_session_grant(db, evidence)
        return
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
        """SELECT p.holder_address, p.owner_address, p.environment, g.* FROM session_grants g
           JOIN account_profiles p USING (account_id)
           WHERE p.holder_address = ? AND g.signer_address = ? COLLATE NOCASE
           ORDER BY p.environment='production' DESC, g.verified_at DESC""",
        (holder, signer),
    )
    if not rows:
        return None
    r = rows[0]
    if r["environment"] == "production":
        try:
            return await load_session_grant(db, holder=holder, signer=signer, owner=r["owner_address"])
        except (PermissionError, ValueError):
            return None
    # Legacy dashboard-only records are declarations, never proof of authority.
    return SessionGrantEvidence(
        holder_address=r["holder_address"], signer_address=r["signer_address"], owner_address=r["owner_address"],
        scopes=tuple(json.loads(r["scopes_json"])), valid_until=r["valid_until"],
    )


async def verified_holder(db: Database, settings: Settings) -> bool:
    holder = settings.holder_address
    if not holder:
        return False
    if settings.connection_mode == CM.SESSION_KEY:
        signer = signer_address(settings)
        grant = await stored_grant(db, holder, signer)
        return bool(
            grant and grant.owner_address.lower() == settings.owner_address.lower()
            and not grant_problem(grant, holder, signer, utc_now())
        )
    rows = await db.conn.execute_fetchall(
        """SELECT 1 FROM account_profiles
           WHERE environment='production' AND chain_id=137 AND connection_mode=?
             AND wallet_type='deposit_wallet' AND holder_address=? AND signer_address=owner_address
             AND owner_address=?""",
        (settings.connection_mode, holder, settings.owner_address or settings.relayer_api_key_address),
    )
    return bool(rows)


def grant_problem(grant: SessionGrantEvidence | None, holder: str, signer: str, now: datetime) -> str | None:
    if grant is None:
        return "Authorize the session signer for CLOB trading on the Deposit Wallet, then verify it."
    if not (grant.verified_at and grant.verified_at.tzinfo and grant.verified_at <= now and grant.registry_active):
        return "The session grant is recorded but not verified on-chain yet."
    until = grant.valid_until
    if not until or not until.tzinfo or until <= now:
        return "The session grant has expired. Ask the owner to renew it."
    if tuple(scope.upper() for scope in grant.scopes) != ("CLOB",) or grant.withdraw_capable:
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
    holder = (s.holder_address or s.polymarket_funder_address).strip()
    signer = signer_address(s)
    kind = wallet_type(s)
    sponsored = mode == CM.SESSION_KEY
    warnings: list[str] = []
    blocking = live_configuration_issues(s)
    if mode == CM.SESSION_KEY:
        if not signer:
            blocking.append("Generate the session signer on this server.")
        elif problem := grant_problem(grant, holder, signer, now or utc_now()):
            blocking.append(problem)
        elif grant.owner_address.lower() != s.owner_address.lower():
            blocking.append("The grant is for a different owner.")
        warnings.append("A CLOB session cannot merge, redeem or withdraw.")
    elif mode != CM.OBSERVE:
        grant = None
        signer = s.owner_address or (
            s.relayer_api_key_address if mode == CM.RELAYER_ACCOUNT else
            holder if mode == CM.ALLOWLISTED_EOA else ""
        )
        if not signer:
            blocking.append("Set the wallet owner address to verify the holder.")
    if mode != CM.OBSERVE and holder and signer:
        try:
            kind = account_wallet_type(s, checked_address(holder), checked_address(signer))
            if mode != CM.SESSION_KEY:
                sponsored = sponsorship_key(s, signer) is not None
        except (PermissionError, ValueError):
            blocking.append("The holder, signer or sponsorship does not match this connection.")
    can_sell = not blocking and geo in API_OPEN | {GM.CLOSE_ONLY}
    owner = can_sell and mode != CM.SESSION_KEY and (sponsored or kind == WalletType.EOA)
    if geo == GM.CLOSE_ONLY:
        blocking.append(f"Region {country or 'unknown'} is close-only: new orders are blocked.")
    elif geo == GM.FULLY_BLOCKED:
        blocking.append(f"Region {country} is fully blocked.")
    elif geo == GM.FRONTEND_CLOSE_ONLY_API_OPEN:
        warnings.append(f"polymarket.com is close-only in {country}; the API still takes orders.")
    elif geo == GM.UNKNOWN:
        blocking.append("Run the region check before trading.")
    return AccountReadiness(
        connection_mode=mode, wallet_type=kind, holder_address=holder, signer_address=signer,
        geoblock_mode=geo, country_code=country,
        region_code=str((probe or {}).get("region") or ""),
        can_buy=can_sell and geo in API_OPEN, can_sell=can_sell, can_merge=owner,
        can_redeem=owner, can_withdraw=owner, gas_sponsored=sponsored,
        session_grant=grant if mode == CM.SESSION_KEY else None, blocking_reasons=blocking, warnings=warnings,
    )
