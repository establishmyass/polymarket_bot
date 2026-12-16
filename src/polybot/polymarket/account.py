"""Public holder verification, owner enrollment and CLOB-only session evidence."""

import asyncio
import hashlib
import json
import re
from datetime import datetime, timedelta

import httpx
from eth_account import Account
from polymarket import AsyncSecureClient, BuilderApiKey, RelayerApiKey, SessionKeyKnownScope
from polymarket._internal.environment import PRODUCTION_CONFIG
from polymarket._internal.wallet import try_classify_wallet_type
from web3 import Web3

from polybot.config import Settings
from polybot.db import Database
from polybot.models import (
    AccountReadiness,
    ConnectionMode,
    GeoblockMode,
    SessionGrantEvidence,
    WalletType,
    utc_now,
)

_FULL = {"IR", "SY", "CU", "KP", "UA-43", "UA-14", "UA-09"}
_CLOSE = {
    "AR",
    "AU",
    "BY",
    "BE",
    "BI",
    "BR",
    "CA-BC",
    "CA-ON",
    "CA-AB",
    "CA-QC",
    "CF",
    "CD",
    "ET",
    "FR",
    "DE",
    "IQ",
    "IT",
    "LB",
    "LY",
    "MM",
    "NZ",
    "NI",
    "PL",
    "RU",
    "SG",
    "SO",
    "SK",
    "SI",
    "SS",
    "SD",
    "TW",
    "TH",
    "GB",
    "US",
    "UM",
    "VE",
    "YE",
    "ZW",
}
_FRONTEND = {"IE", "JP", "NL", "KR", "MT"}
API_OPEN = {GeoblockMode.UNRESTRICTED, GeoblockMode.FRONTEND_CLOSE_ONLY_API_OPEN}
_SESSION_LIFETIME = timedelta(hours=4315)  # SDK 0.24 uses whole Unix seconds, short of 180 days.


def classify_geoblock(data: dict) -> GeoblockMode:
    """Combine the public IP result with the jurisdiction table, strongest restriction first."""
    if not isinstance(data, dict) or type(data.get("blocked")) is not bool:
        return GeoblockMode.UNKNOWN
    country, region = data.get("country"), data.get("region") or ""
    if not isinstance(country, str) or not isinstance(region, str):
        return GeoblockMode.UNKNOWN
    country, region = country.upper(), region.upper()
    if not re.fullmatch("[A-Z]{2}", country) or country in {"XX", "ZZ"}:
        return GeoblockMode.UNKNOWN
    division = region.removeprefix(country + "-")
    if country in {"CA", "UA"} and not re.fullmatch(
        "[A-Z]{2}" if country == "CA" else "[0-9]{2}", division
    ):
        return GeoblockMode.UNKNOWN
    if {country, f"{country}-{division}"} & _FULL:
        return GeoblockMode.FULLY_BLOCKED
    if {country, f"{country}-{division}"} & _CLOSE:
        return GeoblockMode.CLOSE_ONLY
    if country in _FRONTEND:
        return GeoblockMode.FRONTEND_CLOSE_ONLY_API_OPEN
    return GeoblockMode.UNKNOWN if data["blocked"] else GeoblockMode.UNRESTRICTED


async def check_geoblock(*, monitor: bool = False) -> AccountReadiness:
    try:
        async with httpx.AsyncClient(timeout=8, follow_redirects=False) as http:
            response = await http.get("https://polymarket.com/api/geoblock")
            response.raise_for_status()
            data = response.json()
    except (httpx.HTTPError, ValueError):
        raise RuntimeError("Geographic eligibility check unavailable") from None
    mode = classify_geoblock(data)
    if mode == GeoblockMode.UNKNOWN or (not monitor and mode not in API_OPEN):
        raise PermissionError("Geographic eligibility denied or unverified")
    result = AccountReadiness(
        geoblock_mode=mode, country_code=data["country"].upper(), region_code=data.get("region") or "",
    )
    if result.country_code == "MT":
        result.warnings.append("Malta has a sports-only frontend restriction.")
    return result


def checked_address(value: str) -> str:
    if (
        not isinstance(value, str)
        or not re.fullmatch("0x[a-fA-F0-9]{40}", value)
        or not int(value, 16)
    ):
        raise ValueError("Expected a nonzero Polygon address")
    normalized = Web3.to_checksum_address(value)
    if value not in (normalized, value.lower()):
        raise ValueError("Invalid address checksum")
    return normalized


def builder_code(value: str) -> str:
    if value and not re.fullmatch(r"0x[0-9a-fA-F]{64}", value):
        raise ValueError("Expected a bytes32 builder code")
    return value.lower()


def _derived_type(owner: str, holder: str) -> str | None:
    # classify_account guesses SESSION_KEY for every unknown wallet, including a typo.
    return try_classify_wallet_type(
        signer=owner, wallet=holder, config=PRODUCTION_CONFIG.wallet_derivation
    )


def account_wallet_type(settings: Settings, holder: str, signer: str) -> WalletType:
    mode = settings.connection_mode
    if mode == ConnectionMode.OBSERVE:
        raise PermissionError("Observe mode cannot authenticate or sign")
    owner = checked_address(settings.owner_address or signer)
    derived = _derived_type(owner, holder)
    if mode == ConnectionMode.SESSION_KEY:
        if derived != "DEPOSIT_WALLET" or _derived_type(signer, holder) is not None:
            raise PermissionError(
                "Session requires a separate signer and verified Deposit Wallet owner"
            )
    elif owner != signer or derived is None:
        raise PermissionError("Signer does not control the configured holder")
    if (
        (mode == ConnectionMode.ALLOWLISTED_EOA) != (derived == "EOA")
        or mode in (ConnectionMode.BUILDER_BOT, ConnectionMode.RELAYER_ACCOUNT)
        and derived != "DEPOSIT_WALLET"
        or mode == ConnectionMode.LEGACY_SMART_WALLET
        and derived not in ("POLY_PROXY", "GNOSIS_SAFE")
    ):
        raise PermissionError("Wallet type does not match the connection mode")
    wallet_type = WalletType(derived.lower())
    if (
        settings.polymarket_wallet_type != WalletType.EOA
        and settings.polymarket_wallet_type != wallet_type
    ):
        raise PermissionError("Configured wallet type does not match holder")
    return wallet_type


def sponsorship_key(settings: Settings, signer: str) -> RelayerApiKey | BuilderApiKey | None:
    mode = settings.connection_mode
    if mode in (ConnectionMode.SESSION_KEY, ConnectionMode.OBSERVE, ConnectionMode.ALLOWLISTED_EOA):
        return None
    if mode == ConnectionMode.RELAYER_ACCOUNT or (
        mode == ConnectionMode.LEGACY_SMART_WALLET and settings.relayer_api_key
    ):
        if (
            not settings.relayer_api_key
            or not settings.relayer_api_key.get_secret_value().strip()
            or checked_address(settings.relayer_api_key_address) != signer
        ):
            raise PermissionError("Relayer key and verified issuer required")
        return RelayerApiKey(key=settings.relayer_api_key.get_secret_value(), address=signer)
    fields = (
        settings.builder_api_key,
        settings.builder_api_secret,
        settings.builder_api_passphrase,
    )
    if mode == ConnectionMode.LEGACY_SMART_WALLET and not any(fields):
        return None
    if not all(fields) or not all(f.get_secret_value().strip() for f in fields):
        raise PermissionError("Complete builder sponsorship credentials required")
    return BuilderApiKey(
        key=settings.builder_api_key.get_secret_value(),
        secret=settings.builder_api_secret.get_secret_value(),
        passphrase=settings.builder_api_passphrase.get_secret_value(),
    )


def session_account(settings: Settings):
    if settings.connection_mode != ConnectionMode.SESSION_KEY or not settings.session_private_key:
        raise PermissionError("A separate session private key is required")
    try:
        return Account.from_key(settings.session_private_key.get_secret_value())
    except Exception:
        raise PermissionError("Invalid session private key") from None


def _owner_identity(owner: AsyncSecureClient) -> tuple[str, str]:
    signer, holder = checked_address(owner.signer), checked_address(owner.wallet)
    if owner.wallet_type != "DEPOSIT_WALLET" or _derived_type(signer, holder) != "DEPOSIT_WALLET":
        raise PermissionError("Deposit Wallet owner required")
    return signer, holder


def validate_session_grant(
    grant: SessionGrantEvidence, *, holder: str, signer: str, owner: str, now: datetime | None = None,
) -> None:
    now = now or utc_now()
    verified, expiry = grant.verified_at, grant.valid_until
    if (
        checked_address(grant.holder_address) != holder
        or checked_address(grant.signer_address) != signer
        or checked_address(grant.owner_address) != owner
        or _derived_type(owner, holder) != "DEPOSIT_WALLET"
        or _derived_type(signer, holder) is not None
        or grant.scopes != ("CLOB",)
        or not grant.registry_active
        or grant.withdraw_capable
        or not verified
        or not verified.tzinfo
        or verified > now
        or not expiry
        or not expiry.tzinfo
        or not now < expiry <= verified + _SESSION_LIFETIME
    ):
        raise PermissionError("Invalid, expired or unauthorized CLOB session grant")


def _grant_hash(grant: SessionGrantEvidence) -> str:
    # Older builds minted indistinguishable "verified" grants from empty order lists.
    return hashlib.sha256(b"owner-registry-v1\0" + grant.model_dump_json().encode()).hexdigest()


async def save_session_grant(db: Database, grant: SessionGrantEvidence) -> None:
    """Persist only owner-verified public facts. The hash detects inconsistent records."""
    holder = checked_address(grant.holder_address)
    signer = checked_address(grant.signer_address)
    owner = checked_address(grant.owner_address)
    validate_session_grant(grant, holder=holder, signer=signer, owner=owner)
    grant = grant.model_copy(
        update={
            "holder_address": holder,
            "signer_address": signer,
            "owner_address": owner,
        }
    )
    account_id = f"137:production:{holder.lower()}"
    stamp = grant.verified_at.isoformat()
    async with db.write_tx() as conn:
        await conn.execute(
            """INSERT INTO account_profiles
               (account_id,environment,connection_mode,wallet_type,holder_address,
                signer_address,owner_address,updated_at)
               VALUES (?,'production','session_key','deposit_wallet',?,?,?,?)
               ON CONFLICT(account_id) DO NOTHING""",
            (account_id, holder, signer, owner, stamp),
        )
        await conn.execute(
            """INSERT OR REPLACE INTO session_grants
               (grant_id,account_id,signer_address,scopes_json,valid_until,verified_at,
                registry_active,withdraw_capable,evidence_hash) VALUES (?,?,?,?,?,?,1,0,?)""",
            (
                f"{account_id}:{signer.lower()}",
                account_id,
                signer,
                json.dumps(grant.scopes),
                grant.valid_until.isoformat(),
                stamp,
                _grant_hash(grant),
            ),
        )


async def load_session_grant(
    db: Database, *, holder: str, signer: str, owner: str
) -> SessionGrantEvidence:
    rows = await db.conn.execute_fetchall(
        """SELECT g.*,p.holder_address,p.owner_address FROM session_grants g
           JOIN account_profiles p USING(account_id)
           WHERE p.environment='production' AND p.chain_id=137 AND p.holder_address=?
             AND p.wallet_type='deposit_wallet' AND g.signer_address=?""",
        (holder, signer),
    )
    if len(rows) != 1:
        raise PermissionError("Missing owner-verified CLOB session grant")
    row = rows[0]
    grant = SessionGrantEvidence.model_validate(
        dict(row) | {"scopes": json.loads(row["scopes_json"])}
    )
    if not grant.registry_active or _grant_hash(grant) != row["evidence_hash"]:
        raise PermissionError("Session evidence changed")
    validate_session_grant(grant, holder=holder, signer=signer, owner=owner)
    return grant


async def registry_grant(owner: AsyncSecureClient, session_address: str) -> SessionGrantEvidence:
    signer = checked_address(session_address)
    owner_address, holder = _owner_identity(owner)
    try:
        keys = await owner.fetch_session_keys()
    except Exception:
        raise PermissionError("Session registry verification failed") from None
    entries = [key for key in keys if key.address.lower() == signer.lower()]
    if len(entries) != 1:
        raise PermissionError("Session is not active in the owner's registry")
    key = entries[0]
    grant = SessionGrantEvidence(
        holder_address=holder,
        signer_address=signer,
        owner_address=owner_address,
        scopes=key.scopes,
        valid_until=key.valid_until,
        verified_at=utc_now(),
        registry_active=True,
        withdraw_capable=False,
    )
    validate_session_grant(grant, holder=holder, signer=signer, owner=owner_address)
    return grant


async def authorize_clob_session_key(
    owner: AsyncSecureClient,
    session_address: str,
    *,
    db: Database,
    idempotency_key: str | None = None,
) -> SessionGrantEvidence:
    """Owner-side only. The SDK waits for confirmation, then we verify the active registry."""
    _, holder = _owner_identity(owner)
    signer = checked_address(session_address)
    if _derived_type(signer, holder) is not None:
        raise PermissionError("A separate session signer is required")
    result = await owner.authorize_session_key(
        address=signer,
        scopes=(SessionKeyKnownScope.CLOB,),
        idempotency_key=idempotency_key,
    )
    grant = await registry_grant(owner, signer)
    if (
        result.session_key.address.lower() != signer.lower()
        or result.session_key.scopes != grant.scopes
        or result.session_key.valid_until != grant.valid_until
    ):
        raise PermissionError("Authorization differs from registry")
    await save_session_grant(db, grant)
    return grant


async def revoke_clob_session_key(
    owner: AsyncSecureClient,
    session_address: str,
    *,
    db: Database,
    idempotency_key: str | None = None,
) -> None:
    _, holder = _owner_identity(owner)
    signer = checked_address(session_address)
    # Disable local use even if the owner loses the revocation acknowledgement.
    async with db.write_tx() as conn:
        await conn.execute(
            """UPDATE session_grants SET registry_active=0 WHERE signer_address=?
               AND account_id IN (SELECT account_id FROM account_profiles
                                  WHERE chain_id=137 AND environment='production' AND holder_address=?)""",
            (signer, holder),
        )
    await owner.revoke_session_key(address=signer, idempotency_key=idempotency_key)
    if any(key.address.lower() == signer.lower() for key in await owner.fetch_session_keys()):
        raise PermissionError("Session still present after revocation")


async def provision_builder_deposit_wallet(settings: Settings, *, confirmed: bool = False) -> str:
    """The sole operation allowed to omit the existing wallet and trigger SDK deployment."""
    from polybot.polymarket.wallet_chain import load_wallet

    if (
        confirmed is not True
        or settings.connection_mode != ConnectionMode.BUILDER_BOT
        or settings.holder_address
        or settings.polymarket_funder_address
    ):
        raise PermissionError(
            "New Deposit Wallet provisioning requires explicit owner confirmation"
        )
    await check_geoblock()
    account = await asyncio.to_thread(load_wallet, settings)
    if settings.owner_address and checked_address(settings.owner_address) != account.address:
        raise PermissionError("Owner does not match configured signer")
    key = sponsorship_key(settings, account.address)
    try:
        client = await AsyncSecureClient.create(private_key=Web3.to_hex(account.key), api_key=key)
    except Exception:
        raise RuntimeError(
            "Deposit Wallet provisioning outcome unknown. Verify before retrying."
        ) from None
    try:
        owner, holder = _owner_identity(client)
        if owner != account.address:
            raise PermissionError("Unexpected provisioned wallet owner")
        return holder
    finally:
        await client.close()


async def inspect_account(
    settings: Settings,
    *,
    signer_address: str = "",
    providers=None,
    db: Database | None = None,
) -> AccountReadiness:
    """Public deployment and funding inspection, including before live mode. No key is unlocked."""
    from polybot.polymarket.wallet_chain import configured_holder, verify_deployment

    profile = await check_geoblock(monitor=True)
    profile.connection_mode = settings.connection_mode
    if settings.connection_mode == ConnectionMode.OBSERVE:
        profile.blocking_reasons.append("observe_only")
        if not (settings.holder_address or settings.polymarket_funder_address):
            return profile
    holder = configured_holder(settings)
    signer = checked_address(signer_address or settings.owner_address)
    if settings.connection_mode == ConnectionMode.OBSERVE:
        derived = _derived_type(signer, holder)
        if not derived:
            raise PermissionError("Cannot verify the public owner")
        wallet_type = WalletType(derived.lower())
    else:
        wallet_type = account_wallet_type(settings, holder, signer)
    await verify_deployment(settings, holder, wallet_type, providers=providers)
    profile.holder_address, profile.signer_address = holder, signer
    profile.wallet_type = wallet_type
    if settings.connection_mode == ConnectionMode.SESSION_KEY and db is not None:
        profile.session_grant = await load_session_grant(
            db, holder=holder, signer=signer, owner=checked_address(settings.owner_address)
        )
    if profile.geoblock_mode not in API_OPEN:
        profile.blocking_reasons.append(profile.geoblock_mode.value)
    if wallet_type == WalletType.EOA and settings.polymarket_verified_eoa.lower() != holder.lower():
        profile.blocking_reasons.append("unverified_eoa")
    return profile
