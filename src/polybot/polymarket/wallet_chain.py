"""Explicit key custody and a single durable Polygon sender for each signer."""

import asyncio
import hashlib
import json
import os
import re
import secrets
import stat
import time
from collections.abc import Sequence
from datetime import timedelta
from decimal import ROUND_CEILING, Decimal
from pathlib import Path
from uuid import uuid4
from weakref import WeakValueDictionary

from eth_abi import encode
from eth_account import Account
from eth_account.signers.local import LocalAccount
from polymarket import AsyncSecureClient
from polymarket._internal.actions.relayer.poll import fetch_gasless_transaction
from polymarket._internal.environment import PRODUCTION_CONFIG
from polymarket.calls import (
    MAX_UINT256,
    TransactionCall,
    erc20_approval_call,
    erc20_transfer_call,
    erc1155_set_approval_for_all_call,
)
from web3 import AsyncHTTPProvider, AsyncWeb3, Web3
from web3.eth import AsyncEth
from web3.exceptions import TransactionNotFound
from web3.middleware import ExtraDataToPOAMiddleware

from polybot.config import Settings
from polybot.db import Database
from polybot.models import (
    ConnectionMode,
    OrderSide,
    SettlementRoute,
    TradingMode,
    WalletBalances,
    WalletType,
    WithdrawalRecord,
    utc_now,
)
from polybot.polymarket.account import (
    account_wallet_type,
    checked_address,
    session_account,
    sponsorship_key,
)
from polybot.polymarket.book import Number, decimal
from polybot.polymarket.execution import pending_cash, spendable_profit
from polybot.security import (
    check_secret_path,
    read_secret_file,
    resolve_password_verifier,
    verify_password_async,
)

# Reviewed Polygon proxies: https://docs.polymarket.com/resources/contracts
CHAIN_ID = 137
PUSD = "0xC011a7E12a19f7B1f670d46F03B03f3342E82DFB"
USDCE = "0x2791Bca1f2de4661ED88A30C99A7a9449Aa84174"
USDC = "0x3c499c542cEF5E3811e1192ce70d8cC03d5c3359"
COLLATERAL_ONRAMP = "0x93070a847efEf7F70739046A929D47a521F5B8ee"
COLLATERAL_OFFRAMP = "0x2957922Eb93258b93368531d39fAcCA3B4dC5854"
CTF = "0x4D97DCd97eC945f40cF65F87097ACe5EA0476045"
CTF_EXCHANGE_V2 = "0xE111180000d2663C0091e4f400237545B87B996B"
NEG_RISK_CTF_EXCHANGE = "0xe2222d279d744050d28e00520010520000310F59"
NEG_RISK_ADAPTER = "0xd91E80cF2E7be2e162c6513ceD06f1dD0dA35296"
CTF_ADAPTER = "0xAdA100Db00Ca00073811820692005400218FcE1f"
NEG_RISK_CTF_ADAPTER = "0xadA2005600Dec949baf300f4C6120000bDB6eAab"
EXCHANGE_V3 = "0xe3333700cA9d93003F00f0F71f8515005F6c00Aa"
POSITION_MANAGER = "0x006F54F7f9A22e0000CC2AB60031000000ae9fEF"
ROUTER = "0x12121212006e4CD160D18e3f00711DA5c3372600"
PERPS_DEPOSIT = PRODUCTION_CONFIG.perps_deposit_contract
AUTO_REDEEMER = PRODUCTION_CONFIG.auto_redeem_operator

EXCHANGES = {
    SettlementRoute.V1_STANDARD: CTF_EXCHANGE_V2,
    SettlementRoute.V1_NEGRISK: NEG_RISK_CTF_EXCHANGE,
    SettlementRoute.V2_EXCHANGE_V3: EXCHANGE_V3,
}
ADAPTERS = {
    SettlementRoute.V1_STANDARD: CTF_ADAPTER,
    SettlementRoute.V1_NEGRISK: NEG_RISK_CTF_ADAPTER,
    SettlementRoute.V2_EXCHANGE_V3: ROUTER,
}
TOKENS = {"pUSD": PUSD, "USDC.e": USDCE}
# SDK 0.24 omits both V1 NegRiskAdapter permissions. Never approve an arbitrary remote target.
PUSD_SPENDERS = (*EXCHANGES.values(), *ADAPTERS.values(), NEG_RISK_ADAPTER, PERPS_DEPOSIT)
OPERATORS = {
    CTF: (
        CTF_EXCHANGE_V2,
        NEG_RISK_CTF_EXCHANGE,
        CTF_ADAPTER,
        NEG_RISK_CTF_ADAPTER,
        AUTO_REDEEMER,
        PRODUCTION_CONFIG.binary_module,
        PRODUCTION_CONFIG.neg_risk_module,
        NEG_RISK_ADAPTER,
    ),
    POSITION_MANAGER: (ROUTER, EXCHANGE_V3, AUTO_REDEEMER),
}
CONTRACTS = {
    *TOKENS.values(),
    USDC,
    COLLATERAL_ONRAMP,
    COLLATERAL_OFFRAMP,
    CTF,
    NEG_RISK_ADAPTER,
    POSITION_MANAGER,
    *EXCHANGES.values(),
    *ADAPTERS.values(),
    *PUSD_SPENDERS,
    *OPERATORS[CTF],
}
SCALE = 1_000_000


def trading_approval_targets(*, include_perps: bool = False) -> tuple[tuple[str, str], ...]:
    return (
        *((PUSD, s) for s in PUSD_SPENDERS if include_perps or s != PERPS_DEPOSIT),
        *((token, s) for token, operators in OPERATORS.items() for s in operators),
    )


def _password(settings: Settings, password: str | None) -> str:
    if password is None:
        password = (
            read_secret_file(Path(settings.wallet_password_file)).rstrip("\r\n")
            if settings.wallet_password_file
            else os.getenv("WALLET_PASSWORD", "")
        )
    if not password.strip():
        raise ValueError("A wallet passphrase is required")
    return password


def initialize_wallet(settings: Settings) -> str:
    """Create the two owner-only files once, sharing the same checks with the CLI and panel."""
    keystore = settings.keystore_path
    password_file = Path(settings.wallet_password_file or keystore.with_name("wallet.password"))
    check_secret_path(keystore)
    check_secret_path(password_file)
    if password_file.absolute() == keystore.absolute():
        raise ValueError("Passphrase and keystore paths must be distinct")
    if keystore.exists() or settings.polymarket_private_key:
        raise FileExistsError("Refusing to replace an existing wallet")
    keystore.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    if keystore.parent.stat().st_mode & 0o077:
        raise PermissionError("Wallet directory must have mode 0700")
    if password_file.exists():
        passphrase = read_secret_file(password_file).rstrip("\r\n")
        if len(passphrase) < 12:
            raise ValueError("Passphrase must contain at least 12 characters")
    else:
        password_file.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        passphrase = secrets.token_urlsafe(32)
        fd = os.open(password_file, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            stream.write(passphrase + "\n")
            stream.flush()
            os.fsync(stream.fileno())
    return create_keystore(settings, passphrase)


def create_keystore(settings: Settings, password: str | None = None) -> str:
    """Explicit setup only. Atomic no-replace publication, including concurrent setup."""
    path = settings.keystore_path
    check_secret_path(path)
    if path.exists():
        raise FileExistsError("Refusing to replace an existing wallet")
    password = _password(settings, password)
    account = Account.create()
    data = json.dumps(Account.encrypt(account.key, password)).encode()
    temp = f".wallet-{uuid4().hex}"
    old = os.umask(0o077)
    try:
        path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        directory = os.open(path.parent, os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            info = os.fstat(directory)
            if info.st_uid != os.getuid() or stat.S_IMODE(info.st_mode) != 0o700:
                raise PermissionError(
                    "Wallet directory must be owned by the operator and mode 0700"
                )
            fd = os.open(
                temp, os.O_EXCL | os.O_CREAT | os.O_NOFOLLOW | os.O_WRONLY, 0o600, dir_fd=directory
            )
            try:
                with os.fdopen(fd, "wb") as stream:
                    stream.write(data)
                    stream.flush()
                    os.fsync(fd)
                os.link(
                    temp,
                    path.name,
                    src_dir_fd=directory,
                    dst_dir_fd=directory,
                    follow_symlinks=False,
                )
            finally:
                os.unlink(temp, dir_fd=directory)
                os.fsync(directory)
        finally:
            os.close(directory)
    finally:
        os.umask(old)
    return account.address


def load_wallet(settings: Settings, password: str | None = None) -> LocalAccount:
    """Unlock an existing key. Corruption never selects a different credential."""
    path = settings.keystore_path
    check_secret_path(path)
    if not path.exists():
        if (
            settings.polymarket_private_key
            and not settings.wallet_keystore_path
            and not settings.wallet_password_file
        ):
            try:
                return Account.from_key(settings.polymarket_private_key.get_secret_value())
            except Exception:
                raise ValueError("Invalid configured wallet key") from None
        raise FileNotFoundError("Wallet keystore missing. Use explicit setup to create a wallet.")
    if stat.S_IMODE(path.parent.stat().st_mode) != 0o700:
        raise PermissionError("Wallet directory must have mode 0700")
    data = read_secret_file(path)
    password = _password(settings, password)
    try:
        keystore = json.loads(data)
        account = Account.from_key(Account.decrypt(keystore, password))
        if account.address.lower() != Web3.to_checksum_address(keystore["address"]).lower():
            raise ValueError
        return account
    except Exception:
        raise ValueError("Cannot unlock or verify wallet keystore") from None


def raw_units(amount: Number) -> int:
    value = decimal(amount)
    if (
        not Decimal("0.000001") <= value < Decimal(2**256 - 1) / SCALE
        or len(value.as_tuple().digits) > 84
    ):
        raise ValueError("Amount outside the supported range")
    numerator, denominator = value.as_integer_ratio()
    units, remainder = divmod(numerator * SCALE, denominator)
    if not 0 < units < 2**256 - 1 or remainder:
        raise ValueError("Expected a positive amount with at most six decimals")
    return units


def validate_destination(address: str, holder: str) -> None:
    if (
        not Web3.is_checksum_address(address)
        or not int(address, 16)
        or address.lower() == holder.lower()
        or address in CONTRACTS
    ):
        raise ValueError(
            "Expected a non-zero, non-self EIP-55 withdrawal address outside protocol contracts"
        )


def _review_hash(row: dict) -> str:
    fields = [
        str(row[key])
        for key in (
            "id",
            "mode",
            "actor",
            "action_request_id",
            "token_address",
            "token_symbol",
            "amount_raw",
            "destination_address",
            "expires_at",
        )
    ]
    return hashlib.sha256(json.dumps(fields).encode()).hexdigest()


async def request_withdrawal(
    db: Database,
    mode: TradingMode,
    holder: str,
    amount: Number,
    destination: str,
    *,
    actor: str,
    token_symbol: str = "pUSD",
    action_request_id: str | None = None,
    checks: dict | None = None,
    ttl_minutes: int = 5,
) -> WithdrawalRecord:
    if TradingMode(mode).uses_real_funds:
        holder = Web3.to_checksum_address(holder)
        if not int(holder, 16):
            raise ValueError("Invalid source wallet")
    validate_destination(destination, holder)
    if mode == TradingMode.SHADOW:
        raise PermissionError("Shadow trading does not move funds")
    if token_symbol not in TOKENS or (mode == TradingMode.PAPER and token_symbol != "pUSD"):
        raise ValueError("Unsupported withdrawal token")
    units = raw_units(amount)
    if raw_units(float(decimal(amount))) != units:
        raise ValueError("Withdrawal amount is not representable in the account ledger")
    review = WithdrawalRecord(
        id=uuid4().hex,
        mode=mode,
        action_request_id=action_request_id,
        actor=actor,
        destination_address=destination,
        token_symbol=token_symbol,
        token_address=TOKENS[token_symbol],
        amount_raw=str(units),
        amount_usd=float(decimal(amount)),
        checks={
            **(checks or {}),
            "chain_id": CHAIN_ID,
            "source": holder,
            "arriving_token": token_symbol,
        },
        expires_at=utc_now() + timedelta(minutes=ttl_minutes),
    )
    review.checks["review_hash"] = _review_hash(
        review.model_dump() | {"expires_at": review.expires_at.isoformat()}
    )
    await db.create_withdrawal(review)
    return review


def validate_withdrawal(row: dict, mode: TradingMode, holder: str) -> int:
    checks = json.loads(row["checks_json"])
    validate_destination(row["destination_address"], holder)
    units = raw_units(row["amount_usd"])
    if (
        row["mode"] != mode
        or row["status"] != "sending"
        or str(units) != row["amount_raw"]
        or row["token_symbol"] not in TOKENS
        or TOKENS[row["token_symbol"]] != row["token_address"]
        or checks.get("source") != holder
        or checks.get("chain_id") != CHAIN_ID
        or checks.get("arriving_token") != row["token_symbol"]
        or checks.get("review_hash") != _review_hash(row)
    ):
        raise ValueError("Withdrawal does not match review")
    return units


async def book_withdrawal(db: Database, row: dict) -> None:
    """Caller owns the same transaction as receipt finalization."""
    amount = decimal(row["amount_raw"]) / SCALE
    mode = TradingMode(row["mode"])
    account = await db.get_account(mode)
    cash = decimal(account["cash_usd"])
    if row["token_symbol"] == "pUSD":
        cash -= amount
    now = utc_now().isoformat()
    cur = await db.conn.execute(
        """UPDATE withdrawals SET status='confirmed', completed_at=?
           WHERE id=? AND mode=? AND status IN ('sending','sent')""",
        (now, row["id"], mode),
    )
    if cur.rowcount != 1:
        raise RuntimeError("Withdrawal was already settled")
    await db.conn.execute(
        """UPDATE accounts SET cash_usd=?, total_withdrawn_usd=?, net_flows_usd=?, updated_at=?
           WHERE mode=?""",
        (
            float(cash),
            float(decimal(account["total_withdrawn_usd"]) + amount),
            float(decimal(account["net_flows_usd"]) - amount),
            now,
            mode,
        ),
    )

    if row["action_request_id"]:
        await db.conn.execute(
            """UPDATE action_requests SET status='withdrawn', decided_by=?, decided_at=?, resolved_at=?
               WHERE id=? AND mode=? AND status IN ('open','snoozed')""",
            (row["actor"], now, now, row["action_request_id"], mode),
        )


async def claim_withdrawal(db: Database, withdrawal_id: str, mode: TradingMode) -> bool:
    if await db.claim_pending_withdrawal(withdrawal_id, mode):
        return True
    now = utc_now().isoformat()
    async with db.write_tx() as conn:
        await conn.execute(
            """UPDATE withdrawals SET status='expired',completed_at=?
               WHERE id=? AND mode=? AND status='pending' AND expires_at<=?""",
            (now, withdrawal_id, mode, now),
        )
    return False


async def confirm_paper_withdrawal(db: Database, withdrawal_id: str) -> bool:
    if not await claim_withdrawal(db, withdrawal_id, TradingMode.PAPER):
        return False
    return await settle_paper_withdrawal(db, withdrawal_id)


async def settle_paper_withdrawal(db: Database, withdrawal_id: str) -> bool:
    mode = TradingMode.PAPER
    async with db.write_tx() as conn:
        row = await db.get_withdrawal(withdrawal_id)
        try:
            amount = Decimal(validate_withdrawal(row, mode, "paper")) / SCALE
            reserved = await pending_cash(db, mode, exclude_withdrawal=withdrawal_id)
            if (
                row["token_symbol"] != "pUSD"
                or decimal((await db.get_account(mode))["cash_usd"]) < amount + reserved
            ):
                raise ValueError
        except ValueError:
            await conn.execute(
                """UPDATE withdrawals SET status='failed', error='invalid_or_unavailable', completed_at=?
                   WHERE id=? AND mode='paper' AND status='sending'""",
                (utc_now().isoformat(), withdrawal_id),
            )
            return False
        await book_withdrawal(db, row)
    return True


_locks: WeakValueDictionary[tuple[int, str], asyncio.Lock] = WeakValueDictionary()
_TRANSFER = Web3.keccak(text="Transfer(address,address,uint256)")


def _call(target: str, signature: str, *args) -> TransactionCall:
    types = signature.split("(")[1][:-1].split(",")
    data = Web3.keccak(text=signature)[:4] + encode(types, args)
    return TransactionCall(to=target, data=Web3.to_hex(data))


def _received(receipt: dict, token: str, recipient: str, sender: str | None = None) -> int:
    total = 0
    for log in receipt["logs"]:
        topics = log["topics"]
        if (
            log["address"].lower() == token.lower()
            and len(topics) == 3
            and topics[0] == _TRANSFER
            and int.from_bytes(topics[2], "big") == int(recipient, 16)
            and (sender is None or int.from_bytes(topics[1], "big") == int(sender, 16))
        ):
            total += int.from_bytes(log["data"], "big")
    return total


def ledger(route: SettlementRoute) -> str:
    return POSITION_MANAGER if route == SettlementRoute.V2_EXCHANGE_V3 else CTF


def _web3(url: str) -> AsyncWeb3:
    client = AsyncWeb3(
        AsyncHTTPProvider(url, request_kwargs={"timeout": 8}, exception_retry_configuration=None)
    )
    client.middleware_onion.inject(ExtraDataToPOAMiddleware, layer=0)
    return client


def configured_holder(settings: Settings) -> str:
    configured = settings.holder_address.strip() or settings.polymarket_funder_address.strip()
    holder = checked_address(configured)
    if holder in CONTRACTS or (
        settings.polymarket_funder_address
        and checked_address(settings.polymarket_funder_address.strip()) != holder
    ):
        raise ValueError("Invalid funding holder address")
    return holder


async def _fresh_rpc(providers: Sequence[AsyncWeb3], read=None):
    for provider in providers:
        try:
            async with asyncio.timeout(9):
                eth = provider.eth
                if await eth.chain_id == CHAIN_ID:
                    block = await eth.get_block("latest")
                    if -15 <= time.time() - block["timestamp"] <= 90:
                        return eth if read is None else await read(eth, block)
        except Exception:
            continue
    raise RuntimeError("No fresh Polygon mainnet RPC available")


async def verify_deployment(
    settings: Settings,
    holder: str,
    wallet_type: WalletType,
    *,
    providers=None,
) -> None:
    nodes = providers if providers is not None else [_web3(url) for url in settings.rpc_urls]
    try:
        code = await _fresh_rpc(nodes, lambda eth, _: eth.get_code(holder))
        if bool(code) != (wallet_type != WalletType.EOA):
            raise PermissionError("Unverified or undeployed funding wallet")
    finally:
        if providers is None:
            await asyncio.gather(*(node.provider.disconnect() for node in nodes))


class WalletChain:
    """One Polygon sender. There is no unrestricted send or sign API."""

    def __init__(
        self,
        settings: Settings,
        db: Database,
        account: LocalAccount,
        *,
        providers: Sequence[AsyncWeb3] | None = None,
    ):
        self.mode = TradingMode(settings.trading_mode)
        if not self.mode.uses_real_funds:
            raise PermissionError("Polygon sending requires live mode")
        self.settings, self.db, self.account = settings, db, account
        self.signer = Web3.to_checksum_address(account.address)
        self.connection_mode = ConnectionMode(settings.connection_mode)
        self.holder = configured_holder(settings)
        self.wallet_type = account_wallet_type(settings, self.holder, self.signer)
        if (
            self.connection_mode == ConnectionMode.SESSION_KEY
            and session_account(settings).address != self.signer
        ):
            raise PermissionError("Session signer mismatch")
        self._owner: AsyncSecureClient | None = None
        self.lock = _locks.setdefault((CHAIN_ID, self.holder), asyncio.Lock())
        self._providers = (
            list(providers) if providers is not None else [_web3(url) for url in settings.rpc_urls]
        )
        self._owned = providers is None
        self._check_live()
        for suffix in ("", "-wal", "-shm"):
            path = Path(str(db.db_path) + suffix)
            if path.exists():
                check_secret_path(path)
                os.chmod(path, 0o600, follow_symlinks=False)

    def _check_live(self) -> None:
        if (
            self.settings.trading_mode != self.mode
            or self.settings.connection_mode != self.connection_mode
            or self.holder != configured_holder(self.settings)
            or self.wallet_type != account_wallet_type(self.settings, self.holder, self.signer)
        ):
            raise PermissionError("Wallet or trading mode changed")

    def require_sender(self) -> None:
        self._check_live()
        if self.connection_mode == ConnectionMode.SESSION_KEY:
            raise PermissionError("CLOB session signers cannot move funds or modify approvals")
        if self.wallet_type == WalletType.EOA:
            if self.settings.polymarket_verified_eoa.lower() != self.holder.lower():
                raise PermissionError("Allowlisted EOA required for Polygon sends")
        elif not self.gas_sponsored:
            raise PermissionError(
                "Manual holder action required. Proxy and Safe sends need a relayer."
            )

    @property
    def gas_sponsored(self) -> bool:
        return (
            self._owner is not None
            and self._owner.signer.lower() == self.signer.lower()
            and self._owner.wallet.lower() == self.holder.lower()
            and self._owner.wallet_type.lower() == self.wallet_type
            and self.connection_mode
            in (
                ConnectionMode.RELAYER_ACCOUNT,
                ConnectionMode.BUILDER_BOT,
                ConnectionMode.LEGACY_SMART_WALLET,
            )
        )

    def bind_sponsor(self, client: AsyncSecureClient) -> None:
        self._check_live()
        if not sponsorship_key(self.settings, self.signer):
            raise PermissionError("Owner sponsorship credentials required")
        self._owner = client
        if not self.gas_sponsored:
            self._owner = None
            raise PermissionError("Sponsor client identity mismatch")

    async def close(self) -> None:
        self._owner = None
        if self._owned:
            await asyncio.gather(*(provider.provider.disconnect() for provider in self._providers))

    async def _rpc(self, read=None):
        self._check_live()
        return await _fresh_rpc(self._providers, read)

    async def verify_holder(self) -> None:
        self._check_live()
        await verify_deployment(
            self.settings, self.holder, self.wallet_type, providers=self._providers
        )

    async def read_uint(
        self,
        target: str,
        signature: str,
        *args,
        eth: AsyncEth | None = None,
        block: str | int = "latest",
    ) -> int:
        if target not in CONTRACTS:
            raise ValueError("Unknown Polygon contract")
        call = _call(target, signature, *args)

        async def read(node, head):
            return await node.call(
                {"to": target, "data": call.data}, block_identifier=block, ccip_read_enabled=False
            )

        data = await read(eth, None) if eth is not None else await self._rpc(read)
        if len(data) != 32:
            raise RuntimeError("Unexpected Polygon contract response")
        return int.from_bytes(data, "big")

    async def balance(
        self, token: str, *, eth: AsyncEth | None = None, block: str | int = "latest"
    ) -> int:
        return await self.read_uint(token, "balanceOf(address)", self.holder, eth=eth, block=block)

    async def get_balances(self) -> WalletBalances:
        async def snapshot(eth, head):
            height = head["number"]
            return await asyncio.gather(
                *(self.balance(token, eth=eth, block=height) for token in (PUSD, USDCE, USDC)),
                eth.get_balance(self.holder, block_identifier=height),
            )

        pusd, usdce, native, pol = await self._rpc(snapshot)
        return WalletBalances(
            wallet_address=self.holder,
            signer_address=self.signer,
            wallet_type=self.wallet_type,
            pusd=pusd / SCALE,
            usdce=usdce / SCALE,
            usdc_native=native / SCALE,
            pol=pol / 10**18,
        )

    async def _journal(self, tx_id: str) -> dict | None:
        rows = await self.db.conn.execute_fetchall(
            """SELECT * FROM chain_tx_journal WHERE id=? AND mode=? AND chain_id=?
               AND LOWER(signer_address)=LOWER(?)""",
            (tx_id, self.mode, CHAIN_ID, self.signer),
        )
        return dict(rows[0]) if rows else None

    async def _active(self) -> list[dict]:
        rows = await self.db.conn.execute_fetchall(
            """SELECT * FROM chain_tx_journal WHERE mode IN ('live','canary') AND chain_id=?
               AND (LOWER(signer_address)=LOWER(?) OR json_extract(metadata_json,'$.holder')=?)
               AND status NOT IN ('finalized','reverted')
               ORDER BY nonce""",
            (CHAIN_ID, self.signer, self.holder),
        )
        return [dict(r) for r in rows]

    async def _next_nonce(self, eth: AsyncEth) -> int:
        if await self._active():
            raise RuntimeError("Polygon transaction pending or requires review")
        latest, pending = await asyncio.gather(
            eth.get_transaction_count(self.signer, "latest"),
            eth.get_transaction_count(self.signer, "pending"),
        )
        highest = await self.db.get_highest_journal_nonce(CHAIN_ID, self.signer)
        if pending != latest or highest is not None and latest != highest + 1:
            raise RuntimeError("Unreconciled Polygon nonce")
        return latest

    async def _envelope(self, eth: AsyncEth, call: TransactionCall) -> dict:
        if call.value or call.to not in CONTRACTS or not await eth.get_code(call.to):
            raise ValueError("Unsupported Polygon operation")
        tx = {"from": self.signer, "to": call.to, "data": call.data, "value": 0}
        simulated = await eth.call(tx, ccip_read_enabled=False)
        if call.to in TOKENS.values() and (
            len(simulated) != 32 or int.from_bytes(simulated, "big") != 1
        ):
            raise RuntimeError("Token simulation rejected")
        gas, tip, block, pol = await asyncio.gather(
            eth.estimate_gas(tx),
            eth.max_priority_fee,
            eth.get_block("latest"),
            eth.get_balance(self.signer),
        )
        gas = (gas * 120 + 99) // 100
        priority = min(tip, int(decimal(self.settings.max_priority_fee_gwei) * 10**9))
        maximum = 2 * block["baseFeePerGas"] + priority
        if (
            gas <= 0
            or priority < 0
            or maximum <= 0
            or maximum > decimal(self.settings.max_fee_per_gas_gwei) * 10**9
            or gas * maximum > decimal(self.settings.max_tx_gas_pol) * 10**18
            or pol - gas * maximum < decimal(self.settings.min_pol_gas) * 10**18
        ):
            raise RuntimeError("Polygon gas ceiling or POL reserve exceeded")
        return tx | dict(
            chainId=CHAIN_ID,
            type=2,
            gas=gas,
            maxFeePerGas=maximum,
            maxPriorityFeePerGas=priority,
            nonce=await self._next_nonce(eth),
        )

    async def _check_send_state(self) -> None:
        self.require_sender()
        if await self.db.get_runtime_setting("trading_mode", self.mode) != self.mode:
            raise PermissionError("Trading mode changed. Polygon sends are disabled.")
        if (await self.db.get_engine_state())["state"] == "stopped":
            raise PermissionError("Engine stopped. Polygon sends are disabled.")

    async def _relay(self, kind: str, tx_id: str, meta: dict) -> None:
        """Use only typed owner operations. Never replay a possibly submitted wallet batch."""
        owner = self._owner
        try:
            if kind == "approve":
                handle = await owner.approve_erc20(
                    token_address=meta["to"],
                    spender_address=meta["spender"],
                    amount=meta["amount"],
                )
            elif kind == "operator":
                handle = await owner.approve_erc1155_for_all(
                    token_address=meta["to"],
                    operator_address=meta["operator"],
                    approved=meta["approved"],
                )
            elif kind == "merge":
                handle = await owner.merge_positions(
                    condition_id=meta["condition_id"], amount=meta["expected_units"]
                )
            elif kind == "redeem":
                if meta["route"] == SettlementRoute.V2_EXCHANGE_V3:
                    (position_id,) = meta["expected_positions"]
                    handle = await owner.redeem_positions(position_id=position_id)
                else:
                    handle = await owner.redeem_positions(condition_id=meta["condition_id"])
            elif kind == "withdrawal":
                handle = await owner.transfer_erc20(
                    token_address=meta["receive_token"],
                    recipient_address=meta["recipient"],
                    amount=meta["expected_units"],
                )
            else:
                raise ValueError("Unsupported relayed operation")
            if not re.fullmatch(r"[a-zA-Z0-9_-]{1,128}", handle.transaction_id):
                raise ValueError("Missing relayer transaction ID")
            meta["relayer_id"] = handle.transaction_id
            await self.db.update_chain_tx(tx_id, status="relayed", metadata=meta)
            result = await handle.wait()
            await self._relay_confirmed(tx_id, meta, result)
        except Exception:
            raise RuntimeError(
                "Relayed transaction requires reconciliation before retrying"
            ) from None

    async def _relay_confirmed(self, tx_id: str, meta: dict, result) -> None:
        if result.transaction_id != meta["relayer_id"] or not re.fullmatch(
            r"0x[0-9a-fA-F]{64}", result.transaction_hash or ""
        ):
            raise RuntimeError("Unverified relayer confirmation")
        await self.db.update_chain_tx(
            tx_id, status="submitted", tx_hash=result.transaction_hash.lower()
        )

    async def _send_locked(
        self, kind: str, tx_id: str, call: TransactionCall, metadata: dict
    ) -> dict:
        await self._check_send_state()
        if not self.lock.locked():
            raise RuntimeError("Missing Polygon queue ownership")
        if await self._journal(tx_id):
            raise RuntimeError("Duplicate Polygon intent. Reconcile prior transaction.")
        eth = await self._rpc()
        if self.gas_sponsored:
            if await self._active():
                raise RuntimeError("Relayed transaction pending or requires review")
            tx = None
        else:
            tx = await self._envelope(eth, call)
        metadata = metadata | {
            "to": call.to,
            "holder": self.holder,
            "relayed": tx is None,
            "data_hash": Web3.to_hex(Web3.keccak(hexstr=call.data)),
        }
        await self.db.record_chain_tx(
            tx_id=tx_id,
            mode=self.mode,
            kind=kind,
            signer_address=self.signer,
            nonce=tx["nonce"] if tx else None,
            status="pending",
            metadata=metadata,
        )
        await self._check_send_state()
        if tx is None:
            await self._relay(kind, tx_id, metadata)
        else:
            signed = self.account.sign_transaction(tx)
            raw = bytes(signed.raw_transaction)
            tx_hash = Web3.to_hex(Web3.keccak(raw))
            if tx_hash != Web3.to_hex(signed.hash):
                raise RuntimeError("Invalid transaction fingerprint")
            if not await self.db.update_chain_tx(
                tx_id, status="signed", tx_hash=tx_hash, raw_signed_hex=Web3.to_hex(raw)
            ):
                raise RuntimeError("Failed to persist signed transaction")
            await self._broadcast(eth, await self._journal(tx_id))
        row = await self._journal(tx_id)
        try:
            async with asyncio.timeout(45):
                while True:
                    receipt = await self._receipt(eth, row)
                    if receipt is not None:
                        return receipt
                    await asyncio.sleep(1)
        except TimeoutError:
            raise RuntimeError("Polygon receipt pending. Reconciliation required.") from None

    async def _broadcast(self, eth: AsyncEth, row: dict) -> None:
        await self._check_send_state()
        if self.wallet_type != WalletType.EOA:
            raise PermissionError("Direct broadcast requires an allowlisted EOA")
        raw = bytes.fromhex(row["raw_signed_hex"][2:])
        if Web3.to_hex(Web3.keccak(raw)) != row["tx_hash"]:
            await self._review(row, "Journal fingerprint mismatch")
        try:
            async with asyncio.timeout(10):
                returned = await eth.send_raw_transaction(raw)
        except Exception:
            raise RuntimeError("Polygon submission pending. Reconcile before retrying.") from None
        if Web3.to_hex(returned) != row["tx_hash"]:
            await self._review(row, "Unexpected transaction hash")
        now = utc_now().isoformat()
        async with self.db.write_tx() as conn:
            await conn.execute(
                "UPDATE chain_tx_journal SET status='submitted',updated_at=? WHERE id=? AND mode=?",
                (now, row["id"], self.mode),
            )
            if row["kind"] == "withdrawal":
                await conn.execute(
                    """UPDATE withdrawals SET status='sent',tx_hash=?,nonce=?
                       WHERE id=? AND mode=? AND status='sending'""",
                    (
                        row["tx_hash"],
                        row["nonce"],
                        json.loads(row["metadata_json"])["withdrawal_id"],
                        self.mode,
                    ),
                )

    async def _review(self, row: dict, reason: str) -> None:
        await self.db.update_chain_tx(row["id"], status="review")
        raise RuntimeError(f"Polygon transaction requires review. {reason}")

    async def _receipt(self, eth: AsyncEth, row: dict, *, recovering: bool = False) -> dict | None:
        try:
            receipt = await eth.get_transaction_receipt(row["tx_hash"])
        except TransactionNotFound:
            return None
        if receipt["blockNumber"] > (await eth.get_block("finalized"))["number"]:
            if recovering:
                raise RuntimeError("Polygon transaction pending finality")
            return None
        meta = json.loads(row["metadata_json"])
        block = await eth.get_block(receipt["blockNumber"])
        if (
            block["hash"] != receipt["blockHash"]
            or Web3.to_hex(receipt["transactionHash"]) != row["tx_hash"]
            or not meta.get("relayed")
            and (
                receipt["from"].lower() != self.signer.lower()
                or receipt["to"].lower() != meta["to"].lower()
            )
            or self.holder != meta["holder"]
            or receipt["status"] not in (0, 1)
        ):
            await self._review(row, "Noncanonical receipt or unexpected holder")
        success = receipt["status"] == 1
        if success and meta.get("relayed") and row["kind"] in ("approve", "operator"):
            erc20 = row["kind"] == "approve"
            actual = await self.read_uint(
                meta["to"],
                "allowance(address,address)" if erc20 else "isApprovedForAll(address,address)",
                self.holder,
                meta["spender" if erc20 else "operator"],
                eth=eth,
                block=receipt["blockNumber"],
            )
            if actual != meta["amount" if erc20 else "approved"]:
                await self._review(row, "Relayed permission was not applied")
        if success and row["kind"] in ("merge", "redeem"):
            # A losing redemption emits no pUSD Transfer. Verify consumption on the ledger too.
            for token, remaining in meta["expected_positions"].items():
                after = await self.read_uint(
                    ledger(meta["route"]),
                    "balanceOf(address,uint256)",
                    self.holder,
                    int(token),
                    eth=eth,
                    block=receipt["blockNumber"],
                )
                if after != remaining:
                    await self._review(row, "Unexpected position balance after settlement")
        if success and "receive_token" in meta:
            received = _received(
                receipt, meta["receive_token"], meta["recipient"], meta.get("sender")
            )
            if received != meta["expected_units"]:
                await self._review(row, "Expected token transfer missing")
            meta["received_units"] = received
        if success and row["kind"] in ("wrap", "unwrap"):
            target = meta["receive_token"]
            after = await self.balance(target, eth=eth, block=receipt["blockNumber"])
            if after < meta["balance_before"] + meta["received_units"]:
                await self._review(row, "Collateral balance did not increase as expected")
            meta["pusd_units"] = (
                after
                if target == PUSD
                else await self.balance(PUSD, eth=eth, block=receipt["blockNumber"])
            )
        now = utc_now().isoformat()
        async with self.db.write_tx() as conn:
            cur = await conn.execute(
                """UPDATE chain_tx_journal SET status=?,metadata_json=?,updated_at=?
                   WHERE id=? AND mode=? AND status IN ('signed','submitted')""",
                (
                    "finalized" if success else "reverted",
                    json.dumps(meta),
                    now,
                    row["id"],
                    self.mode,
                ),
            )
            if cur.rowcount != 1:
                raise RuntimeError("Polygon receipt already processed")
            if success and row["kind"] in ("wrap", "unwrap"):
                await conn.execute(
                    "UPDATE accounts SET cash_usd=?,updated_at=? WHERE mode=?",
                    (meta["pusd_units"] / SCALE, now, self.mode),
                )
            if row["kind"] == "withdrawal":
                wid = meta["withdrawal_id"]
                await conn.execute(
                    """UPDATE withdrawals SET status=?, tx_hash=?,nonce=?,completed_at=?,error=?
                       WHERE id=? AND mode=? AND status IN ('sending','sent')""",
                    (
                        "sent" if success else "failed",
                        row["tx_hash"],
                        row["nonce"],
                        None if success else now,
                        None if success else "reverted",
                        wid,
                        self.mode,
                    ),
                )
                if success:
                    withdrawal = await self.db.get_withdrawal(wid)
                    if (
                        withdrawal["mode"] != self.mode
                        or withdrawal["destination_address"] != meta["recipient"]
                        or withdrawal["token_address"] != meta["receive_token"]
                        or int(withdrawal["amount_raw"]) != meta["expected_units"]
                    ):
                        raise RuntimeError("Withdrawal changed during settlement")
                    await book_withdrawal(self.db, withdrawal)
            if success and row["kind"] in ("merge", "redeem"):
                from polybot.polymarket.redemption import book_settlement

                await book_settlement(self.db, self.mode, row["kind"], meta)
        if not success:
            raise RuntimeError("Polygon transaction reverted")
        return receipt

    async def reconcile_pending(self) -> None:
        """Recover under the same lock. A missing receipt cannot justify a new nonce."""
        self._check_live()
        async with self.lock:
            eth = await self._rpc()
            for row in await self._active():
                if row["mode"] != self.mode or row["signer_address"].lower() != self.signer.lower():
                    raise RuntimeError("Another account or mode has a pending Polygon transaction")
                self.require_sender()
                meta = json.loads(row["metadata_json"])
                if meta.get("relayed"):
                    if not self.gas_sponsored or meta["holder"] != self.holder:
                        raise PermissionError("Original owner sponsorship required")
                    if row["status"] == "relayed":
                        result = await fetch_gasless_transaction(
                            self._owner._ctx.relayer, transaction_id=meta["relayer_id"]
                        )
                        if result.state in ("STATE_INVALID", "STATE_FAILED"):
                            await self._review(row, "Relayer reported failure")
                        if result.state != "STATE_CONFIRMED":
                            raise RuntimeError("Relayed transaction still pending")
                        await self._relay_confirmed(row["id"], meta, result)
                        row = await self._journal(row["id"])
                    if row["status"] != "submitted" or not row["tx_hash"]:
                        await self._review(row, "Unverified relayer submission")
                    if await self._receipt(eth, row, recovering=True) is None:
                        raise RuntimeError("Relayed transaction pending finality")
                    continue
                if (
                    row["status"] not in ("signed", "submitted")
                    or not row["tx_hash"]
                    or not row["raw_signed_hex"]
                ):
                    await self._review(row, "Incomplete transaction journal")
                if await self._receipt(eth, row, recovering=True) is not None:
                    continue
                latest = await eth.get_transaction_count(self.signer, "latest")
                pending = await eth.get_transaction_count(self.signer, "pending")
                if latest == pending == row["nonce"]:
                    await self._broadcast(eth, row)
                    if await self._receipt(eth, row) is not None:
                        continue
                else:
                    try:
                        tx = await eth.get_transaction(row["tx_hash"])
                    except TransactionNotFound:
                        await self._review(row, "Nonce consumed by an unknown transaction")
                    if (
                        tx["nonce"] != row["nonce"]
                        or tx["from"].lower() != self.signer.lower()
                        or Web3.to_hex(tx["hash"]) != row["tx_hash"]
                    ):
                        await self._review(row, "Nonce conflict")
                raise RuntimeError("Polygon transaction pending finality")
            if self.wallet_type == WalletType.EOA:
                await self._next_nonce(eth)
            stranded = await self.db.conn.execute_fetchall(
                "SELECT id FROM withdrawals WHERE mode IN ('live','canary') AND status IN ('sending','sent')"
            )
            if stranded:
                raise RuntimeError("Unjournaled withdrawal requires review")

    async def request_withdrawal(
        self,
        amount: Number,
        destination: str,
        *,
        actor: str,
        token_symbol: str = "pUSD",
        action_request_id: str | None = None,
    ) -> WithdrawalRecord:
        self.require_sender()
        return await request_withdrawal(
            self.db,
            self.mode,
            self.holder,
            amount,
            destination,
            actor=actor,
            token_symbol=token_symbol,
            action_request_id=action_request_id,
        )

    async def confirm_withdrawal(self, withdrawal_id: str, *, password: str) -> bool:
        self.require_sender()
        verifier = await asyncio.to_thread(
            resolve_password_verifier,
            self.settings.dashboard_password_hash,
            self.settings.dashboard_password,
        )
        if not await verify_password_async(password, verifier):
            raise PermissionError("Dashboard password re-entry required")
        if not await claim_withdrawal(self.db, withdrawal_id, self.mode):
            return False
        await self.send_claimed_withdrawal(withdrawal_id)
        return True

    async def send_claimed_withdrawal(self, withdrawal_id: str) -> None:
        """Only process the immutable sending row claimed by the authenticated caller."""
        async with self.lock:
            tx_id = f"withdrawal:{withdrawal_id}"
            try:
                await self._check_send_state()
                row = await self.db.get_withdrawal(withdrawal_id)
                if not row or row["status"] != "sending" or await self._journal(tx_id):
                    raise ValueError("Withdrawal was not claimed or already journaled")
                units = validate_withdrawal(row, self.mode, self.holder)
                if row["action_request_id"] and units > SCALE * await spendable_profit(
                    self.db, self.mode, exclude_withdrawal=withdrawal_id
                ):
                    raise ValueError("Profit is no longer available")
                token, destination = row["token_address"], row["destination_address"]
                eth = await self._rpc()
                if await eth.get_code(destination):
                    raise ValueError("Contract withdrawals require manual review")
                reserved = await pending_cash(
                    self.db, self.mode, row["token_symbol"], exclude_withdrawal=withdrawal_id
                )
                balance = await self.balance(token, eth=eth)
                if token == USDCE and units > balance and self.wallet_type == WalletType.EOA:
                    await self._convert_locked(
                        Decimal(units - balance) / SCALE, f"wd_{withdrawal_id}", wrap=False
                    )
                    balance = await self.balance(token)
                if units + reserved * SCALE > balance:
                    raise ValueError("Insufficient unreserved balance")
                call = erc20_transfer_call(token_address=token, recipient=destination, amount=units)
                await self._send_locked(
                    "withdrawal",
                    tx_id,
                    call,
                    dict(
                        withdrawal_id=withdrawal_id,
                        receive_token=token,
                        recipient=destination,
                        sender=self.holder,
                        expected_units=units,
                    ),
                )
            except Exception:
                # Once journaled, even a transport failure can mean funds moved.
                if not await self._journal(tx_id):
                    await self.db.update_withdrawal_state(
                        withdrawal_id,
                        "failed",
                        error="preflight_failed",
                        completed_at=utc_now(),
                        expected="sending",
                        mode=self.mode,
                    )
                raise

    async def _allowance(self, token: str, spender: str, units: int, permitted: bool) -> None:
        trading = token == PUSD and spender in PUSD_SPENDERS
        if (
            not 0 < units <= MAX_UINT256
            or not trading
            and (token, spender)
            not in {
                (USDCE, COLLATERAL_ONRAMP),
                (PUSD, COLLATERAL_OFFRAMP),
            }
        ):
            raise ValueError("Invalid approval target or amount")
        # Maximum-only pUSD trading allowances. Keep unrelated on/off-ramp grants bounded.
        target = MAX_UINT256 if trading else units

        async def current() -> int:
            return await self.read_uint(token, "allowance(address,address)", self.holder, spender)

        existing = await current()
        if existing >= target:
            return
        if not permitted:
            raise PermissionError("Explicit collateral approval required")
        self.require_sender()
        if not trading and units > await self.balance(token):
            raise ValueError("Approval exceeds collateral balance")
        for amount in (0, target) if existing and not trading else (target,):
            call = erc20_approval_call(token_address=token, spender=spender, amount=amount)
            await self._send_locked(
                "approve", uuid4().hex, call, dict(spender=spender, amount=amount)
            )
            if await current() != amount:
                raise RuntimeError("Unexpected collateral allowance after approval")

    async def _operator(
        self, route: SettlementRoute, operator: str, permitted: bool, *, approved: bool = True
    ) -> None:
        if operator not in (EXCHANGES[route], ADAPTERS[route]) and not (
            route == SettlementRoute.V1_NEGRISK and operator == NEG_RISK_ADAPTER
        ):
            raise ValueError("Unexpected operator")
        token = ledger(route)
        await self._set_operator(token, operator, permitted, approved=approved)

    async def _set_operator(
        self, token: str, operator: str, permitted: bool, *, approved: bool = True
    ) -> None:
        if operator not in OPERATORS.get(token, ()):
            raise ValueError("Unexpected operator")

        async def current() -> int:
            return await self.read_uint(
                token, "isApprovedForAll(address,address)", self.holder, operator
            )

        if await current() == int(approved):
            return
        if not permitted:
            raise PermissionError(
                "Manual operator approval required. ERC-1155 approval covers all positions."
            )
        self.require_sender()
        call = erc1155_set_approval_for_all_call(
            token_address=token, operator=operator, approved=approved
        )
        await self._send_locked(
            "operator", uuid4().hex, call, dict(operator=operator, approved=approved)
        )
        if await current() != int(approved):
            raise RuntimeError("Unexpected ledger approval after transaction")

    async def missing_trading_approvals(
        self, *, include_perps: bool = False
    ) -> list[tuple[str, str]]:
        missing = []
        for token, target in trading_approval_targets(include_perps=include_perps):
            erc20 = token == PUSD
            actual = await self.read_uint(
                token,
                "allowance(address,address)" if erc20 else "isApprovedForAll(address,address)",
                self.holder,
                target,
            )
            if actual != (MAX_UINT256 if erc20 else 1):
                missing.append((token, target))
        return missing

    async def setup_trading_approvals(self, *, include_perps: bool = False) -> None:
        """Explicit owner setup only. Normal order preparation checks its own route."""
        self.require_sender()
        if not (
            self.settings.polymarket_allow_approvals
            and self.settings.polymarket_allow_operator_approvals
        ):
            raise PermissionError("Explicit ERC-20 and ERC-1155 permissions required")
        async with self.lock:
            for token, target in trading_approval_targets(include_perps=include_perps):
                if token == PUSD:
                    await self._allowance(token, target, MAX_UINT256, True)
                else:
                    await self._set_operator(token, target, True)

    async def ensure_trading_approval(
        self,
        route: SettlementRoute,
        side: OrderSide | str,
        required_usd: Number,
        *,
        allow_approvals: bool = False,
        allow_operator_approvals: bool = False,
    ) -> None:
        self._check_live()
        spenders = [EXCHANGES[route]]
        if route == SettlementRoute.V1_NEGRISK:
            spenders.append(NEG_RISK_ADAPTER)
        async with self.lock:
            if OrderSide(side) == OrderSide.BUY:
                total = max(decimal(required_usd), await pending_cash(self.db, self.mode))
                if total * SCALE > await self.balance(PUSD):
                    raise ValueError("Insufficient collateral for outstanding reservations")
            for spender in spenders:
                if OrderSide(side) == OrderSide.BUY:
                    units = int(
                        (decimal(required_usd) * SCALE).to_integral_value(rounding=ROUND_CEILING)
                    )
                    await self._allowance(PUSD, spender, units, allow_approvals)
                else:
                    await self._operator(route, spender, allow_operator_approvals)

    async def revoke_operator(self, route: SettlementRoute, *, settlement: bool = False) -> None:
        """Revoke the broad ERC-1155 grant on the selected ledger when no longer needed."""
        self.require_sender()
        async with self.lock:
            await self._operator(
                route, ADAPTERS[route] if settlement else EXCHANGES[route], True, approved=False
            )
            if not settlement and route == SettlementRoute.V1_NEGRISK:
                await self._operator(route, NEG_RISK_ADAPTER, True, approved=False)

    async def wrap_collateral(
        self, amount: Number, *, request_id: str, token_symbol: str = "USDC.e"
    ) -> dict:
        if token_symbol != "USDC.e":
            raise ValueError("Only USDC.e can be wrapped")
        async with self.lock:
            return await self._convert_locked(amount, request_id, wrap=True)

    async def unwrap_collateral(self, amount: Number, *, request_id: str) -> dict:
        async with self.lock:
            return await self._convert_locked(amount, request_id, wrap=False)

    async def _convert_locked(self, amount: Number, request_id: str, *, wrap: bool) -> dict:
        self.require_sender()
        if self.wallet_type != WalletType.EOA:
            raise PermissionError("Use the bridge for smart wallet funding")
        units = raw_units(amount)
        action, source, target, ramp = (
            ("wrap", USDCE, PUSD, COLLATERAL_ONRAMP)
            if wrap
            else ("unwrap", PUSD, USDCE, COLLATERAL_OFFRAMP)
        )
        tx_id = f"{action}:{request_id}"
        if not request_id or await self._journal(tx_id):
            raise RuntimeError("Duplicate or empty collateral request")
        reserved = await pending_cash(self.db, self.mode, "USDC.e" if wrap else "pUSD")
        if units + reserved * SCALE > await self.balance(source):
            raise ValueError("Insufficient unreserved collateral")
        eth = await self._rpc()
        if not await eth.get_code(ramp):
            raise ValueError("Collateral ramp is not deployed")
        await self._allowance(source, ramp, units, True)
        before = await self.balance(target)
        call = _call(ramp, f"{action}(address,address,uint256)", USDCE, self.holder, units)
        return await self._send_locked(
            action,
            tx_id,
            call,
            dict(
                receive_token=target,
                recipient=self.holder,
                expected_units=units,
                balance_before=before,
            ),
        )
