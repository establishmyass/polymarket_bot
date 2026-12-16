"""Universal Bridge routing. A route never initiates a token transfer."""

import math
import re
from datetime import UTC, datetime

import httpx
from web3 import Web3

from polybot.models import (
    AccountReadiness,
    BridgeAssetInfo,
    BridgeDepositInstructions,
    BridgeQuoteInfo,
    BridgeTransferStatus,
    ConnectionMode,
    WalletType,
)
from polybot.polymarket.account import (
    API_OPEN,
    _derived_type,
    builder_code,
    checked_address,
    validate_session_grant,
)
from polybot.polymarket.book import decimal
from polybot.polymarket.wallet_chain import CONTRACTS, PUSD

BRIDGE = "https://bridge.polymarket.com"
_BASE58 = r"[1-9A-HJ-NP-Za-km-z]"
_ADDRESS = {
    "evm": r"0x[0-9a-fA-F]{40}",
    "svm": rf"{_BASE58}{{32,44}}",
    "tron": rf"T{_BASE58}{{33}}",
    "btc": rf"(?:[13]{_BASE58}{{25,34}}|bc1[ac-hj-np-z02-9]{{11,87}})",
}
_STATUSES = {
    "DEPOSIT_DETECTED",
    "PROCESSING",
    "ORIGIN_TX_CONFIRMED",
    "SUBMITTED",
    "COMPLETED",
    "FAILED",
}


def _address(address: str | None, family: str) -> str:
    if (
        family not in _ADDRESS
        or not isinstance(address, str)
        or not re.fullmatch(_ADDRESS[family], address)
    ):
        raise ValueError("Invalid bridge address")
    return checked_address(address) if family == "evm" else address


def _family(asset: BridgeAssetInfo) -> str:
    return {"solana": "svm", "bitcoin": "btc", "tron": "tron"}.get(asset.chain_name.lower(), "evm")


def _same_token(a: str, b: str) -> bool:
    return a.lower() == b.lower() if Web3.is_address(a) else a == b


class PolymarketBridgeClient:
    """Bind one verified inspection or authenticated profile before requesting any route."""

    def __init__(
        self,
        account: AccountReadiness,
        *,
        base_url: str = BRIDGE,
        timeout: float = 10,
        builder: str = "",
        transport: httpx.AsyncBaseTransport | None = None,
    ):
        if base_url not in (BRIDGE, BRIDGE + "/"):
            raise ValueError("Unexpected bridge endpoint")
        if type(timeout) not in (float, int) or not math.isfinite(timeout) or not 0 < timeout <= 30:
            raise ValueError("Invalid bridge timeout")
        self._account = account.model_copy(deep=True)
        self._timeout = timeout
        self._transport = transport
        self._builder = builder_code(builder)

    def funding_holder(self) -> str:
        """Verify the route independently of a zero pre-Live balance."""
        account = self._account
        holder = checked_address(account.holder_address)
        signer = checked_address(account.signer_address)
        if (
            account.wallet_type is None
            or account.connection_mode == ConnectionMode.OBSERVE
            or holder in CONTRACTS
            or account.geoblock_mode not in API_OPEN
            or account.closed_only_account
            or (account.wallet_type == WalletType.EOA) != (holder == signer)
            or set(account.blocking_reasons)
            - {
                "insufficient_pusd",
                "approvals_incomplete",
                "insufficient_pol",
                "engine_not_running",
            }
        ):
            raise PermissionError("Bridge funding requires a verified eligible holder")
        if account.connection_mode == ConnectionMode.SESSION_KEY:
            grant = account.session_grant
            if not grant or account.wallet_type != WalletType.DEPOSIT_WALLET:
                raise PermissionError("Verified session holder required")
            validate_session_grant(
                grant, holder=holder, signer=signer, owner=checked_address(grant.owner_address)
            )
        elif _derived_type(signer, holder) != account.wallet_type.name:
            raise PermissionError("Unverified bridge owner")
        return holder

    async def _request(self, method: str, path: str, **kwargs) -> dict:
        headers = {}
        if self._builder and path in ("/deposit", "/withdraw"):
            headers["X-Builder-Code"] = self._builder
        async with httpx.AsyncClient(
            timeout=self._timeout,
            follow_redirects=False,
            trust_env=False,
            transport=self._transport,
        ) as http:
            response = await http.request(method, BRIDGE + path, headers=headers, **kwargs)
            response.raise_for_status()
            result = response.json()
        if not isinstance(result, dict) or result.get("error"):
            raise ValueError("Invalid bridge response")
        return result

    async def supported_assets(self) -> list[BridgeAssetInfo]:
        payload = await self._request("GET", "/supported-assets")
        assets = []
        if not isinstance(payload.get("supportedAssets"), list):
            raise ValueError("Invalid supported asset list")
        for row in payload["supportedAssets"]:
            token = row["token"]
            if (
                not re.fullmatch(r"[0-9]{1,32}", str(row["chainId"]))
                or not token["address"]
                or not row["chainName"]
                or not token["symbol"]
                or type(token["decimals"]) is not int
                or type(row["minCheckoutUsd"]) is bool
            ):
                raise ValueError("Invalid bridge asset")
            assets.append(
                BridgeAssetInfo(
                    chain_id=str(row["chainId"]),
                    chain_name=row["chainName"],
                    token_address=token["address"],
                    token_symbol=token["symbol"],
                    token_name=token.get("name") or "",
                    decimals=token["decimals"],
                    min_checkout_usd=row["minCheckoutUsd"],
                )
            )
        return assets

    async def _asset(self, chain_id: str, token: str) -> BridgeAssetInfo:
        matches = [
            a
            for a in await self.supported_assets()
            if a.chain_id == chain_id and _same_token(a.token_address, token)
        ]
        if len(matches) != 1:
            raise ValueError("Unsupported or ambiguous bridge asset")
        return matches[0]

    async def quote(
        self,
        *,
        from_chain_id: str,
        from_token_address: str,
        from_amount_base_unit: str,
        to_chain_id: str = "137",
        to_token_address: str = PUSD,
        recipient_address: str | None = None,
    ) -> BridgeQuoteInfo:
        quote, _ = await self._quote(
            from_chain_id,
            from_token_address,
            from_amount_base_unit,
            to_chain_id,
            to_token_address,
            recipient_address,
        )
        return quote

    async def _quote(
        self,
        from_chain_id: str,
        from_token_address: str,
        from_amount_base_unit: str,
        to_chain_id: str,
        to_token_address: str,
        recipient_address: str | None,
    ) -> tuple[BridgeQuoteInfo, BridgeAssetInfo]:
        holder = self.funding_holder()
        if (
            not isinstance(from_amount_base_unit, str)
            or not re.fullmatch(r"[1-9][0-9]{0,77}", from_amount_base_unit)
            or int(from_amount_base_unit) >= 2**256
        ):
            raise ValueError("Expected a positive base-unit amount")
        inbound = to_chain_id == "137" and _same_token(to_token_address, PUSD)
        outbound = from_chain_id == "137" and _same_token(from_token_address, PUSD)
        if inbound == outbound:
            raise ValueError("Bridge route must start or end in Polygon pUSD")
        if inbound:
            if recipient_address is not None and checked_address(recipient_address) != holder:
                raise PermissionError("Deposit recipient must be the verified holder")
            recipient_address = holder
            asset = await self._asset(from_chain_id, from_token_address)
        else:
            if (
                not self._account.can_withdraw
                or self._account.connection_mode == ConnectionMode.SESSION_KEY
            ):
                raise PermissionError("Bridge withdrawal requires an authorized owner")
            asset = await self._asset(to_chain_id, to_token_address)
            recipient_address = _address(recipient_address, _family(asset))
            if recipient_address in CONTRACTS or recipient_address == holder:
                raise ValueError("Invalid withdrawal recipient")
        result = await self._request(
            "POST",
            "/quote",
            json={
                "fromChainId": from_chain_id,
                "fromTokenAddress": from_token_address,
                "fromAmountBaseUnit": from_amount_base_unit,
                "toChainId": to_chain_id,
                "toTokenAddress": to_token_address,
                "recipientAddress": recipient_address,
            },
        )
        amount = decimal(result.get("estInputUsd"))
        if amount <= 0 or amount < decimal(asset.min_checkout_usd):
            raise ValueError("Bridge quote below minCheckoutUsd")
        fees = result.get("estFeeBreakdown") or {}
        if not result.get("quoteId") or not re.fullmatch(
            r"[1-9][0-9]{0,77}", result.get("estToTokenBaseUnit") or ""
        ):
            raise ValueError("Invalid bridge quote")
        return BridgeQuoteInfo(
            quote_id=result["quoteId"],
            from_chain_id=from_chain_id,
            from_token_address=from_token_address,
            from_amount_base_unit=from_amount_base_unit,
            to_chain_id=to_chain_id,
            to_token_address=to_token_address,
            est_to_amount_base_unit=result["estToTokenBaseUnit"],
            est_checkout_time_ms=result.get("estCheckoutTimeMs"),
            est_fee_usd=fees.get("totalImpactUsd"),
        ), asset

    def _instructions(self, result: dict, family: str) -> BridgeDepositInstructions:
        holder = self.funding_holder()
        if not isinstance(result.get("address"), dict):
            raise ValueError("Missing bridge destination")
        addresses = {k: _address(v, k) for k, v in result["address"].items() if v}
        if family not in addresses or addresses.get("evm") in {
            holder,
            checked_address(self._account.signer_address),
            *CONTRACTS,
        }:
            raise ValueError("Unexpected bridge destination")
        return BridgeDepositInstructions(
            holder_address=holder, addresses={family: addresses[family]}, note=result.get("note") or ""
        )

    async def deposit(
        self, *, from_chain_id: str, from_token_address: str, from_amount_base_unit: str
    ) -> BridgeDepositInstructions:
        _, asset = await self._quote(
            from_chain_id, from_token_address, from_amount_base_unit, "137", PUSD, None
        )
        result = await self._request("POST", "/deposit", json={"address": self.funding_holder()})
        return self._instructions(result, _family(asset))

    async def withdraw(
        self,
        *,
        to_chain_id: str,
        to_token_address: str,
        recipient_address: str,
        from_amount_base_unit: str,
    ) -> BridgeDepositInstructions:
        await self.quote(
            from_chain_id="137",
            from_token_address=PUSD,
            from_amount_base_unit=from_amount_base_unit,
            to_chain_id=to_chain_id,
            to_token_address=to_token_address,
            recipient_address=recipient_address,
        )
        result = await self._request(
            "POST",
            "/withdraw",
            json={
                "address": self.funding_holder(),
                "toChainId": to_chain_id,
                "toTokenAddress": to_token_address,
                "recipientAddr": recipient_address,
            },
        )
        return self._instructions(result, "evm")

    async def status(self, address: str) -> list[BridgeTransferStatus]:
        if not any(re.fullmatch(pattern, address) for pattern in _ADDRESS.values()):
            raise ValueError("Invalid bridge status address")
        transfers = []
        params = {}
        seen = set()
        while True:
            result = await self._request("GET", f"/status/{address}", params=params)
            for row in result["transactions"]:
                if row["status"] not in _STATUSES:
                    raise ValueError("Unknown bridge transfer status")
                stamp = row.get("createdTimeMs")
                transfers.append(
                    BridgeTransferStatus(
                        deposit_address=address,
                        status=row["status"],
                        from_chain_id=str(row["fromChainId"]),
                        from_token_address=row["fromTokenAddress"],
                        from_amount_base_unit=row["fromAmountBaseUnit"],
                        to_chain_id=str(row["toChainId"]),
                        to_token_address=row["toTokenAddress"],
                        tx_hash=row.get("txHash") or "",
                        created_at=datetime.fromtimestamp(int(stamp) / 1000, UTC)
                        if stamp is not None
                        else None,
                    )
                )
            cursor = result.get("nextCursor")
            if cursor is None:
                return transfers
            if not isinstance(cursor, str) or not cursor or cursor in seen:
                raise ValueError("Invalid bridge pagination")
            seen.add(cursor)
            params = {"cursor": cursor}
