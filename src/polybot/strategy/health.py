"""Shared diagnostics for CLI doctor, GET /api/overview health slice, and Go-Live checklist."""

from __future__ import annotations

import logging
import time
from datetime import UTC, datetime
from typing import Any

import httpx
from eth_utils import is_checksum_address

from polybot.config import Settings, sanitize_url
from polybot.db import Database
from polybot.llm.router import FallbackLLMRouter
from polybot.models import (
    AccountReadiness,
    ComponentHealth,
    ConnectionMode,
    DoctorReport,
    GeoblockMode,
    PromotionGateReport,
    TradingMode,
    WalletBalances,
    WalletType,
)
from polybot.polymarket.account import API_OPEN, classify_geoblock
from polybot.research.aggregator import ResearchAggregator
from polybot.strategy.promotion import evaluate_promotion_gate
from polybot.strategy.quant import compute_brier_scores

logger = logging.getLogger(__name__)

POLYGON_CHAIN_ID = 137
GEOBLOCK_URL = "https://polymarket.com/api/geoblock"
POLYMARKET_GAMMA_PING_URL = "https://gamma-api.polymarket.com/markets?limit=1"
POLYMARKET_CLOB_PING_URL = "https://clob.polymarket.com/time"


def requires_direct_pol_gas(
    settings: Settings,
    balances: WalletBalances | None = None,
    readiness: AccountReadiness | None = None,
) -> bool:
    """Only direct allowlisted EOA wallets pay Polygon POL gas; V2 smart wallets are gas-sponsored."""
    if readiness is not None and readiness.gas_sponsored:
        return False
    if settings.connection_mode in (
        ConnectionMode.SESSION_KEY,
        ConnectionMode.RELAYER_ACCOUNT,
        ConnectionMode.BUILDER_BOT,
    ):
        return False
    if settings.connection_mode == ConnectionMode.LEGACY_SMART_WALLET:
        if readiness is not None:
            return not readiness.gas_sponsored and (
                balances is not None and balances.wallet_type == WalletType.EOA
            )
        has_sponsor = bool(
            (settings.relayer_api_key and settings.relayer_api_key.get_secret_value().strip())
            or (
                settings.builder_api_key
                and settings.builder_api_secret
                and settings.builder_api_passphrase
                and settings.builder_api_key.get_secret_value().strip()
                and settings.builder_api_secret.get_secret_value().strip()
                and settings.builder_api_passphrase.get_secret_value().strip()
            )
        )
        if has_sponsor:
            return False
        return balances is None or balances.wallet_type == WalletType.EOA
    return balances is None or balances.wallet_type == WalletType.EOA


def live_configuration_issues(settings: Settings) -> list[str]:
    """Paper, shadow, and doctor can check configuration, never authenticated account state."""
    mode = settings.connection_mode
    holder = (settings.holder_address or settings.polymarket_funder_address).strip()
    issues: list[str] = []

    def _valid_addr(addr: str) -> bool:
        return bool(addr) and is_checksum_address(addr) and bool(int(addr, 16))

    def _has_secret(secret: Any) -> bool:
        return bool(secret and secret.get_secret_value().strip())

    if mode == ConnectionMode.SESSION_KEY:
        if not _valid_addr(holder):
            issues.append("Set a nonzero checksummed Deposit Wallet HOLDER_ADDRESS")
        if not _valid_addr(settings.owner_address.strip()):
            issues.append("Set a nonzero checksummed Deposit Wallet OWNER_ADDRESS")
        if not _has_secret(settings.session_private_key):
            issues.append("Generate or configure a CLOB-only session signer key")
        return issues

    if mode == ConnectionMode.RELAYER_ACCOUNT:
        if not _valid_addr(holder):
            issues.append("Set a nonzero checksummed Deposit Wallet HOLDER_ADDRESS")
        if not _has_secret(settings.relayer_api_key) or not _valid_addr(
            settings.relayer_api_key_address.strip()
        ):
            issues.append("Configure RELAYER_API_KEY and checksummed RELAYER_API_KEY_ADDRESS")
        if not _has_secret(settings.polymarket_private_key) and not settings.keystore_path.is_file():
            issues.append("Configure the owner wallet key or keystore")
        return issues

    if mode == ConnectionMode.BUILDER_BOT:
        if not _valid_addr(holder):
            issues.append("Provision or set a nonzero checksummed Deposit Wallet HOLDER_ADDRESS")
        if not (
            _has_secret(settings.builder_api_key)
            and _has_secret(settings.builder_api_secret)
            and _has_secret(settings.builder_api_passphrase)
        ):
            issues.append("Configure BUILDER_API_KEY, BUILDER_API_SECRET, and BUILDER_API_PASSPHRASE")
        if not _has_secret(settings.polymarket_private_key) and not settings.keystore_path.is_file():
            issues.append("Configure the bot owner wallet key or keystore")
        return issues

    if mode == ConnectionMode.LEGACY_SMART_WALLET:
        if not _valid_addr(holder):
            issues.append("Set a nonzero checksummed smart-wallet holder address")
        if not _has_secret(settings.polymarket_private_key) and not settings.keystore_path.is_file():
            issues.append("Configure an existing wallet key")
        return issues

    if mode == ConnectionMode.OBSERVE:
        issues.append(
            "Select a trading connection mode (session_key, relayer_account, builder_bot, legacy_smart_wallet, or allowlisted_eoa)"
        )
        return issues

    # ConnectionMode.ALLOWLISTED_EOA
    if not _valid_addr(holder):
        issues.append("Set a nonzero checksummed POLYMARKET_FUNDER_ADDRESS")
    if settings.polymarket_wallet_type == WalletType.EOA and (
        not holder or settings.polymarket_verified_eoa.strip().lower() != holder.lower()
    ):
        issues.append("Verify EOA allowlisting for this holder before funding it")
    if not _has_secret(settings.polymarket_private_key) and not settings.keystore_path.is_file():
        issues.append("Configure an existing wallet key")
    return issues


def _human_elapsed(seconds: float) -> str:
    secs = max(0, int(seconds))
    if secs < 60:
        return f"{secs}s ago"
    mins, rem = divmod(secs, 60)
    if mins < 60:
        return f"{mins}m ago" if rem == 0 else f"{mins}m {rem}s ago"
    hours, rem_m = divmod(mins, 60)
    return f"{hours}h {rem_m}m ago"


class HealthDiagnostics:
    """Single source of truth for subsystem health, connection tests, and Go-Live readiness.

    NEVER instantiates ``AsyncSecureClient``, deploys wallets, signs, broadcasts,
    sends order heartbeats, or makes paid LLM probe calls.
    """

    def __init__(
        self,
        settings: Settings,
        *,
        db: Database | None = None,
        llm_router: FallbackLLMRouter | None = None,
        researcher: ResearchAggregator | None = None,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        self.settings = settings
        self.db = db
        self.llm_router = llm_router
        self.researcher = researcher
        self._owns_client = http_client is None
        self._client = http_client or httpx.AsyncClient(timeout=8.0)

        self._last_geoblock: ComponentHealth | None = None
        self._last_rpc: ComponentHealth | None = None
        self._last_polymarket: ComponentHealth | None = None

    async def aclose(self) -> None:
        if self._owns_client:
            await self._client.aclose()

    async def check_database(self) -> ComponentHealth:
        if self.db is None:
            return ComponentHealth(
                name="database",
                ok=False,
                status="disconnected",
                detail="Database handle not attached",
            )
        try:
            pragmas = await self.db.get_pragmas()
            wal_ok = str(pragmas.get("journal_mode", "")).lower() == "wal"
            fk_ok = int(pragmas.get("foreign_keys", 0) or 0) == 1
            ok = wal_ok and fk_ok
            return ComponentHealth(
                name="database",
                ok=ok,
                status="ok" if ok else "degraded",
                detail=(
                    "SQLite wal journal and foreign keys active"
                    if ok
                    else f"Unexpected SQLite pragmas: {pragmas}"
                ),
                metadata=pragmas,
            )
        except Exception as exc:
            return ComponentHealth(
                name="database",
                ok=False,
                status="error",
                detail=f"SQLite error: {type(exc).__name__}",
            )

    async def check_polygon_rpc(self) -> ComponentHealth:
        urls = self.settings.rpc_urls
        if not urls:
            return ComponentHealth(
                name="polygon_rpc",
                ok=False,
                status="unconfigured",
                detail="No POLYGON_RPC_URL configured",
            )

        errors: list[str] = []
        for url in urls:
            safe = sanitize_url(url)
            try:
                resp = await self._client.post(
                    url,
                    json={"jsonrpc": "2.0", "id": 1, "method": "eth_chainId", "params": []},
                )
                resp.raise_for_status()
                payload = resp.json()
                raw_hex = payload.get("result") if isinstance(payload, dict) else None
                if isinstance(raw_hex, str):
                    chain_id = int(raw_hex, 16)
                    if chain_id == POLYGON_CHAIN_ID:
                        comp = ComponentHealth(
                            name="polygon_rpc",
                            ok=True,
                            status="ok",
                            detail=f"Connected to Polygon chain {chain_id}",
                            metadata={"url": safe, "chain_id": chain_id},
                        )
                        self._last_rpc = comp
                        return comp
                    errors.append(f"{safe}: wrong chain_id={chain_id}")
                else:
                    errors.append(f"{safe}: missing result")
            except Exception as exc:
                errors.append(f"{safe}: {type(exc).__name__}")

        comp = ComponentHealth(
            name="polygon_rpc",
            ok=False,
            status="error",
            detail="; ".join(errors[:2]),
            metadata={"urls_tried": [sanitize_url(u) for u in urls]},
        )
        self._last_rpc = comp
        return comp

    async def check_polymarket_public(self) -> ComponentHealth:
        """Check public Polymarket Gamma & CLOB reachability (strictly read-only, no signing)."""
        gamma_ok = False
        clob_ok = False
        details: list[str] = []
        try:
            r_gamma = await self._client.get(POLYMARKET_GAMMA_PING_URL)
            gamma_ok = r_gamma.status_code == 200
            if not gamma_ok:
                details.append(f"Gamma HTTP {r_gamma.status_code}")
        except Exception as exc:
            details.append(f"Gamma unreachable: {type(exc).__name__}")

        try:
            r_clob = await self._client.get(POLYMARKET_CLOB_PING_URL)
            clob_ok = r_clob.status_code == 200
            if not clob_ok:
                details.append(f"CLOB HTTP {r_clob.status_code}")
        except Exception as exc:
            details.append(f"CLOB unreachable: {type(exc).__name__}")

        ok = gamma_ok and clob_ok
        comp = ComponentHealth(
            name="polymarket_public",
            ok=ok,
            status="ok" if ok else ("degraded" if (gamma_ok or clob_ok) else "error"),
            detail="Gamma & CLOB public APIs reachable" if ok else "; ".join(details),
            metadata={"gamma_ok": gamma_ok, "clob_ok": clob_ok},
        )
        self._last_polymarket = comp
        return comp

    async def check_geoblock(self) -> ComponentHealth:
        """Query Polymarket's public geoblock endpoint; surface unverified on error."""
        try:
            resp = await self._client.get(GEOBLOCK_URL)
            resp.raise_for_status()
            data = resp.json()
            if not isinstance(data, dict) or type(data.get("blocked")) is not bool:
                comp = ComponentHealth(
                    name="geoblock",
                    ok=False,
                    status="unverified",
                    detail="Unverified geoblock response",
                )
            else:
                blocked = bool(data.get("blocked"))
                country = str(data.get("country", "") or "")
                region = str(data.get("region", "") or "")
                geo_mode = classify_geoblock(data)
                api_open = geo_mode in API_OPEN
                comp = ComponentHealth(
                    name="geoblock",
                    ok=api_open,
                    status="ok" if api_open else "blocked",
                    detail={
                        GeoblockMode.UNRESTRICTED: f"Region allowed ({country})",
                        GeoblockMode.FRONTEND_CLOSE_ONLY_API_OPEN: f"Frontend close-only / API open ({country})",
                        GeoblockMode.CLOSE_ONLY: f"Close-only ({country}). New orders blocked.",
                        GeoblockMode.FULLY_BLOCKED: f"Region fully blocked ({country})",
                        GeoblockMode.UNKNOWN: "Region unverified. New orders blocked.",
                    }[geo_mode],
                    metadata={
                        "blocked": blocked,
                        "country": country,
                        "region": region,
                        "geoblock_mode": geo_mode.value,
                    },
                )
        except Exception as exc:
            comp = ComponentHealth(
                name="geoblock",
                ok=False,
                status="unverified",
                detail=f"Geoblock check failed: {type(exc).__name__}",
            )
        self._last_geoblock = comp
        return comp

    async def check_llm_status(self) -> ComponentHealth:
        """Report LLM status strictly from real calls & config (NEVER makes paid probe calls)."""
        spend_usd, calls_today = (0.0, 0)
        if self.db is not None:
            spend_usd, calls_today = await self.db.get_daily_llm_spend_and_calls(mode=None)

        telemetry = self.llm_router.telemetry_snapshot() if self.llm_router else {}
        last_ok = telemetry.get("last_call_ok")
        last_err = telemetry.get("last_error")

        has_key_or_local = self.settings.ai_configured()
        if not has_key_or_local and last_ok is None:
            return ComponentHealth(
                name="llm",
                ok=False,
                status="unconfigured",
                detail="Connect an AI provider in System to start forecasting.",
                metadata={
                    "calls_today": calls_today,
                    "max_calls": self.settings.max_llm_calls_per_day,
                    "spend_usd": round(spend_usd, 4),
                    "budget_usd": self.settings.max_daily_llm_budget_usd,
                    **telemetry,
                },
            )

        if last_ok is False:
            status = "error"
            ok = False
            detail = f"Last real AI call failed: {last_err}"
        elif last_ok is True:
            status = "ok"
            ok = True
            detail = (
                f"Last call succeeded via {telemetry.get('last_provider')}/"
                f"{telemetry.get('last_model')} ({telemetry.get('last_latency_ms', 0)}ms)"
            )
        else:
            status = "ready"
            ok = True
            detail = "Configured (awaiting first real scan call; no paid probe sent)"

        return ComponentHealth(
            name="llm",
            ok=ok,
            status=status,
            detail=detail,
            metadata={
                "calls_today": calls_today,
                "max_calls": self.settings.max_llm_calls_per_day,
                "spend_usd": round(spend_usd, 4),
                "budget_usd": self.settings.max_daily_llm_budget_usd,
                **telemetry,
            },
        )

    def check_research_status(self) -> ComponentHealth:
        """Report configured news/search sources and article counts from last gather."""
        if self.researcher is None:
            return ComponentHealth(
                name="research",
                ok=bool(self.settings.enable_rss_news),
                status="ready" if self.settings.enable_rss_news else "unconfigured",
                detail="Research aggregator not attached",
                metadata={"source_counts": {}},
            )

        counts = dict(self.researcher.last_source_counts)
        errors = dict(self.researcher.last_errors)
        providers = [p.name for p in self.researcher.providers]
        total_articles = sum(counts.values())

        if not providers:
            return ComponentHealth(
                name="research",
                ok=False,
                status="unconfigured",
                detail="No news or search providers enabled",
                metadata={"providers": [], "source_counts": {}},
            )

        if self.researcher.last_fetched_at is None:
            return ComponentHealth(
                name="research",
                ok=True,
                status="ready",
                detail=f"{len(providers)} news provider(s) configured (awaiting first scan)",
                metadata={"providers": providers, "source_counts": counts},
            )

        if total_articles == 0:
            return ComponentHealth(
                name="research",
                ok=False,
                status="degraded",
                detail="0 articles returned in last research run; AI would forecast blind",
                metadata={
                    "providers": providers,
                    "source_counts": counts,
                    "errors": errors,
                    "last_fetched_at": self.researcher.last_fetched_at.isoformat(),
                },
            )

        return ComponentHealth(
            name="research",
            ok=True,
            status="ok",
            detail=f"{total_articles} article(s) across {len(providers)} source(s)",
            metadata={
                "providers": providers,
                "source_counts": counts,
                "errors": errors,
                "last_fetched_at": self.researcher.last_fetched_at.isoformat(),
            },
        )

    def check_wallet_readiness(
        self,
        *,
        balances: WalletBalances | None = None,
        approvals_complete: bool | None = None,
        closed_only: bool | None = None,
        account_readiness: AccountReadiness | None = None,
    ) -> ComponentHealth:
        """Inspect wallet/gas/approvals readiness without triggering any live SDK side effects."""
        if balances is None:
            if not self.settings.trading_mode.uses_real_funds:
                mode_label = self.settings.trading_mode.value
                return ComponentHealth(
                    name="wallet",
                    ok=True,
                    status="paper",
                    detail=f"{mode_label.title()} trading mode active (no live wallet signing)",
                    metadata={"mode": mode_label},
                )
            keystore_exists = self.settings.keystore_path.exists()
            has_key = (
                bool(self.settings.polymarket_private_key)
                or keystore_exists
                or bool(self.settings.session_private_key)
            )
            return ComponentHealth(
                name="wallet",
                ok=has_key,
                status="unverified" if has_key else "missing",
                detail=(
                    "Wallet credentials present; balances & approvals not yet synced"
                    if has_key
                    else "No wallet keystore, private key, or session signer configured for live/canary mode"
                ),
                metadata={"keystore_exists": keystore_exists, "approvals_complete": approvals_complete},
            )

        issues: list[str] = []
        needs_pol = requires_direct_pol_gas(self.settings, balances, account_readiness)
        if needs_pol and balances.pol < self.settings.min_pol_gas:
            issues.append(
                f"{balances.pol:.2f} POL left (below {self.settings.min_pol_gas:.2f} POL minimum)"
            )
        if balances.pusd <= 0.0 and self.settings.trading_mode.uses_real_funds:
            issues.append("pUSD balance is 0.00")
        if approvals_complete is False:
            issues.append("Trading approvals incomplete")
        if closed_only is True:
            issues.append("Account is in closed-only mode")

        ok = len(issues) == 0
        return ComponentHealth(
            name="wallet",
            ok=ok,
            status="ok" if ok else "degraded",
            detail=(
                "Wallet balances ready (gas sponsored)"
                if ok and not needs_pol
                else ("Wallet balances & gas ready" if ok else "; ".join(issues))
            ),
            metadata={
                "wallet_address": balances.wallet_address,
                "wallet_type": balances.wallet_type.value,
                "is_proxy": balances.is_proxy,
                "pusd": balances.pusd,
                "usdce": balances.usdce,
                "usdc_native": balances.usdc_native,
                "pol": balances.pol,
                "approvals_complete": approvals_complete,
                "closed_only": closed_only,
            },
        )

    def check_loops(
        self,
        loop_heartbeats: dict[str, float] | None = None,
        *,
        now_epoch: float | None = None,
    ) -> ComponentHealth:
        """Check whether scan, guardian, and wallet loops ran within 3x their configured interval."""
        if not loop_heartbeats:
            return ComponentHealth(
                name="loops",
                ok=True,
                status="idle",
                detail="All checks on time (loops starting)",
                metadata={"heartbeats": {}, "stale": []},
            )

        now_ts = time.time() if now_epoch is None else now_epoch
        specs = (
            ("scan", "Market scan", self.settings.scan_interval_seconds),
            ("guardian", "Exit checks", self.settings.guardian_interval_seconds),
            ("wallet", "Wallet sync", self.settings.wallet_sync_interval_seconds),
        )
        stale_messages: list[str] = []
        ages: dict[str, float] = {}
        for key, label, interval in specs:
            last_ts = loop_heartbeats.get(key)
            if last_ts is None:
                continue
            age = max(0.0, now_ts - float(last_ts))
            ages[key] = round(age, 1)
            if age > (3.0 * interval):
                stale_messages.append(f"{label} last ran {_human_elapsed(age)}")

        if stale_messages:
            return ComponentHealth(
                name="loops",
                ok=False,
                status="stale",
                detail="; ".join(stale_messages),
                metadata={"ages_seconds": ages, "stale": stale_messages},
            )
        return ComponentHealth(
            name="loops",
            ok=True,
            status="ok",
            detail="All checks on time",
            metadata={"ages_seconds": ages, "stale": []},
        )

    async def check_paper_calibration(self) -> ComponentHealth:
        """Evaluate paper-mode Brier Score calibration record."""
        if self.db is None:
            return ComponentHealth(
                name="paper_calibration",
                ok=True,
                status="no_data",
                detail="No database attached",
                metadata={"resolved_count": 0, "closed_trades": 0},
            )

        decisions = await self.db.list_ai_decisions(TradingMode.PAPER, limit=500)
        positions = await self.db.list_positions(TradingMode.PAPER, status="closed")
        brier = compute_brier_scores(decisions)
        closed_count = len(positions)

        if brier["resolved_count"] == 0:
            detail = f"{closed_count} closed paper trade(s); awaiting resolved markets for Brier score"
        else:
            verdict = "beating market" if brier["ai_beats_market"] else "trailing market"
            detail = (
                f"{closed_count} closed paper trade(s); AI Brier {brier['ai_brier']:.4f} vs "
                f"Market {brier['market_brier']:.4f} ({verdict}, n={brier['resolved_count']})"
            )

        return ComponentHealth(
            name="paper_calibration",
            ok=True,
            status="ok" if brier["ai_beats_market"] else "info",
            detail=detail,
            metadata={"closed_trades": closed_count, **brier},
        )

    async def check_promotion_gate(
        self,
        *,
        target_mode: TradingMode | str = TradingMode.CANARY,
        account_readiness: AccountReadiness | None = None,
        source_mode: TradingMode | str = TradingMode.SHADOW,
        persist: bool = False,
    ) -> ComponentHealth:
        """Evaluate the unified Shadow -> Canary (or Live) promotion gate."""
        if self.db is None:
            report = PromotionGateReport(
                eligible_for_canary=False,
                blocking_reasons=["database_disconnected"],
            )
            return ComponentHealth(
                name="promotion_gate",
                ok=False,
                status="disconnected",
                detail="Database handle not attached",
                metadata=report.model_dump(mode="json"),
            )
        report = await evaluate_promotion_gate(
            self.db,
            self.settings,
            target_mode=target_mode,
            account_readiness=account_readiness,
            source_mode=source_mode,
            persist=persist,
        )
        ok = report.eligible_for_canary
        detail = (
            f"Eligible for {TradingMode(target_mode).value} "
            f"(clusters={report.resolved_clusters}, days={report.cohort_days}, "
            f"upper95={report.paired_brier_upper_95}, pnl=${report.shadow_net_pnl_usd:+.2f})"
            if ok
            else f"Blocked: {', '.join(report.blocking_reasons[:3])}"
        )
        return ComponentHealth(
            name="promotion_gate",
            ok=ok,
            status="ok" if ok else "blocked",
            detail=detail,
            metadata=report.model_dump(mode="json"),
        )

    async def test_connection(self, target: str) -> ComponentHealth:
        """Run a targeted health check for POST /api/health/test."""
        name = target.strip().lower()
        if name == "database":
            return await self.check_database()
        if name in ("polygon_rpc", "rpc", "polygon"):
            return await self.check_polygon_rpc()
        if name in ("polymarket", "polymarket_public", "clob", "gamma"):
            return await self.check_polymarket_public()
        if name == "geoblock":
            return await self.check_geoblock()
        if name == "llm":
            return await self.check_llm_status()
        if name in ("research", "news", "rss"):
            return self.check_research_status()
        if name == "wallet":
            return self.check_wallet_readiness()
        return ComponentHealth(
            name=name,
            ok=False,
            status="unknown",
            detail=f"Unknown health check target: {target}",
        )

    async def evaluate_go_live_checklist(
        self,
        *,
        balances: WalletBalances | None = None,
        approvals_complete: bool | None = None,
        closed_only: bool | None = None,
        geoblock_ok: bool | None = None,
        target_mode: TradingMode | str | None = None,
        account_readiness: AccountReadiness | None = None,
        include_promotion_gate: bool = False,
    ) -> dict[str, Any]:
        """Evaluate server-enforced Go-Live / Canary readiness checklist."""
        if geoblock_ok is None and self._last_geoblock is not None:
            geoblock_ok = self._last_geoblock.ok

        wallet_loaded = balances is not None and bool(balances.wallet_address)
        pusd_ok = balances is not None and balances.pusd > 0.0
        needs_pol = requires_direct_pol_gas(self.settings, balances, account_readiness)
        pol_ok = balances is not None and (not needs_pol or balances.pol >= self.settings.min_pol_gas)

        llm_health = await self.check_llm_status()
        research_health = self.check_research_status()
        ai_and_news_ok = bool(
            (llm_health.metadata.get("last_call_ok") is True)
            and research_health.ok
            and sum(research_health.metadata.get("source_counts", {}).values()) > 0
        )

        paper_cal = await self.check_paper_calibration()

        checks = [
            {
                "id": "wallet_funded",
                "label": (
                    "Wallet loaded and pUSD > 0 (gas sponsored)"
                    if not needs_pol
                    else "Wallet loaded, pUSD > 0, and sufficient POL gas"
                ),
                "ok": wallet_loaded and pusd_ok and pol_ok,
                "detail": (
                    (
                        f"pUSD={balances.pusd:.2f} (gas sponsored)"
                        if not needs_pol
                        else f"pUSD={balances.pusd:.2f}, POL={balances.pol:.2f}"
                    )
                    if balances is not None
                    else "Live wallet not loaded"
                ),
            },
            {
                "id": "trading_approvals",
                "label": "Collateral authorization available for order checks",
                "ok": approvals_complete is True,
                "detail": (
                    "Each order must also pass its exact route and amount check"
                    if approvals_complete is True
                    else ("Approvals incomplete" if approvals_complete is False else "Unverified")
                ),
            },
            {
                "id": "account_eligibility",
                "label": "Account not closed-only and region not geoblocked",
                "ok": (closed_only is False) and (geoblock_ok is True),
                "detail": (
                    "Eligible"
                    if (closed_only is False and geoblock_ok is True)
                    else f"closed_only={closed_only}, geoblock_ok={geoblock_ok}"
                ),
            },
            {
                "id": "ai_and_news",
                "label": "AI and news both succeeded in last scan",
                "ok": ai_and_news_ok,
                "detail": f"AI={llm_health.status}, News={research_health.status}",
            },
        ]

        gate_meta: dict[str, Any] | None = None
        enforce_gate = (
            include_promotion_gate
            or target_mode is not None
            or account_readiness is not None
        )
        if self.db is not None:
            resolved_target = TradingMode(target_mode) if target_mode is not None else TradingMode.CANARY
            gate_health = await self.check_promotion_gate(
                target_mode=resolved_target,
                account_readiness=account_readiness,
                persist=False,
            )
            gate_meta = gate_health.metadata
            if enforce_gate:
                checks.append(
                    {
                        "id": "promotion_gate",
                        "label": f"Shadow -> {resolved_target.value} statistical promotion gate",
                        "ok": gate_health.ok,
                        "detail": gate_health.detail,
                    }
                )

        blocking = [c["id"] for c in checks if not c["ok"]]
        result: dict[str, Any] = {
            "ready": len(blocking) == 0,
            "checks": checks,
            "blocking_reasons": blocking,
            "paper_record": paper_cal.metadata,
        }
        if gate_meta is not None:
            result["promotion_gate"] = gate_meta
        return result

    async def run_doctor(
        self,
        *,
        check_network: bool = True,
        balances: WalletBalances | None = None,
        approvals_complete: bool | None = None,
        closed_only: bool | None = None,
        loop_heartbeats: dict[str, float] | None = None,
    ) -> DoctorReport:
        """Run full diagnostic report shared by `polybot doctor` CLI and web overview."""
        components: list[ComponentHealth] = []
        warnings: list[str] = []

        if self.db is not None:
            components.append(await self.check_database())
        if check_network:
            components.append(await self.check_polygon_rpc())
            components.append(await self.check_polymarket_public())
            components.append(await self.check_geoblock())
        components.append(
            self.check_wallet_readiness(
                balances=balances,
                approvals_complete=approvals_complete,
                closed_only=closed_only,
            )
        )
        components.append(await self.check_llm_status())
        components.append(self.check_research_status())
        components.append(self.check_loops(loop_heartbeats))
        components.append(await self.check_paper_calibration())

        for comp in components:
            if not comp.ok:
                warnings.append(f"{comp.name}: {comp.detail}")

        # In paper/shadow mode, only database failure is fatal for overall doctor ok; warn on network/unconfigured
        critical_names = (
            {"database"}
            if not self.settings.trading_mode.uses_real_funds
            else {"database", "polygon_rpc", "polymarket_public", "geoblock", "wallet"}
        )
        overall_ok = all(comp.ok for comp in components if comp.name in critical_names)

        return DoctorReport(
            ok=overall_ok,
            mode=self.settings.trading_mode,
            components=components,
            warnings=warnings,
            checked_at=datetime.now(UTC),
        )

    async def build_health_slice(
        self,
        *,
        balances: WalletBalances | None = None,
        approvals_complete: bool | None = None,
        closed_only: bool | None = None,
        loop_heartbeats: dict[str, float] | None = None,
    ) -> dict[str, Any]:
        """Build the ``health`` SSE/overview slice without triggering network probes."""
        db_health = await self.check_database()
        llm_health = await self.check_llm_status()
        research_health = self.check_research_status()
        wallet_health = self.check_wallet_readiness(
            balances=balances,
            approvals_complete=approvals_complete,
            closed_only=closed_only,
        )
        loop_health = self.check_loops(loop_heartbeats)
        go_live = await self.evaluate_go_live_checklist(
            balances=balances,
            approvals_complete=approvals_complete,
            closed_only=closed_only,
        )

        connections = [
            db_health.model_dump(mode="json"),
            wallet_health.model_dump(mode="json"),
            llm_health.model_dump(mode="json"),
            research_health.model_dump(mode="json"),
        ]
        if self._last_rpc is not None:
            connections.append(self._last_rpc.model_dump(mode="json"))
        if self._last_polymarket is not None:
            connections.append(self._last_polymarket.model_dump(mode="json"))
        if self._last_geoblock is not None:
            connections.append(self._last_geoblock.model_dump(mode="json"))

        return {
            "connections": connections,
            "ai_usage": llm_health.metadata,
            "news_sources": research_health.metadata,
            "loops": loop_health.model_dump(mode="json"),
            "go_live_checklist": go_live,
            "checked_at": datetime.now(UTC).isoformat(),
        }
