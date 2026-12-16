"""Deterministic Polymarket settlement rule compiler, dispute-hazard scorer, and DB versioning."""

from __future__ import annotations

import hashlib
import json
import re
from datetime import UTC, datetime
from typing import Any

from polybot.db import Database
from polybot.models import CompiledMarketRules, MarketCandidate

# Subjective phrasing that historically correlates with UMA DVM disputes
_SUBJECTIVE_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("credible reporting", re.compile(r"\bcredible\s+reporting\b", re.IGNORECASE)),
    ("consensus", re.compile(r"\b(?:broad\s+|general\s+)?consensus\b", re.IGNORECASE)),
    ("announced", re.compile(r"\b(?:publicly\s+)?announced\b", re.IGNORECASE)),
    ("officially", re.compile(r"\bofficially\b", re.IGNORECASE)),
    ("widely reported", re.compile(r"\bwidely\s+reported\b", re.IGNORECASE)),
    ("in the opinion", re.compile(r"\bin\s+the\s+opinion\b", re.IGNORECASE)),
    ("sole discretion", re.compile(r"\bsole\s+discretion\b", re.IGNORECASE)),
    ("reasonable interpretation", re.compile(r"\breasonable\s+interpretation\b", re.IGNORECASE)),
    ("de facto", re.compile(r"\bde\s+facto\b", re.IGNORECASE)),
)

_CHAINLINK_RE = re.compile(
    r"\b(?:chainlink|twap|data\s+streams|5[\s-]?min|15[\s-]?min|up\s+or\s+down)\b",
    re.IGNORECASE,
)
_DATA_ORACLE_RE = re.compile(
    r"\b(?:binance|coinbase|kraken|coingecko|fred|bls\.gov|bea\.gov|federalreserve\.gov|"
    r"noaa|weather\.gov|aviationweather\.gov|metar|wunderground|sec\.gov|edgar|"
    r"nasdaq|nyse|cme|spglobal|espn|nba\.com|nfl\.com|mlb\.com|nhl\.com|"
    r"spot\s+price|1m\s+candle|1-minute\s+candle|closing\s+price|official\s+box\s+score)\b",
    re.IGNORECASE,
)
_LFMP_RE = re.compile(
    r"\b(?:last\s+fair\s+market\s+price|lfmp|50-50\s+if\s+postponed|walkover)\b",
    re.IGNORECASE,
)
_GEOPOLITICS_RE = re.compile(
    r"\b(?:geopolitic|ceasefire|invasion|missile|strike|sanction|treaty|war\b|military|"
    r"ukraine|russia|israel|iran|gaza|taiwan|china\s+blockade|nato|un\s+security)\b",
    re.IGNORECASE,
)
_POLICY_RE = re.compile(
    r"\b(?:policy|legislation|congress|senate|house\s+bill|executive\s+order|tariff|"
    r"sec\s+approve|fda\s+approve|supreme\s+court|regulation|indict|impeach|cabinet|"
    r"election|nominee|primary|white\s+house|presidential)\b",
    re.IGNORECASE,
)
_TIMEZONE_RE = re.compile(
    r"\b(?:UTC|GMT|ET|EST|EDT|PT|PST|PDT|CT|CST|CDT|CET|CEST|JST|"
    r"Eastern\s+Time|Pacific\s+Time|Central\s+Time|Universal\s+Time)\b",
    re.IGNORECASE,
)
_ISO_DATE_RE = re.compile(
    r"\b(20\d{2}-\d{2}-\d{2}(?:[T ]\d{2}:\d{2}(?::\d{2})?(?:Z|[+-]\d{2}:?\d{2})?)?)\b"
)
_MONTH_DATE_RE = re.compile(
    r"\b(January|February|March|April|May|June|July|August|September|October|November|December|"
    r"Jan|Feb|Mar|Apr|Jun|Jul|Aug|Sep|Sept|Oct|Nov|Dec)\.?\s+(\d{1,2}),?\s+(20\d{2})"
    r"(?:\s+(?:at\s+)?(\d{1,2})(?::(\d{2}))?\s*(AM|PM)?)?\s*"
    r"(UTC|GMT|ET|EST|EDT|PT|PST|PDT|CT|CST|CDT)?\b",
    re.IGNORECASE,
)
_URL_EXTRACT_RE = re.compile(r"https?://[^\s)\]>\"']+", re.IGNORECASE)
_CONTRADICTION_PATTERNS: tuple[re.Pattern[str], ...] = (
    re.compile(r"\bresolves\s+yes\b.*\band\b.*\bresolves\s+no\s+under\s+the\s+same\b", re.IGNORECASE | re.DOTALL),
    re.compile(r"\bcontradict(?:s|ory)\s+resolution\b", re.IGNORECASE),
    re.compile(r"\bmarket\s+(?:is\s+)?void(?:ed)?\b", re.IGNORECASE),
    re.compile(r"\bconflicting\s+(?:cutoff|deadline|oracle|resolution\s+criteria)\b", re.IGNORECASE),
)

_MONTH_MAP = {
    "jan": 1, "january": 1,
    "feb": 2, "february": 2,
    "mar": 3, "march": 3,
    "apr": 4, "april": 4,
    "may": 5,
    "jun": 6, "june": 6,
    "jul": 7, "july": 7,
    "aug": 8, "august": 8,
    "sep": 9, "sept": 9, "september": 9,
    "oct": 10, "october": 10,
    "nov": 11, "november": 11,
    "dec": 12, "december": 12,
}
_TZ_OFFSET_HOURS = {
    "UTC": 0, "GMT": 0,
    "ET": -5, "EST": -5, "EDT": -4,
    "CT": -6, "CST": -6, "CDT": -5,
    "PT": -8, "PST": -8, "PDT": -7,
}


def compute_rules_hash(
    description: str,
    clarifications_text: str = "",
    resolution_source: str | None = None,
    question: str = "",
) -> str:
    """Compute a deterministic SHA-256 hash over normalized rule & clarification fields."""
    canonical = {
        "question": " ".join((question or "").split()),
        "description": " ".join((description or "").split()),
        "clarifications_text": " ".join((clarifications_text or "").split()),
        "resolution_source": " ".join((resolution_source or "").split()),
    }
    encoded = json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def _extract_primary_source(market: MarketCandidate, combined_text: str) -> str:
    if market.resolution_source and market.resolution_source.strip():
        return market.resolution_source.strip()[:240]
    url_match = _URL_EXTRACT_RE.search(combined_text)
    if url_match:
        return url_match.group(0).rstrip(".,;:")[:240]
    source_match = _DATA_ORACLE_RE.search(combined_text)
    if source_match:
        return source_match.group(0).strip()[:120]
    return ""


def _extract_cutoff_and_tz(
    combined_text: str,
    fallback_end: datetime | None = None,
) -> tuple[datetime | None, str, bool]:
    """Extract cutoff UTC timestamp and timezone notes, detecting conflicting cutoffs."""
    tz_matches = sorted({m.group(0).upper() for m in _TIMEZONE_RE.finditer(combined_text)})
    timezone_note = ", ".join(tz_matches)

    parsed_dates: list[datetime] = []
    for match in _ISO_DATE_RE.finditer(combined_text):
        raw = match.group(1).replace("Z", "+00:00").replace(" ", "T")
        try:
            dt = datetime.fromisoformat(raw)
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=UTC)
            parsed_dates.append(dt.astimezone(UTC))
        except ValueError:
            continue

    for match in _MONTH_DATE_RE.finditer(combined_text):
        month_name, day_s, year_s, hour_s, min_s, ampm, tz_s = match.groups()
        month = _MONTH_MAP.get(month_name.lower())
        if not month:
            continue
        try:
            hour = int(hour_s) if hour_s else 23
            minute = int(min_s) if min_s else 59
            if ampm:
                ampm_u = ampm.upper()
                if ampm_u == "PM" and hour < 12:
                    hour += 12
                elif ampm_u == "AM" and hour == 12:
                    hour = 0
            offset = _TZ_OFFSET_HOURS.get((tz_s or "UTC").upper(), 0)
            base_dt = datetime(int(year_s), month, int(day_s), hour, minute, tzinfo=UTC)
            # Local time + (-offset) = UTC
            utc_ts = base_dt.timestamp() - offset * 3600
            parsed_dates.append(datetime.fromtimestamp(utc_ts, tz=UTC))
        except ValueError:
            continue

    # Detect explicit contradiction: clarifications overriding cutoff with incompatible statement
    cutoff_utc: datetime | None = None
    if parsed_dates:
        # Use the latest mentioned cutoff (clarifications often supersede original dates)
        cutoff_utc = parsed_dates[-1]
    elif fallback_end is not None:
        cutoff_utc = fallback_end if fallback_end.tzinfo else fallback_end.replace(tzinfo=UTC)
        cutoff_utc = cutoff_utc.astimezone(UTC)

    # Contradictory timezone/date clause check
    has_conflict = False
    if (
        re.search(r"\bmust\s+occur\s+before\b.*\bmust\s+occur\s+after\b", combined_text, re.IGNORECASE | re.DOTALL)
        and len({d.date() for d in parsed_dates}) == 1
        and len(parsed_dates) >= 2
    ):
        has_conflict = parsed_dates[0] == parsed_dates[-1]

    return cutoff_utc, timezone_note, has_conflict


def classify_oracle_and_hazard(
    market: MarketCandidate,
    combined_text: str,
    subjective_terms: list[str],
) -> tuple[str, float]:
    """Classify ``oracle_kind`` and assign deterministic category/clause ``dispute_hazard``."""
    category_haystack = f"{market.category} {market.risk_factor} {market.question} {combined_text}"

    if _LFMP_RE.search(combined_text):
        oracle_kind = "lfmp"
    elif _CHAINLINK_RE.search(combined_text) or _CHAINLINK_RE.search(market.question):
        oracle_kind = "chainlink_twap"
    elif _DATA_ORACLE_RE.search(combined_text) and not subjective_terms:
        oracle_kind = "data_oracle"
    elif subjective_terms:
        oracle_kind = "uma_judgment"
    else:
        oracle_kind = "uma_objective"

    # Assign dispute hazard according to category + oracle clauses
    if oracle_kind in ("chainlink_twap", "data_oracle"):
        base_hazard = 0.005
    elif oracle_kind in ("lfmp", "uma_judgment"):
        base_hazard = 0.015
    else:
        base_hazard = 0.010

    if _GEOPOLITICS_RE.search(category_haystack):
        hazard = max(base_hazard, 0.048)
    elif _POLICY_RE.search(category_haystack):
        hazard = max(base_hazard, 0.034)
    elif subjective_terms:
        hazard = max(base_hazard, 0.015)
    else:
        hazard = base_hazard

    # Escalate hazard if clarifications exist and introduce subjective overrides
    if market.clarifications_text.strip() and subjective_terms:
        hazard = min(0.15, round(hazard + 0.005, 4))

    return oracle_kind, round(min(1.0, max(0.0, hazard)), 4)


def compile_market_rules(market: MarketCandidate) -> CompiledMarketRules:
    """Deterministically compile settlement text into ``CompiledMarketRules``."""
    description = (market.description or "").strip()
    clarifications = (market.clarifications_text or "").strip()
    res_source = (market.resolution_source or "").strip()
    question = (market.question or "").strip()

    rules_hash = compute_rules_hash(description, clarifications, res_source, question)
    combined = "\n".join(part for part in (description, clarifications, res_source) if part)

    subjective_terms = [
        label for label, pattern in _SUBJECTIVE_PATTERNS if pattern.search(combined)
    ]
    primary_source = _extract_primary_source(market, combined)
    cutoff_utc, timezone_note, date_conflict = _extract_cutoff_and_tz(combined, market.end_date)
    oracle_kind, dispute_hazard = classify_oracle_and_hazard(market, combined, subjective_terms)

    # Validate rule completeness & consistency
    has_rule_text = bool(description or res_source)
    has_contradiction = date_conflict or any(p.search(combined) for p in _CONTRADICTION_PATTERNS)

    # Also detect direct YES/NO contradiction between clarifications and description
    if clarifications and re.search(
        r"\b(?:always\s+resolves\s+both\s+yes\s+and\s+no|cannot\s+be\s+resolved|invalid\s+market)\b",
        clarifications,
        re.IGNORECASE,
    ):
        has_contradiction = True

    if has_contradiction:
        is_tradable = False
        rejection_reason = "contradictory_rules"
    elif not has_rule_text:
        is_tradable = False
        rejection_reason = "missing_rules"
    elif market.uma_state.strip().lower() in {"challenged", "disputed", "arbitration"}:
        is_tradable = False
        rejection_reason = f"uma_{market.uma_state.strip().lower()}"
    else:
        is_tradable = True
        rejection_reason = ""

    return CompiledMarketRules(
        rules_hash=rules_hash,
        oracle_kind=oracle_kind,
        primary_source=primary_source,
        cutoff_utc=cutoff_utc,
        timezone_note=timezone_note,
        subjective_terms=subjective_terms,
        dispute_hazard=dispute_hazard,
        is_tradable_rule=is_tradable,
        rejection_reason=rejection_reason,
    )


async def get_latest_rule_hash(db: Database, market_id: str) -> str | None:
    """Fetch the most recently observed ``rules_hash`` for ``market_id`` from SQLite."""
    async with db.conn.execute(
        """
        SELECT rules_hash FROM market_rule_versions
        WHERE market_id = ?
        ORDER BY observed_at DESC
        LIMIT 1
        """,
        (market_id,),
    ) as cur:
        row = await cur.fetchone()
    return str(row["rules_hash"]) if row is not None else None


async def persist_rule_snapshot(
    db: Database,
    market: MarketCandidate,
    compiled: CompiledMarketRules,
    *,
    observed_at: datetime | None = None,
) -> tuple[bool, str | None]:
    """Persist ``compiled`` to ``market_rule_versions`` and detect rule edits.

    Returns ``(rules_changed, previous_hash)``.
    ``rules_changed`` is ``True`` only when a *different* prior ``rules_hash`` already existed
    for ``market.market_id``.
    """
    ts = (observed_at or datetime.now(UTC)).astimezone(UTC).isoformat()
    clarifications_payload: list[str] = (
        [line.strip() for line in market.clarifications_text.splitlines() if line.strip()]
        if market.clarifications_text.strip()
        else []
    )
    clarifications_json = json.dumps(clarifications_payload, separators=(",", ":"))

    async with db.write_tx() as conn:
        previous_hash = await get_latest_rule_hash(db, market.market_id)
        rules_changed = previous_hash is not None and previous_hash != compiled.rules_hash
        await conn.execute(
            """
            INSERT INTO market_rule_versions (
                market_id, rules_hash, description, clarifications_json,
                oracle_kind, dispute_hazard, observed_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(market_id, rules_hash) DO UPDATE SET observed_at=excluded.observed_at
            WHERE excluded.observed_at > observed_at
            """,
            (
                market.market_id,
                compiled.rules_hash,
                market.description or "",
                clarifications_json,
                compiled.oracle_kind,
                float(compiled.dispute_hazard),
                ts,
            ),
        )

    return rules_changed, previous_hash


def apply_compiled_rules_to_market(
    market: MarketCandidate,
    compiled: CompiledMarketRules,
) -> MarketCandidate:
    """Return a copy of ``market`` enriched with compiled rule hash, oracle kind, and hazard."""
    updates: dict[str, Any] = {
        "rules_hash": compiled.rules_hash,
        "oracle_kind": compiled.oracle_kind,
        "dispute_hazard": compiled.dispute_hazard,
    }
    if compiled.primary_source and not market.resolution_source:
        updates["resolution_source"] = compiled.primary_source
    return market.model_copy(update=updates)
