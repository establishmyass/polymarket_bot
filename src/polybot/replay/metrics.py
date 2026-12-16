"""Deterministic paired Brier, cluster/day bootstrap, ECE, and markout calibration metrics."""

from __future__ import annotations

import math
import random
from collections import defaultdict
from collections.abc import Mapping, Sequence
from typing import Any

DEFAULT_BOOTSTRAP_SAMPLES = 2000
DEFAULT_BOOTSTRAP_SEED = 20261216


def _extract_model_prob(row: Mapping[str, Any]) -> float | None:
    for key in ("p_blended", "calibrated_ai_prob_yes", "raw_ai_prob_yes"):
        val = row.get(key)
        if val is not None:
            try:
                num = float(val)
                if math.isfinite(num) and 0.0 <= num <= 1.0:
                    return num
            except (TypeError, ValueError):
                continue
    return None


def _extract_market_prob(row: Mapping[str, Any]) -> float | None:
    val = row.get("market_price_yes")
    if val is None:
        return None
    try:
        num = float(val)
        return num if math.isfinite(num) and 0.0 <= num <= 1.0 else None
    except (TypeError, ValueError):
        return None


def _is_fractional_split(row: Mapping[str, Any]) -> bool:
    payout = row.get("payout_ratio")
    if payout is None:
        return False
    try:
        val = float(payout)
    except (TypeError, ValueError):
        return False
    return 0.0 < val < 1.0


def _binary_outcome(row: Mapping[str, Any]) -> int | None:
    if _is_fractional_split(row):
        return None
    resolved = row.get("resolved_yes")
    if resolved in (0, 1):
        return int(resolved)
    payout = row.get("payout_ratio")
    if payout in (0, 1, 0.0, 1.0):
        return int(payout)
    return None


def compute_expected_calibration_error(
    probs: Sequence[float],
    outcomes: Sequence[int],
    *,
    num_bins: int = 10,
) -> float | None:
    """Compute 10-bin Expected Calibration Error (ECE) over binary outcomes."""
    n = min(len(probs), len(outcomes))
    if n == 0:
        return None
    bins: list[list[tuple[float, int]]] = [[] for _ in range(max(2, num_bins))]
    for p, y in zip(probs[:n], outcomes[:n], strict=True):
        idx = min(len(bins) - 1, max(0, int(p * len(bins))))
        bins[idx].append((p, y))

    ece = 0.0
    for bucket in bins:
        if not bucket:
            continue
        avg_p = sum(p for p, _ in bucket) / len(bucket)
        avg_y = sum(y for _, y in bucket) / len(bucket)
        ece += (len(bucket) / n) * abs(avg_p - avg_y)
    return round(ece, 6)


def _cluster_bootstrap_upper_95(
    groups: Mapping[str, list[float]],
    *,
    samples: int = DEFAULT_BOOTSTRAP_SAMPLES,
    seed: int = DEFAULT_BOOTSTRAP_SEED,
) -> float | None:
    """Compute one-sided 95% upper confidence bound on mean paired ΔBS via cluster bootstrap."""
    keys = sorted(groups.keys())
    k = len(keys)
    if k == 0:
        return None
    if k == 1:
        vals = groups[keys[0]]
        return round(sum(vals) / len(vals), 6) if vals else None

    rng = random.Random(seed)
    group_sums = [sum(groups[key]) for key in keys]
    group_counts = [len(groups[key]) for key in keys]

    draws: list[float] = []
    n_draws = max(100, int(samples))
    for _ in range(n_draws):
        total_sum = 0.0
        total_n = 0
        for _ in range(k):
            idx = rng.randrange(k)
            total_sum += group_sums[idx]
            total_n += group_counts[idx]
        if total_n > 0:
            draws.append(total_sum / total_n)

    if not draws:
        return None
    draws.sort()
    # One-sided 95% upper bound (conservative: ceil(0.95 * n) - 1)
    upper_idx = min(len(draws) - 1, max(0, math.ceil(0.95 * len(draws)) - 1))
    return round(draws[upper_idx], 6)


def compute_paired_brier_metrics(
    decisions: Sequence[Mapping[str, Any]],
    *,
    markouts: Sequence[Mapping[str, Any]] = (),
    bootstrap_samples: int = DEFAULT_BOOTSTRAP_SAMPLES,
    seed: int = DEFAULT_BOOTSTRAP_SEED,
) -> dict[str, Any]:
    """Compute paired Brier loss difference, conservative day/cluster bootstrap 95% UCB, BSS, and ECE.

    Excludes ``0.50`` / fractional splits from binary Brier and reports them separately.
    """
    binary_rows: list[tuple[float, float, int, str, str]] = []
    fractional_split_count = 0
    total_decisions = len(decisions)
    labeled_total = 0
    all_days: set[str] = set()

    for row in decisions:
        created = str(row.get("created_at") or "")
        day_key = created[:10] if len(created) >= 10 else "unknown"
        if day_key != "unknown":
            all_days.add(day_key)

        if _is_fractional_split(row):
            fractional_split_count += 1
            labeled_total += 1
            continue

        y = _binary_outcome(row)
        if y is None:
            continue
        labeled_total += 1

        p_model = _extract_model_prob(row)
        p_mkt = _extract_market_prob(row)
        if p_model is None or p_mkt is None:
            continue

        cluster_key = str(row.get("event_id") or "").strip() or str(
            row.get("condition_id") or row.get("market_id") or ""
        )
        binary_rows.append((p_model, p_mkt, y, cluster_key, day_key))

    labeled_ratio = round(labeled_total / total_decisions, 4) if total_decisions > 0 else 0.0

    # 60s markout average across order_markouts
    markout_vals = [
        float(m["markout_60s_bps"])
        for m in markouts
        if m.get("markout_60s_bps") is not None and math.isfinite(float(m["markout_60s_bps"]))
    ]
    avg_markout_60s_bps = (
        round(sum(markout_vals) / len(markout_vals), 2) if markout_vals else None
    )

    if not binary_rows:
        return {
            "total_decisions": total_decisions,
            "binary_resolved_count": 0,
            "fractional_split_count": fractional_split_count,
            "resolved_clusters": 0,
            "cohort_days": len(all_days),
            "labeled_ratio": labeled_ratio,
            "model_brier": None,
            "market_brier": None,
            "paired_brier_delta": None,
            "paired_brier_upper_95": None,
            "brier_skill_score": None,
            "ece": None,
            "avg_markout_60s_bps": avg_markout_60s_bps,
        }

    model_sq: list[float] = []
    mkt_sq: list[float] = []
    deltas: list[float] = []
    probs: list[float] = []
    outcomes: list[int] = []
    by_cluster: dict[str, list[float]] = defaultdict(list)
    by_day: dict[str, list[float]] = defaultdict(list)

    for p_model, p_mkt, y, cluster_key, day_key in binary_rows:
        ms = (p_model - y) ** 2
        ks = (p_mkt - y) ** 2
        delta = ms - ks
        model_sq.append(ms)
        mkt_sq.append(ks)
        deltas.append(delta)
        probs.append(p_model)
        outcomes.append(y)
        by_cluster[cluster_key].append(delta)
        if day_key != "unknown":
            by_day[day_key].append(delta)

    n = len(binary_rows)
    model_brier = sum(model_sq) / n
    market_brier = sum(mkt_sq) / n
    paired_delta = sum(deltas) / n
    bss = (1.0 - (model_brier / market_brier)) if market_brier > 0.0 else None
    ece = compute_expected_calibration_error(probs, outcomes)

    cluster_ucb = _cluster_bootstrap_upper_95(
        by_cluster,
        samples=bootstrap_samples,
        seed=seed,
    )
    day_ucb = (
        _cluster_bootstrap_upper_95(by_day, samples=bootstrap_samples, seed=seed + 1)
        if len(by_day) >= 2
        else None
    )
    # Use the more conservative (larger) 95% upper confidence bound across cluster and day resampling
    if cluster_ucb is not None and day_ucb is not None:
        upper_95 = max(cluster_ucb, day_ucb)
    else:
        upper_95 = cluster_ucb if cluster_ucb is not None else day_ucb

    return {
        "total_decisions": total_decisions,
        "binary_resolved_count": n,
        "fractional_split_count": fractional_split_count,
        "resolved_clusters": len(by_cluster),
        "cohort_days": len(all_days),
        "labeled_ratio": labeled_ratio,
        "model_brier": round(model_brier, 6),
        "market_brier": round(market_brier, 6),
        "paired_brier_delta": round(paired_delta, 6),
        "paired_brier_upper_95": upper_95,
        "brier_skill_score": round(bss, 6) if bss is not None else None,
        "ece": ece,
        "avg_markout_60s_bps": avg_markout_60s_bps,
    }
