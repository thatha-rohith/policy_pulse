"""US Covered-Lives Market Access & Payer Mix Friction Engine.

Weights cross-payer coverage and prior-authorization rules by illustrative US payer
covered-lives footprints (adjustable per client's regional payer mix) to compute
Market Access Friction Scores per clinical topic.
"""
from __future__ import annotations

from collections import defaultdict
from typing import Any

# Illustrative US covered-lives market weights (in millions) for market-access benchmarking
DEFAULT_COVERED_LIVES_M: dict[str, float] = {
    "medicare": 67.0,
    "uhc": 50.0,
    "anthem": 46.0,
    "aetna": 36.0,
    "cigna": 18.0,
    "humana": 17.0,
}


def compute_market_access_metrics(
    extracted_records: list[dict[str, Any]],
    covered_lives_map: dict[str, float] | None = None,
) -> dict[str, Any]:
    """Compute covered-lives-weighted Prior Auth & Restrictiveness metrics by topic."""
    weights = covered_lives_map or DEFAULT_COVERED_LIVES_M
    by_topic: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for r in extracted_records:
        by_topic[r["topic_id"]].append(r)

    topics_out: list[dict[str, Any]] = []
    for tid, recs in sorted(by_topic.items()):
        total_m = 0.0
        pa_m = 0.0
        restrictive_mod_m = 0.0
        payers_included: list[str] = []
        for r in recs:
            p = r["payer"]
            w = float(weights.get(p, 5.0))
            total_m += w
            payers_included.append(p.upper())
            if str(r["prior_authorization"]["value"]) == "required":
                pa_m += w
            if str(r["modifier_rules"]["value"]) not in ("standard_ncci_edits_only", "standard_ncci_rules", "none", ""):
                restrictive_mod_m += w

        pa_pct = round((pa_m / max(0.1, total_m)) * 100.0, 1)
        mod_pct = round((restrictive_mod_m / max(0.1, total_m)) * 100.0, 1)
        friction_score = round(0.65 * pa_pct + 0.35 * mod_pct)

        topics_out.append({
            "topic_id": tid,
            "topic_label": tid.replace("_", " ").title(),
            "covered_lives_tracked_m": round(total_m, 1),
            "pa_covered_lives_pct": pa_pct,
            "strict_modifier_lives_pct": mod_pct,
            "market_friction_score": friction_score,
            "payers_tracked": sorted(set(payers_included)),
        })

    topics_out.sort(key=lambda x: x["market_friction_score"], reverse=True)
    return {
        "total_us_footprint_m": round(sum(weights.values()), 1),
        "weights_note": "Illustrative US payer covered-lives weights (millions) for market-access benchmarking.",
        "by_topic": topics_out,
    }
