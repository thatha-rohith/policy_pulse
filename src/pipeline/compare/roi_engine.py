"""Payment Integrity Financial Exposure & ROI Estimator.

Computes transparent, assumption-driven modeled annual overpayment leakage estimates
for each cross-payer policy variation lead. All outputs are explicitly labeled as
modeled estimates based on user-adjustable parameters (not guaranteed recoveries).
"""
from __future__ import annotations

from typing import Any

# Default transparent benchmark assumptions per clinical topic (adjustable via UI/API)
TOPIC_COST_DEFAULTS: dict[str, dict[str, float]] = {
    "bariatric_surgery": {"claims_per_100k": 42.0, "avg_allowed_usd": 19500.0},
    "sleep_studies": {"claims_per_100k": 310.0, "avg_allowed_usd": 1150.0},
    "spinal_procedures": {"claims_per_100k": 185.0, "avg_allowed_usd": 3800.0},
    "modifier_25": {"claims_per_100k": 2400.0, "avg_allowed_usd": 145.0},
    "genetic_testing": {"claims_per_100k": 95.0, "avg_allowed_usd": 2400.0},
    "diabetes_cgm": {"claims_per_100k": 420.0, "avg_allowed_usd": 680.0},
}

# Modeled improper-payment leakage multiplier by variation severity & dimension
DIMENSION_LEAKAGE_RATE: dict[str, float] = {
    "prior_authorization": 0.14,
    "modifier_rules": 0.11,
    "coverage_decision": 0.16,
    "frequency_limits": 0.09,
    "procedure_codes": 0.06,
}


def compute_roi_exposure(
    findings: list[dict[str, Any]],
    covered_lives: int = 1_000_000,
    utilization_multiplier: float = 1.0,
    cost_multiplier: float = 1.0,
) -> dict[str, Any]:
    """Estimate modeled annual payment integrity exposure across variation leads."""
    lives_scale = max(10_000, covered_lives) / 100_000.0
    enriched: list[dict[str, Any]] = []
    by_payer: dict[str, float] = {}
    by_topic: dict[str, float] = {}

    total_exposure = 0.0
    high_priority_exposure = 0.0

    for f in findings:
        topic_id = f["topic_id"]
        dim = f["dimension"]
        sev_score = float(f.get("severity_score", 50))
        defaults = TOPIC_COST_DEFAULTS.get(topic_id, {"claims_per_100k": 150.0, "avg_allowed_usd": 1200.0})

        annual_claims = defaults["claims_per_100k"] * lives_scale * utilization_multiplier
        avg_allowed = defaults["avg_allowed_usd"] * cost_multiplier
        base_leakage = DIMENSION_LEAKAGE_RATE.get(dim, 0.07)
        severity_factor = max(0.35, min(1.25, sev_score / 80.0))

        modeled_usd = round(annual_claims * avg_allowed * base_leakage * severity_factor, 2)
        total_exposure += modeled_usd
        if f.get("severity") == "HIGH":
            high_priority_exposure += modeled_usd

        by_payer[f["payer"]] = round(by_payer.get(f["payer"], 0.0) + modeled_usd, 2)
        by_topic[topic_id] = round(by_topic.get(topic_id, 0.0) + modeled_usd, 2)

        enriched.append({
            "payer": f["payer"],
            "topic_id": topic_id,
            "topic_name": f.get("topic_name", topic_id),
            "dimension": dim,
            "severity": f.get("severity", "MEDIUM"),
            "severity_score": f.get("severity_score", 50),
            "modeled_annual_claims": int(round(annual_claims)),
            "modeled_exposure_usd": modeled_usd,
        })

    enriched.sort(key=lambda x: x["modeled_exposure_usd"], reverse=True)
    return {
        "assumptions": {
            "covered_lives": covered_lives,
            "utilization_multiplier": utilization_multiplier,
            "cost_multiplier": cost_multiplier,
            "disclaimer": (
                "Modeled payment integrity review estimate based on adjustable population & utilization "
                "assumptions. Findings are audit leads for clinical/coding review, not confirmed overpayments."
            ),
        },
        "total_modeled_exposure_usd": round(total_exposure, 2),
        "high_severity_exposure_usd": round(high_priority_exposure, 2),
        "by_payer": dict(sorted(by_payer.items(), key=lambda kv: kv[1], reverse=True)),
        "by_topic": dict(sorted(by_topic.items(), key=lambda kv: kv[1], reverse=True)),
        "top_opportunities": enriched[:12],
        "all_opportunities": enriched,
    }
