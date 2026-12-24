"""Payer Strictness & Compliance Scorecard Engine.

Benchmarks every indexed payer (0-100) across 5 payment integrity control dimensions
and computes each commercial payer's Medicare Alignment & Drift Index.
"""
from __future__ import annotations

from collections import defaultdict
from typing import Any


def compute_payer_scorecards(
    extracted_records: list[dict[str, Any]],
    findings: list[dict[str, Any]],
    baseline_payer: str = "medicare",
) -> dict[str, Any]:
    """Build multi-dimensional strictness & Medicare alignment scorecards per payer."""
    by_payer: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for rec in extracted_records:
        by_payer[rec["payer"]].append(rec)

    findings_by_payer: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for f in findings:
        findings_by_payer[f["payer"]].append(f)

    scorecards: list[dict[str, Any]] = []
    for payer, recs in sorted(by_payer.items(), key=lambda kv: (0 if kv[0] == baseline_payer else 1, kv[0])):
        n = max(1, len(recs))
        pa_req = sum(1 for r in recs if str(r["prior_authorization"]["value"]) == "required")
        cond_cov = sum(1 for r in recs if str(r["coverage_decision"]["value"]) in ("conditional", "not_covered"))
        strict_mod = sum(
            1 for r in recs
            if str(r["modifier_rules"]["value"]) not in ("standard_ncci_rules", "none", "")
        )
        capped_freq = sum(
            1 for r in recs
            if "no_stated_limit" not in str(r["frequency_limits"]["value"]).lower()
        )
        avg_conf = sum(
            (
                float(r["coverage_decision"].get("confidence", 0.9))
                + float(r["prior_authorization"].get("confidence", 0.9))
                + float(r["modifier_rules"].get("confidence", 0.9))
            ) / 3.0
            for r in recs
        ) / n

        pa_score = round((pa_req / n) * 100)
        clinical_score = round((cond_cov / n) * 100)
        coding_score = round((strict_mod / n) * 100)
        limit_score = round((capped_freq / n) * 100)
        citation_score = round(avg_conf * 100)

        # Weighted Strictness Index (0-100)
        strictness_index = round(
            0.30 * pa_score
            + 0.25 * clinical_score
            + 0.25 * coding_score
            + 0.20 * limit_score
        )

        p_findings = findings_by_payer.get(payer, [])
        high_leads = sum(1 for f in p_findings if f["severity"] == "HIGH")
        avg_sev = round(sum(f["severity_score"] for f in p_findings) / len(p_findings), 1) if p_findings else 0.0
        medicare_alignment = 100 if payer == baseline_payer else max(15, round(100 - avg_sev * 0.85))

        tier = (
            "CMS Baseline"
            if payer == baseline_payer
            else ("High Control" if strictness_index >= 70 else ("Moderate Control" if strictness_index >= 45 else "Permissive / Audit Priority"))
        )

        scorecards.append({
            "payer": payer,
            "is_baseline": payer == baseline_payer,
            "policies_indexed": len(recs),
            "topics_covered": sorted({r["topic_id"] for r in recs}),
            "strictness_index": strictness_index,
            "medicare_alignment_score": medicare_alignment,
            "control_tier": tier,
            "variation_leads": len(p_findings),
            "high_severity_leads": high_leads,
            "dimensions": {
                "prior_auth_rigor": pa_score,
                "clinical_criteria": clinical_score,
                "coding_modifier_guardrails": coding_score,
                "frequency_caps": limit_score,
                "citation_confidence": citation_score,
            },
        })

    return {
        "baseline_payer": baseline_payer,
        "payers_benchmarked": len(scorecards),
        "scorecards": scorecards,
    }
