"""High-Throughput Batch Claims Adjudication & Overpayment Detection Engine.

Adjudicates hundreds or thousands of synthetic medical claims against all 6 indexed
payers' extracted policy rules AND CMS NCCI PTP/MUE edits in milliseconds, returning
exact throughput, flagged overpayment savings, and per-rule hit counts.
"""
from __future__ import annotations

import csv
import io
import random
import time
from typing import Any

from pipeline.compare.claim_simulator import simulate_claim_across_payers

# Synthetic claim templates (public CPT/HCPCS/ICD-10 code numbers only; zero PHI)
SYNTHETIC_TEMPLATES: list[dict[str, Any]] = [
    {"cpt": "43644", "sec": "", "icd": "E66.01", "mod": "", "billed": 22400.0, "topic": "bariatric_surgery"},
    {"cpt": "43644", "sec": "43775", "icd": "E66.01", "mod": "", "billed": 31800.0, "topic": "bariatric_surgery"},
    {"cpt": "43775", "sec": "", "icd": "E66.2", "mod": "", "billed": 18900.0, "topic": "bariatric_surgery"},
    {"cpt": "95810", "sec": "", "icd": "G47.33", "mod": "", "billed": 1450.0, "topic": "sleep_studies"},
    {"cpt": "95811", "sec": "95810", "icd": "G47.33", "mod": "", "billed": 2650.0, "topic": "sleep_studies"},
    {"cpt": "64483", "sec": "", "icd": "M54.16", "mod": "", "billed": 3950.0, "topic": "spinal_procedures"},
    {"cpt": "64483", "sec": "62323", "icd": "M54.16", "mod": "59", "billed": 6400.0, "topic": "spinal_procedures"},
    {"cpt": "99214", "sec": "64483", "icd": "M54.16", "mod": "25", "billed": 215.0, "topic": "modifier_25"},
    {"cpt": "99215", "sec": "", "icd": "Z00.00", "mod": "25", "billed": 295.0, "topic": "modifier_25"},
    {"cpt": "81162", "sec": "81479", "icd": "C50.919", "mod": "", "billed": 3200.0, "topic": "genetic_testing"},
    {"cpt": "81329", "sec": "", "icd": "G12.0", "mod": "", "billed": 1850.0, "topic": "genetic_testing"},
    {"cpt": "95249", "sec": "", "icd": "E11.65", "mod": "25", "billed": 740.0, "topic": "diabetes_cgm"},
    {"cpt": "A9276", "sec": "", "icd": "E10.9", "mod": "", "billed": 420.0, "topic": "diabetes_cgm"},
]


def run_batch_claim_audit(
    extracted_records: list[dict[str, Any]],
    claim_count: int = 500,
    seed: int = 42,
) -> dict[str, Any]:
    """Generate and adjudicate a deterministic batch of synthetic claims across all payers."""
    t0 = time.perf_counter()
    rng = random.Random(seed)
    count = max(20, min(5000, int(claim_count)))

    # Cache simulation results by unique scenario tuple for ultra-high throughput
    cache: dict[tuple[str, str, str, str, bool, int], dict[str, Any]] = {}

    total_billed = 0.0
    total_flagged_savings = 0.0
    status_counts: dict[str, int] = {"PASS": 0, "REVIEW": 0, "REDUCED_PAY": 0, "DENY": 0}
    payer_savings: dict[str, float] = {}
    rule_hits: dict[str, int] = {
        "Prior Auth Missing": 0,
        "CMS NCCI PTP Conflict": 0,
        "CMS MUE Unit Limit": 0,
        "Modifier 25 50% Reduction": 0,
        "Policy Frequency Cap": 0,
    }
    sample_flagged: list[dict[str, Any]] = []

    for i in range(1, count + 1):
        tpl = rng.choice(SYNTHETIC_TEMPLATES)
        has_pa = rng.random() < 0.62
        units = 1 if rng.random() < 0.85 else rng.choice([2, 3])
        key = (tpl["cpt"], tpl["sec"], tpl["icd"], tpl["mod"], has_pa, units)
        if key not in cache:
            cache[key] = simulate_claim_across_payers(
                extracted_records=extracted_records,
                cpt_code=tpl["cpt"],
                secondary_cpt=tpl["sec"],
                icd10_code=tpl["icd"],
                modifier=tpl["mod"],
                has_prior_auth=has_pa,
                annual_units=units,
            )
        sim = cache[key]
        if not sim["verdicts"]:
            continue

        # Pick a commercial payer verdict if available, else medicare
        commercials = [v for v in sim["verdicts"] if v["payer"] != "medicare"]
        chosen = rng.choice(commercials) if commercials else sim["verdicts"][0]
        billed = tpl["billed"] * units
        total_billed += billed
        st = chosen["status"]
        status_counts[st] = status_counts.get(st, 0) + 1

        pct_saved = (100 - chosen["reimbursement_pct"]) / 100.0
        saved = billed * pct_saved
        if saved > 0:
            total_flagged_savings += saved
            payer_savings[chosen["payer"]] = payer_savings.get(chosen["payer"], 0.0) + saved

        reasons_joined = " ".join(chosen["reasons"]).lower()
        if "prior authorization" in reasons_joined:
            rule_hits["Prior Auth Missing"] += 1
        if "ncci ptp" in reasons_joined:
            rule_hits["CMS NCCI PTP Conflict"] += 1
        if "mue" in reasons_joined:
            rule_hits["CMS MUE Unit Limit"] += 1
        if "50%" in reasons_joined:
            rule_hits["Modifier 25 50% Reduction"] += 1
        if "exceeds policy limit" in reasons_joined:
            rule_hits["Policy Frequency Cap"] += 1

        if st != "PASS" and len(sample_flagged) < 25:
            sample_flagged.append({
                "claim_id": f"SYN-CLM-{i:05d}",
                "payer": chosen["payer"].upper(),
                "policy_id": chosen["policy_id"],
                "cpt": tpl["cpt"],
                "secondary_cpt": tpl["sec"],
                "icd10": tpl["icd"],
                "modifier": tpl["mod"] or "—",
                "units": units,
                "has_pa": has_pa,
                "billed_usd": round(billed, 2),
                "status": st,
                "flagged_savings_usd": round(saved, 2),
                "reason": chosen["reasons"][0],
                "citation_page": chosen["citation"].get("page", 1),
                "citation_section": chosen["citation"].get("section", "Policy"),
            })

    elapsed_ms = max(1.0, (time.perf_counter() - t0) * 1000.0)
    throughput = int(round((count / elapsed_ms) * 1000.0))

    return {
        "claims_processed": count,
        "elapsed_ms": round(elapsed_ms, 2),
        "throughput_claims_per_sec": throughput,
        "total_billed_usd": round(total_billed, 2),
        "total_flagged_savings_usd": round(total_flagged_savings, 2),
        "savings_rate_pct": round((total_flagged_savings / max(1.0, total_billed)) * 100.0, 2),
        "status_counts": status_counts,
        "payer_savings": {k: round(v, 2) for k, v in sorted(payer_savings.items(), key=lambda kv: kv[1], reverse=True)},
        "rule_hits": rule_hits,
        "sample_flagged": sample_flagged,
        "disclaimer": "Synthetic claim stream generated for payment integrity engine demonstration (zero PHI).",
    }


def batch_results_to_csv(batch: dict[str, Any]) -> bytes:
    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow([
        "Claim ID", "Payer", "Policy ID", "Primary CPT", "Secondary CPT",
        "ICD-10", "Modifier", "Units", "Prior Auth", "Billed USD",
        "Verdict", "Flagged Savings USD", "Reason", "Source Page", "Source Section",
    ])
    for row in batch.get("sample_flagged", []):
        writer.writerow([
            row["claim_id"], row["payer"], row["policy_id"], row["cpt"], row["secondary_cpt"],
            row["icd10"], row["modifier"], row["units"], row["has_pa"], row["billed_usd"],
            row["status"], row["flagged_savings_usd"], row["reason"],
            row["citation_page"], row["citation_section"],
        ])
    return buf.getvalue().encode("utf-8")
