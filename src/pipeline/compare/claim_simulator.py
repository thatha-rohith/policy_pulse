"""Cross-Payer Claim Adjudication & CMS NCCI Simulator.

Simulates how a medical claim (CPT/HCPCS, optional companion CPT for NCCI PTP,
ICD-10, Modifier, Prior Auth, Annual Units) adjudicates across Medicare and every
commercial payer's extracted policy rules + public CMS NCCI PTP/MUE edits.
"""
from __future__ import annotations

import re
from typing import Any

from pipeline.compare.ncci_engine import check_ncci_claim


def _parse_numeric_limit(limit_str: str) -> int | None:
    low = limit_str.lower()
    if "no_stated_limit" in low:
        return None
    if "one " in low or "once " in low:
        return 1
    m = re.search(r"\b(\d+)\b", low)
    return int(m.group(1)) if m else None


def simulate_claim_across_payers(
    extracted_records: list[dict[str, Any]],
    cpt_code: str,
    icd10_code: str = "",
    modifier: str = "",
    has_prior_auth: bool = False,
    annual_units: int = 1,
    secondary_cpt: str = "",
) -> dict[str, Any]:
    """Run a claim scenario against every matching payer policy + CMS NCCI PTP/MUE edits."""
    cpt = cpt_code.strip().upper()
    icd = icd10_code.strip().upper()
    mod = modifier.strip().upper()
    sec = secondary_cpt.strip().upper()

    ncci_result = check_ncci_claim(
        primary_code=cpt,
        secondary_code=sec,
        modifier=mod,
        units=annual_units,
    )

    matching = [
        r for r in extracted_records
        if any(c["code"].upper() == cpt for c in r.get("procedure_codes", []))
    ]

    verdicts: list[dict[str, Any]] = []
    for rec in matching:
        reasons: list[str] = []
        citations: list[dict[str, Any]] = []
        status = "PASS"
        reimbursement_pct = 100

        # 1. Coverage check
        cov = rec["coverage_decision"]
        if cov["value"] == "not_covered":
            status = "DENY"
            reimbursement_pct = 0
            reasons.append("Service is marked not covered by policy.")
            citations.append(cov["citation"])

        # 2. Prior Authorization check
        pa = rec["prior_authorization"]
        if pa["value"] == "required" and not has_prior_auth:
            status = "DENY"
            reimbursement_pct = 0
            reasons.append("Prior authorization is required but not attached to claim.")
            citations.append(pa["citation"])

        # 3. Diagnosis code alignment check
        if icd:
            allowed_diags = {c["code"].upper() for c in rec.get("diagnosis_codes", [])}
            if allowed_diags and icd not in allowed_diags:
                if status == "PASS":
                    status = "REVIEW"
                reasons.append(f"ICD-10 '{icd}' is outside policy's listed diagnosis codes ({', '.join(sorted(allowed_diags))}).")
                citations.append(cov["citation"])

        # 4. Frequency / Utilization limit check
        lim = rec["frequency_limits"]
        max_units = _parse_numeric_limit(str(lim["value"]))
        if max_units is not None and annual_units > max_units:
            status = "DENY"
            reimbursement_pct = 0
            reasons.append(f"Requested {annual_units} unit(s) exceeds policy limit ({lim['value']}).")
            citations.append(lim["citation"])

        # 5. Modifier 25 / 59 payment rules
        mrule = rec["modifier_rules"]
        if mod == "25":
            if "50pct_reduction" in str(mrule["value"]):
                if status == "PASS":
                    status = "REDUCED_PAY"
                reimbursement_pct = min(reimbursement_pct, 50)
                reasons.append("Modifier 25 same-day E&M allowance reduced by 50% under payer policy.")
                citations.append(mrule["citation"])
            elif "separate_documentation" in str(mrule["value"]):
                if status == "PASS":
                    status = "REVIEW"
                reasons.append("Modifier 25 requires separate clinical documentation verification.")
                citations.append(mrule["citation"])

        # 6. CMS NCCI PTP/MUE overlay
        for edit in ncci_result["edits_fired"]:
            if edit["status"] == "DENY":
                status = "DENY"
                reimbursement_pct = 0
                reasons.append(f"[CMS NCCI {edit['edit_type']}] {edit['message']}")
            elif edit["status"] == "BYPASS_WITH_REVIEW" and status == "PASS":
                status = "REVIEW"
                reasons.append(f"[CMS NCCI {edit['edit_type']}] {edit['message']}")

        if not reasons:
            reasons.append("Claim meets extracted coverage, PA, limit, modifier, and CMS NCCI rules.")
            citations.append(cov["citation"])

        verdicts.append({
            "payer": rec["payer"],
            "policy_id": rec["policy_id"],
            "topic_id": rec["topic_id"],
            "status": status,
            "reimbursement_pct": reimbursement_pct,
            "reasons": reasons,
            "citation": citations[0] if citations else cov["citation"],
        })

    verdicts.sort(key=lambda v: (0 if v["payer"] == "medicare" else 1, v["payer"]))

    statuses = {v["status"] for v in verdicts}
    has_divergence = len(statuses) > 1
    return {
        "claim": {
            "cpt_code": cpt,
            "secondary_cpt": sec,
            "icd10_code": icd,
            "modifier": mod,
            "has_prior_auth": has_prior_auth,
            "annual_units": annual_units,
        },
        "ncci_check": ncci_result,
        "matched_policies": len(verdicts),
        "cross_payer_divergence": has_divergence,
        "verdicts": verdicts,
    }
