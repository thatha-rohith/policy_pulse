"""Public CMS NCCI Procedure-to-Procedure (PTP) & MUE Cross-Check Engine.

Compliance Notice:
- Uses ONLY public CMS CPT/HCPCS code numbers, modifier indicators (0, 1, 9), and
  CMS edit rationales. Zero AMA CPT descriptions and zero proprietary InterQual/MCG text.
"""
from __future__ import annotations

from typing import Any

# Public CMS NCCI PTP reference pairs relevant to our 6 benchmark clinical/payment topics.
# modifier_indicator: "0" = never bypassable, "1" = bypassable with appropriate NCCI modifier (25/59/XE/XS/XP/XU).
NCCI_PTP_EDITS: list[dict[str, Any]] = [
    {
        "column1": "43644",
        "column2": "43775",
        "modifier_indicator": "0",
        "topic_id": "bariatric_surgery",
        "edit_rationale": "Mutually exclusive bariatric procedures on same surgical encounter (CMS NCCI PTP).",
        "cms_ref": "CMS NCCI Practitioner PTP Table",
    },
    {
        "column1": "43644",
        "column2": "43846",
        "modifier_indicator": "0",
        "topic_id": "bariatric_surgery",
        "edit_rationale": "Mutually exclusive primary gastric bypass codes (CMS NCCI PTP).",
        "cms_ref": "CMS NCCI Practitioner PTP Table",
    },
    {
        "column1": "95811",
        "column2": "95810",
        "modifier_indicator": "1",
        "topic_id": "sleep_studies",
        "edit_rationale": "Diagnostic and titration polysomnography codes bundled unless distinct sessions documented.",
        "cms_ref": "CMS NCCI Practitioner PTP Table",
    },
    {
        "column1": "95810",
        "column2": "95806",
        "modifier_indicator": "1",
        "topic_id": "sleep_studies",
        "edit_rationale": "Attended PSG and unattended HSAT on same date require distinct-encounter documentation.",
        "cms_ref": "CMS NCCI Practitioner PTP Table",
    },
    {
        "column1": "64483",
        "column2": "62323",
        "modifier_indicator": "1",
        "topic_id": "spinal_procedures",
        "edit_rationale": "Transforaminal and interlaminar lumbar epidural injections at same spinal region.",
        "cms_ref": "CMS NCCI Practitioner PTP Table",
    },
    {
        "column1": "22612",
        "column2": "64483",
        "modifier_indicator": "1",
        "topic_id": "spinal_procedures",
        "edit_rationale": "Spinal fusion includes routine intraoperative analgesia unless distinct nerve block.",
        "cms_ref": "CMS NCCI Practitioner PTP Table",
    },
    {
        "column1": "99214",
        "column2": "64483",
        "modifier_indicator": "1",
        "topic_id": "modifier_25",
        "edit_rationale": "Same-day E&M with minor procedure requires Modifier 25 and separately identifiable documentation.",
        "cms_ref": "CMS NCCI Policy Manual Ch. 1",
    },
    {
        "column1": "99213",
        "column2": "95249",
        "modifier_indicator": "1",
        "topic_id": "diabetes_cgm",
        "edit_rationale": "Same-day E&M alongside CGM sensor placement/interpretation requires Modifier 25 documentation.",
        "cms_ref": "CMS NCCI Policy Manual Ch. 1",
    },
    {
        "column1": "81162",
        "column2": "81479",
        "modifier_indicator": "1",
        "topic_id": "genetic_testing",
        "edit_rationale": "Unlisted molecular pathology code paired with specific gene panel requires distinct-test documentation.",
        "cms_ref": "CMS NCCI Molecular Pathology Edits",
    },
]

# Public CMS Medically Unlikely Edits (MUE) per date of service (code numbers only).
NCCI_MUE_LIMITS: dict[str, dict[str, Any]] = {
    "43644": {"mue_value": 1, "adjudication": "date_of_service", "cms_ref": "CMS MUE Practitioner Table"},
    "43775": {"mue_value": 1, "adjudication": "date_of_service", "cms_ref": "CMS MUE Practitioner Table"},
    "43846": {"mue_value": 1, "adjudication": "date_of_service", "cms_ref": "CMS MUE Practitioner Table"},
    "95810": {"mue_value": 1, "adjudication": "date_of_service", "cms_ref": "CMS MUE Practitioner Table"},
    "95811": {"mue_value": 1, "adjudication": "date_of_service", "cms_ref": "CMS MUE Practitioner Table"},
    "95806": {"mue_value": 1, "adjudication": "date_of_service", "cms_ref": "CMS MUE Practitioner Table"},
    "64483": {"mue_value": 2, "adjudication": "date_of_service", "cms_ref": "CMS MUE Practitioner Table"},
    "62323": {"mue_value": 1, "adjudication": "date_of_service", "cms_ref": "CMS MUE Practitioner Table"},
    "99213": {"mue_value": 1, "adjudication": "claim_line", "cms_ref": "CMS MUE Practitioner Table"},
    "99214": {"mue_value": 1, "adjudication": "claim_line", "cms_ref": "CMS MUE Practitioner Table"},
    "99215": {"mue_value": 1, "adjudication": "claim_line", "cms_ref": "CMS MUE Practitioner Table"},
    "81162": {"mue_value": 1, "adjudication": "date_of_service", "cms_ref": "CMS MUE Practitioner Table"},
    "81329": {"mue_value": 1, "adjudication": "date_of_service", "cms_ref": "CMS MUE Practitioner Table"},
    "95249": {"mue_value": 1, "adjudication": "date_of_service", "cms_ref": "CMS MUE Practitioner Table"},
    "A9276": {"mue_value": 3, "adjudication": "date_of_service", "cms_ref": "CMS MUE DMEPOS Table"},
}

BYPASS_MODIFIERS = {"25", "59", "XE", "XS", "XP", "XU"}


def check_ncci_claim(
    primary_code: str,
    secondary_code: str = "",
    modifier: str = "",
    units: int = 1,
) -> dict[str, Any]:
    """Evaluate a claim line (and optional companion code) against CMS NCCI PTP & MUE edits."""
    c1 = primary_code.strip().upper()
    c2 = secondary_code.strip().upper()
    mod = modifier.strip().upper().replace("MODIFIER", "").strip()
    edits_fired: list[dict[str, Any]] = []

    # 1. Check MUE limit on primary code
    mue = NCCI_MUE_LIMITS.get(c1)
    if mue and units > mue["mue_value"]:
        edits_fired.append({
            "edit_type": "MUE",
            "severity": "HIGH",
            "code_pair": c1,
            "modifier_indicator": "0",
            "status": "DENY",
            "message": f"Units billed ({units}) exceeds CMS MUE limit of {mue['mue_value']} ({mue['adjudication']}).",
            "cms_ref": mue["cms_ref"],
        })

    # 2. Check PTP edit if secondary code provided
    if c2:
        for pair in NCCI_PTP_EDITS:
            if {pair["column1"], pair["column2"]} == {c1, c2}:
                ind = pair["modifier_indicator"]
                if ind == "0":
                    edits_fired.append({
                        "edit_type": "PTP",
                        "severity": "HIGH",
                        "code_pair": f"{pair['column1']} + {pair['column2']}",
                        "modifier_indicator": "0",
                        "status": "DENY",
                        "message": f"Hard NCCI PTP conflict (Indicator 0 — modifier cannot bypass): {pair['edit_rationale']}",
                        "cms_ref": pair["cms_ref"],
                    })
                elif mod in BYPASS_MODIFIERS:
                    edits_fired.append({
                        "edit_type": "PTP",
                        "severity": "MEDIUM",
                        "code_pair": f"{pair['column1']} + {pair['column2']}",
                        "modifier_indicator": "1",
                        "status": "BYPASS_WITH_REVIEW",
                        "message": f"NCCI PTP pair bypassed with Modifier {mod} (Indicator 1): audit documentation for distinct service.",
                        "cms_ref": pair["cms_ref"],
                    })
                else:
                    edits_fired.append({
                        "edit_type": "PTP",
                        "severity": "HIGH",
                        "code_pair": f"{pair['column1']} + {pair['column2']}",
                        "modifier_indicator": "1",
                        "status": "DENY",
                        "message": f"NCCI PTP bundling edit triggered (Indicator 1 — missing valid modifier 25/59/X): {pair['edit_rationale']}",
                        "cms_ref": pair["cms_ref"],
                    })

    return {
        "primary_code": c1,
        "secondary_code": c2,
        "modifier": mod,
        "units": units,
        "mue_limit": mue["mue_value"] if mue else None,
        "edits_fired": edits_fired,
        "ncci_status": "CLEAN" if not edits_fired else edits_fired[0]["status"],
    }


def audit_policies_against_ncci(extracted_records: list[dict[str, Any]]) -> dict[str, Any]:
    """Cross-check all indexed policies against CMS NCCI PTP pairs to spot bundling guardrails."""
    exposures: list[dict[str, Any]] = []
    for rec in extracted_records:
        codes = {c["code"].upper() for c in rec.get("procedure_codes", [])}
        mrule = str(rec.get("modifier_rules", {}).get("value", ""))
        matched_pairs = [
            p for p in NCCI_PTP_EDITS
            if p["column1"] in codes and p["column2"] in codes
        ]
        for pair in matched_pairs:
            has_explicit_mod_rule = mrule not in ("standard_ncci_rules", "none", "")
            exposures.append({
                "payer": rec["payer"],
                "policy_id": rec["policy_id"],
                "topic_id": rec["topic_id"],
                "code_pair": f"{pair['column1']} + {pair['column2']}",
                "modifier_indicator": pair["modifier_indicator"],
                "policy_modifier_rule": mrule,
                "guardrail_status": "EXPLICIT_GUARDRAIL" if has_explicit_mod_rule else "RELIES_ON_DEFAULT_NCCI",
                "rationale": pair["edit_rationale"],
                "cms_ref": pair["cms_ref"],
            })

    return {
        "total_ncci_pairs_tracked": len(NCCI_PTP_EDITS),
        "total_mue_codes_tracked": len(NCCI_MUE_LIMITS),
        "policy_overlaps": exposures,
    }
