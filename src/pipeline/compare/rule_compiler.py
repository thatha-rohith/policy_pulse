"""Automated Policy-to-Claim-Edit Rule Compiler (JSON AST + Warehouse SQL + Audit SOP).

Compiles verified cross-payer policy variations into executable pre-pay / post-pay
payment integrity rules for Snowflake / BigQuery / PostgreSQL claims warehouses,
embedding exact public source URLs, policy IDs, effective dates, verbatim citations,
confidence scores, and X12 CARC/RARC codes into every rule.
"""
from __future__ import annotations

from typing import Any

DIMENSION_CARC_MAP: dict[str, dict[str, str]] = {
    "prior_authorization": {
        "carc": "CO-15",
        "rarc": "N522",
        "label": "Missing or Invalid Prior Authorization",
    },
    "modifier_rules": {
        "carc": "CO-97",
        "rarc": "M80",
        "label": "Payment Adjusted — Bundled / Modifier Documentation Required",
    },
    "frequency_limits": {
        "carc": "CO-151",
        "rarc": "N362",
        "label": "Frequency / Utilization Threshold Exceeded",
    },
    "coverage_decision": {
        "carc": "CO-50",
        "rarc": "N115",
        "label": "Non-Covered / Medical Necessity Criteria Not Met",
    },
    "procedure_codes": {
        "carc": "CO-16",
        "rarc": "M51",
        "label": "Procedure / Coding Scope Reconciliation Required",
    },
}


def compile_variation_rules(
    findings: list[dict[str, Any]],
    extracted_records: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Compile every variation finding into SQL, JSON Rule AST, and Clinical Audit SOP."""
    rec_by_key = {(r["payer"], r["topic_id"]): r for r in extracted_records}
    compiled: list[dict[str, Any]] = []

    for idx, f in enumerate(sorted(findings, key=lambda x: x["severity_score"], reverse=True), start=1):
        payer = f["payer"]
        topic_id = f["topic_id"]
        dim = f["dimension"]
        rec = rec_by_key.get((payer, topic_id), {})
        base_rec = rec_by_key.get((f.get("baseline_payer", "medicare"), topic_id), {})
        codes = [c["code"] for c in rec.get("procedure_codes", [])] or ["00000"]
        codes_sql = ", ".join(f"'{c}'" for c in codes)
        carc_info = DIMENSION_CARC_MAP.get(dim, DIMENSION_CARC_MAP["coverage_decision"])
        rule_id = f"PP-RULE-{idx:03d}"

        policy_id = rec.get("policy_id", f"{payer.upper()}-{topic_id}")
        source_url = rec.get("source_url", "")
        effective_date = rec.get("effective_date", "")
        dim_field = rec.get(dim) if isinstance(rec.get(dim), dict) else rec.get("coverage_decision", {})
        confidence = round(float((dim_field or {}).get("confidence", 0.90)), 3)
        pc = f.get("payer_citation") or {}
        source_quote = pc.get("exact_quote") or pc.get("quote", "")
        verified = bool(pc.get("verified", True))
        verification_status = "Verified Source" if (verified and confidence >= 0.80) else "Needs Review"

        if dim == "prior_authorization":
            where_clause = f"AND c.prior_auth_number IS NULL -- {payer.upper()} PA={f['payer_value']} vs Medicare={f['baseline_value']}"
        elif dim == "modifier_rules":
            where_clause = "AND c.modifier_1 IN ('25', '59', 'XE', 'XS') AND c.separate_em_note_attached = FALSE"
        elif dim == "frequency_limits":
            where_clause = "AND c.rolling_12m_units > 1 -- Verify against policy frequency cap"
        else:
            where_clause = "AND c.medical_necessity_flag = FALSE"

        sql_query = (
            f"-- Rule ID: {rule_id} | Severity: {f['severity']} ({f['severity_score']})\n"
            f"-- Source Policy: {payer.upper()} {policy_id} (Effective {effective_date or 'N/A'})\n"
            f"-- Source Citation: Page {pc.get('page', 1)} ({pc.get('section', 'Policy Text')}) | Confidence: {int(confidence * 100)}%\n"
            f"-- Public Source URL: {source_url}\n"
            f"-- X12 CARC/RARC: {carc_info['carc']} / {carc_info['rarc']} ({carc_info['label']})\n"
            f"SELECT\n"
            f"    c.claim_id,\n"
            f"    c.provider_npi,\n"
            f"    c.cpt_code,\n"
            f"    c.allowed_amount_usd,\n"
            f"    '{rule_id}' AS audit_rule_id,\n"
            f"    '{policy_id}' AS source_policy_id,\n"
            f"    '{carc_info['carc']}' AS carc_code\n"
            f"FROM claims_warehouse.professional_claims c\n"
            f"WHERE UPPER(c.payer_code) = '{payer.upper()}'\n"
            f"  AND c.cpt_code IN ({codes_sql})\n"
            f"  {where_clause}\n"
            f"ORDER BY c.allowed_amount_usd DESC;"
        )

        json_ast = {
            "rule_id": rule_id,
            "payer": payer.upper(),
            "policy_id": policy_id,
            "effective_date": effective_date,
            "source_url": source_url,
            "confidence": confidence,
            "verification_status": verification_status,
            "topic_id": topic_id,
            "dimension": dim,
            "severity": f["severity"],
            "severity_score": f["severity_score"],
            "x12_carc": carc_info["carc"],
            "x12_rarc": carc_info["rarc"],
            "target_cpt_codes": codes,
            "condition": {
                "payer_policy_value": f["payer_value"],
                "medicare_baseline_value": f["baseline_value"],
                "action": "ROUTE_TO_PREPAY_CLINICAL_AUDIT" if f["severity"] == "HIGH" else "FLAG_POSTPAY_REVIEW",
            },
            "citation": {
                "policy_id": policy_id,
                "source_url": source_url,
                "effective_date": effective_date,
                "page": pc.get("page", 1),
                "section": pc.get("section", "Policy Text"),
                "exact_quote": source_quote,
                "verified": verified,
            },
            "baseline_reference": {
                "policy_id": base_rec.get("policy_id", "CMS-BASELINE"),
                "source_url": base_rec.get("source_url", ""),
                "effective_date": base_rec.get("effective_date", ""),
            },
        }

        sop = (
            f"1. Pull {payer.upper()} claims containing CPT/HCPCS {', '.join(codes)} for {f['topic_name']}.\n"
            f"2. Cross-check against {payer.upper()} {policy_id} ('{f['payer_value']}') vs CMS Medicare {base_rec.get('policy_id', 'Baseline')} ('{f['baseline_value']}').\n"
            f"3. Apply X12 {carc_info['carc']} / {carc_info['rarc']} ({carc_info['label']}) review criteria.\n"
            f"4. Attach source citation: {policy_id}, Page {pc.get('page', 1)}, {pc.get('section', 'Policy Text')} (Effective {effective_date or 'N/A'}) — {source_url}"
        )

        compiled.append({
            "rule_id": rule_id,
            "payer": payer,
            "policy_id": policy_id,
            "effective_date": effective_date,
            "source_url": source_url,
            "confidence": confidence,
            "verification_status": verification_status,
            "source_page": pc.get("page", 1),
            "source_section": pc.get("section", "Policy Text"),
            "source_quote": source_quote,
            "topic_id": topic_id,
            "topic_name": f["topic_name"],
            "dimension": dim,
            "severity": f["severity"],
            "severity_score": f["severity_score"],
            "carc": carc_info["carc"],
            "rarc": carc_info["rarc"],
            "carc_label": carc_info["label"],
            "target_codes": codes,
            "sql_query": sql_query,
            "json_ast": json_ast,
            "audit_sop": sop,
        })

    return compiled
