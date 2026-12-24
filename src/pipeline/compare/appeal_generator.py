"""Citation-Locked Clinical Audit & Payer Negotiation Packet Generator.

Generates structured payment integrity review packets and payer policy alignment briefs
mapped to X12 CARC/RARC codes with verbatim policy citations, public source URLs,
effective dates, and confidence metadata.
"""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from pipeline.compare.rule_compiler import DIMENSION_CARC_MAP


def generate_audit_packet(
    finding: dict[str, Any],
    organization_name: str = "Enterprise Payment Integrity Operations",
    payer_record: dict[str, Any] | None = None,
    baseline_record: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Generate a source-grounded Clinical Audit / Payer Negotiation Evidence Packet."""
    now_date = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    carc = DIMENSION_CARC_MAP.get(finding["dimension"], DIMENSION_CARC_MAP["coverage_decision"])
    pc = finding.get("payer_citation") or {}
    bc = finding.get("baseline_citation") or {}
    payer_quote = pc.get("exact_quote") or pc.get("quote", "")
    base_quote = bc.get("exact_quote") or bc.get("quote", "")

    p_rec = payer_record or {}
    b_rec = baseline_record or {}
    policy_id = finding.get("payer_policy_id") or p_rec.get("policy_id", f"{finding['payer'].upper()}-{finding['topic_id']}")
    source_url = finding.get("payer_source_url") or p_rec.get("source_url", "")
    effective_date = finding.get("payer_effective_date") or p_rec.get("effective_date", "N/A")
    base_policy_id = finding.get("baseline_policy_id") or b_rec.get("policy_id", "CMS-Medicare-Baseline")
    base_source_url = finding.get("baseline_source_url") or b_rec.get("source_url", "")
    base_effective_date = finding.get("baseline_effective_date") or b_rec.get("effective_date", "N/A")
    confidence = round(float(finding.get("confidence", 0.90)), 3)
    verification_status = finding.get("verification_status", "Verified Source" if (pc.get("verified", True) and confidence >= 0.80) else "Needs Review")

    packet_text = f"""PAYMENT INTEGRITY EVIDENCE & POLICY ALIGNMENT BRIEF
====================================================================
Date:                {now_date}
Prepared By:         {organization_name}
Target Payer:        {finding['payer'].upper()} ({policy_id}, Effective {effective_date})
Clinical Service:    {finding['topic_name']} ({finding['topic_id']})
Variation Dimension: {finding['dimension']}
Risk Priority:       {finding['severity']} (Score: {finding['severity_score']}/100)
Confidence / Status: {int(confidence * 100)}% — {verification_status}
X12 CARC / RARC:     {carc['carc']} / {carc['rarc']} — {carc['label']}

1. AUDIT REVIEW HYPOTHESIS
--------------------------------------------------------------------
{finding['audit_hypothesis']}

2. SOURCE-GROUNDED POLICY COMPARISON
--------------------------------------------------------------------
• {finding['payer'].upper()} Policy ({policy_id}, Effective {effective_date}):
  Extracted Value: {finding['payer_value']}
  Source Citation: Page {pc.get('page', 1)} — {pc.get('section', 'Policy Text')}
  Public URL:      {source_url or 'Local Indexed Corpus'}
  Verbatim Excerpt: "{payer_quote}"

• CMS Medicare Baseline ({base_policy_id}, Effective {base_effective_date}):
  Extracted Value: {finding['baseline_value']}
  Source Citation: Page {bc.get('page', 1)} — {bc.get('section', 'Policy Text')}
  Public URL:      {base_source_url or 'CMS Medicare Coverage Database'}
  Verbatim Excerpt: "{base_quote}"

3. RECOMMENDED CLINICAL & CODING REVIEW ACTIONS
--------------------------------------------------------------------
1. Validate whether active claim edits align with {finding['payer'].upper()}'s documented rule
   ({policy_id}) and CMS Medicare NCD/LCD / NCCI guidelines ({base_policy_id}).
2. Sample 30–50 recent paid or pre-pay claims matching this service line and verify supporting
   clinical documentation against X12 {carc['carc']} / {carc['rarc']} criteria.
3. Log final clinical auditor determination in the PolicyPulse HITL Review Queue.

4. COMPLIANCE & RESPONSIBLE FRAMING NOTICE
--------------------------------------------------------------------
This brief is a structured payment integrity review lead derived exclusively from public
payer policy documents and CMS Medicare coverage baselines (Zero PHI; AMA CPT descriptions
and proprietary InterQual/MCG criteria excluded). Findings are review leads requiring human
clinical and coding verification prior to any claim adjustment or recovery action.
"""

    return {
        "generated_at": now_date,
        "payer": finding["payer"].upper(),
        "policy_id": policy_id,
        "effective_date": effective_date,
        "source_url": source_url,
        "baseline_policy_id": base_policy_id,
        "baseline_source_url": base_source_url,
        "confidence": confidence,
        "verification_status": verification_status,
        "topic_name": finding["topic_name"],
        "dimension": finding["dimension"],
        "carc": carc["carc"],
        "rarc": carc["rarc"],
        "packet_text": packet_text,
    }
