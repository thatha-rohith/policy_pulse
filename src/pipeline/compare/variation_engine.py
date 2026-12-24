"""Benchmark commercial payers against Medicare baseline AND peer consensus,
assigning Payment Integrity Playbook recommendations and CSV audit exports."""
from __future__ import annotations

import csv
from collections import Counter
from pathlib import Path
from typing import Any

from pipeline.extract.schemas import Citation, VariationFinding
from pipeline.normalize.aligner import compute_code_jaccard


def _severity_label(score: int) -> str:
    if score >= 75:
        return "HIGH"
    if score >= 45:
        return "MEDIUM"
    return "LOW"


def _playbook_action(dimension: str, payer_val: str, baseline_val: str) -> str:
    if dimension == "prior_authorization":
        return "Pre-Pay PA Edit" if payer_val == "not_required" else "PA Criteria Alignment Review"
    if dimension == "modifier_rules":
        return "NCCI / Modifier 25 Claim Edit"
    if dimension == "frequency_limits":
        return "Frequency / Utilization Cap Edit"
    if dimension == "coverage_decision":
        return "Medical Necessity Post-Pay Audit"
    return "Procedure Code Scope Reconciliation"


def compute_variations(
    extracted_records: list[dict[str, Any]],
    topics_cfg: dict[str, Any],
    baseline_payer: str = "medicare",
) -> list[dict[str, Any]]:
    """Compare commercial policies against Medicare baseline and commercial peer consensus."""
    by_topic: dict[str, list[dict[str, Any]]] = {}
    for rec in extracted_records:
        by_topic.setdefault(rec["topic_id"], []).append(rec)

    findings: list[dict[str, Any]] = []

    for topic_id, recs in by_topic.items():
        topic_name = topics_cfg.get(topic_id, {}).get("display_name", topic_id)
        baseline = next((r for r in recs if r["payer"] == baseline_payer), None)
        commercials = [r for r in recs if r["payer"] != baseline_payer]
        if not baseline or not commercials:
            continue

        base_proc_codes = [c["code"] for c in baseline.get("procedure_codes", [])]

        # Compute peer consensus for Prior Auth among commercial payers
        pa_counts = Counter(str(r["prior_authorization"]["value"]) for r in commercials)
        peer_pa_majority, peer_pa_n = pa_counts.most_common(1)[0]

        for rec in commercials:
            # 1. Coverage Decision divergence
            p_cov = str(rec["coverage_decision"]["value"])
            b_cov = str(baseline["coverage_decision"]["value"])
            if p_cov != b_cov:
                score = 86 if (b_cov in ("not_covered", "conditional") and p_cov == "covered") else 62
                action = _playbook_action("coverage_decision", p_cov, b_cov)
                findings.append(
                    VariationFinding(
                        topic_id=topic_id,
                        topic_name=topic_name,
                        payer=rec["payer"],
                        baseline_payer=baseline_payer,
                        dimension="coverage_decision",
                        payer_value=p_cov,
                        baseline_value=b_cov,
                        severity=_severity_label(score),
                        severity_score=score,
                        audit_hypothesis=(
                            f"[{action}] {rec['payer'].upper()} sets coverage to '{p_cov}' while "
                            f"Medicare baseline is '{b_cov}'. Review lead: evaluate whether broader coverage lacks clinical edits."
                        ),
                        payer_citation=Citation(**rec["coverage_decision"]["citation"]),
                        baseline_citation=Citation(**baseline["coverage_decision"]["citation"]),
                    ).model_dump()
                )

            # 2. Prior Authorization gap (Medicare + Peer Consensus boost)
            p_pa = str(rec["prior_authorization"]["value"])
            b_pa = str(baseline["prior_authorization"]["value"])
            is_peer_outlier = len(commercials) >= 2 and p_pa != peer_pa_majority and peer_pa_n >= 2
            if p_pa != b_pa or is_peer_outlier:
                score = 84 if (p_pa == "not_required" and (b_pa == "required" or peer_pa_majority == "required")) else 58
                if is_peer_outlier:
                    score = min(95, score + 8)
                action = _playbook_action("prior_authorization", p_pa, b_pa)
                peer_note = f" (Peer consensus: {peer_pa_n}/{len(commercials)} commercial payers use '{peer_pa_majority}'.)" if is_peer_outlier else ""
                findings.append(
                    VariationFinding(
                        topic_id=topic_id,
                        topic_name=topic_name,
                        payer=rec["payer"],
                        baseline_payer=baseline_payer,
                        dimension="prior_authorization",
                        payer_value=p_pa,
                        baseline_value=b_pa,
                        severity=_severity_label(score),
                        severity_score=score,
                        audit_hypothesis=(
                            f"[{action}] Prior auth differs ({rec['payer'].upper()}='{p_pa}' vs Medicare='{b_pa}').{peer_note} "
                            "Review lead: check post-pay medical necessity exposure where pre-pay PA is absent."
                        ),
                        payer_citation=Citation(**rec["prior_authorization"]["citation"]),
                        baseline_citation=Citation(**baseline["prior_authorization"]["citation"]),
                    ).model_dump()
                )

            # 3. Frequency / Limit variation
            p_lim = str(rec["frequency_limits"]["value"])
            b_lim = str(baseline["frequency_limits"]["value"])
            if p_lim.lower() != b_lim.lower():
                score = 80 if p_lim == "no_stated_limit" else 54
                action = _playbook_action("frequency_limits", p_lim, b_lim)
                findings.append(
                    VariationFinding(
                        topic_id=topic_id,
                        topic_name=topic_name,
                        payer=rec["payer"],
                        baseline_payer=baseline_payer,
                        dimension="frequency_limits",
                        payer_value=p_lim,
                        baseline_value=b_lim,
                        severity=_severity_label(score),
                        severity_score=score,
                        audit_hypothesis=(
                            f"[{action}] Frequency limit differs from Medicare baseline ('{p_lim}' vs '{b_lim}'). "
                            "Review lead: missing utilization caps can signal repeat-billing overpayment risk."
                        ),
                        payer_citation=Citation(**rec["frequency_limits"]["citation"]),
                        baseline_citation=Citation(**baseline["frequency_limits"]["citation"]),
                    ).model_dump()
                )

            # 4. Modifier / Bundling rule variation
            p_mod = str(rec["modifier_rules"]["value"])
            b_mod = str(baseline["modifier_rules"]["value"])
            if p_mod.lower() != b_mod.lower():
                score = 88 if "50pct_reduction" in p_mod else 66
                action = _playbook_action("modifier_rules", p_mod, b_mod)
                findings.append(
                    VariationFinding(
                        topic_id=topic_id,
                        topic_name=topic_name,
                        payer=rec["payer"],
                        baseline_payer=baseline_payer,
                        dimension="modifier_rules",
                        payer_value=p_mod,
                        baseline_value=b_mod,
                        severity=_severity_label(score),
                        severity_score=score,
                        audit_hypothesis=(
                            f"[{action}] Modifier/bundling rule diverges ({rec['payer'].upper()}='{p_mod}' vs Medicare='{b_mod}'). "
                            "Review lead: audit same-day E&M + procedure reimbursement and NCCI bypass logic."
                        ),
                        payer_citation=Citation(**rec["modifier_rules"]["citation"]),
                        baseline_citation=Citation(**baseline["modifier_rules"]["citation"]),
                    ).model_dump()
                )

            # 5. Procedure Code Scope overlap
            p_proc_codes = [c["code"] for c in rec.get("procedure_codes", [])]
            jaccard = compute_code_jaccard(p_proc_codes, base_proc_codes)
            if jaccard < 0.85:
                score = 72 if jaccard < 0.5 else 48
                action = _playbook_action("code_scope", "", "")
                findings.append(
                    VariationFinding(
                        topic_id=topic_id,
                        topic_name=topic_name,
                        payer=rec["payer"],
                        baseline_payer=baseline_payer,
                        dimension="code_scope",
                        payer_value=", ".join(sorted(p_proc_codes)) or "none",
                        baseline_value=", ".join(sorted(base_proc_codes)) or "none",
                        severity=_severity_label(score),
                        severity_score=score,
                        audit_hypothesis=(
                            f"[{action}] Procedure code set overlap with Medicare is {jaccard:.0%}. "
                            "Review lead: unaligned CPT/HCPCS code lists may create coverage-edit blind spots."
                        ),
                        payer_citation=Citation(**rec["coverage_decision"]["citation"]),
                        baseline_citation=Citation(**baseline["coverage_decision"]["citation"]),
                    ).model_dump()
                )

    findings.sort(key=lambda x: (-x["severity_score"], x["topic_id"], x["payer"]))
    return findings


def export_findings_csv(findings: list[dict[str, Any]], out_csv: Path) -> Path:
    """Export variation findings with source citations to CSV for payment integrity auditors."""
    out_csv.parent.mkdir(parents=True, exist_ok=True)
    fieldnames = [
        "severity", "severity_score", "topic_name", "payer", "baseline_payer",
        "dimension", "payer_value", "baseline_value", "audit_hypothesis",
        "payer_source_page", "payer_source_section", "payer_quote_verified", "payer_exact_quote",
    ]
    with out_csv.open("w", newline="", encoding="utf-8") as fh:
        writer = csv.DictWriter(fh, fieldnames=fieldnames)
        writer.writeheader()
        for f in findings:
            cit = f["payer_citation"]
            writer.writerow({
                "severity": f["severity"],
                "severity_score": f["severity_score"],
                "topic_name": f["topic_name"],
                "payer": f["payer"].upper(),
                "baseline_payer": f["baseline_payer"].upper(),
                "dimension": f["dimension"],
                "payer_value": f["payer_value"],
                "baseline_value": f["baseline_value"],
                "audit_hypothesis": f["audit_hypothesis"],
                "payer_source_page": cit["page"],
                "payer_source_section": cit["section"],
                "payer_quote_verified": cit["verified"],
                "payer_exact_quote": cit["exact_quote"],
            })
    return out_csv
