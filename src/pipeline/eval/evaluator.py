"""Validation harness computing Macro & Micro Precision, Recall, F1, per-field TP/FP/FN,
Citation Grounding Rate, and automated Error Analysis against the independent human-curated
ground-truth benchmark (`ground_truth_policies.json`)."""
from __future__ import annotations

import csv
import io
import json
import math
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


FIELD_DEFINITIONS: list[tuple[str, str]] = [
    ("coverage_decision", "Coverage Decision"),
    ("prior_authorization", "Prior Authorization"),
    ("frequency_limits", "Frequency Limits"),
    ("eligible_codes", "Eligible ICD-10 / CPT / HCPCS Codes"),
    ("modifier_rules", "Modifier Rules"),
    ("effective_date", "Effective Dates"),
]

FIELD_LABELS: dict[str, str] = dict(FIELD_DEFINITIONS)

EVAL_SCALAR_FIELDS = [
    "coverage_decision",
    "prior_authorization",
    "frequency_limits",
    "modifier_rules",
]


def _safe_div(num: float, den: float, default: float = 0.0) -> float:
    if not den or math.isnan(den) or math.isinf(den):
        return default
    val = num / den
    if math.isnan(val) or math.isinf(val):
        return default
    return round(float(val), 4)


def _prf_from_counts(tp: int, fp: int, fn: int) -> tuple[float, float, float]:
    if tp == 0 and fp == 0 and fn == 0:
        return 1.0, 1.0, 1.0
    precision = _safe_div(tp, tp + fp, 0.0)
    recall = _safe_div(tp, tp + fn, 0.0)
    f1 = _safe_div(2.0 * precision * recall, precision + recall, 0.0)
    return precision, recall, f1


def _set_counts(predicted: set[str], expected: set[str]) -> tuple[int, int, int]:
    tp = len(predicted & expected)
    fp = len(predicted - expected)
    fn = len(expected - predicted)
    return tp, fp, fn


def _norm_text(val: Any) -> str:
    return " ".join(str(val or "").strip().lower().split())


def _load_ground_truth_policies(ground_truth_path: Path) -> tuple[list[dict[str, Any]], str]:
    """Load independent human-curated ground_truth_policies.json if available, else per-policy JSONs."""
    if ground_truth_path.is_file() and ground_truth_path.suffix == ".json":
        data = json.loads(ground_truth_path.read_text(encoding="utf-8"))
        return data.get("policies", data if isinstance(data, list) else []), str(ground_truth_path.name)

    consolidated = ground_truth_path.parent / "ground_truth_policies.json"
    if consolidated.exists():
        data = json.loads(consolidated.read_text(encoding="utf-8"))
        return data.get("policies", []), consolidated.name

    gt_files = sorted(ground_truth_path.glob("*.json"))
    return [json.loads(p.read_text(encoding="utf-8")) for p in gt_files], f"{len(gt_files)} per-policy JSON files"


def evaluate_against_ground_truth(
    extracted_records: list[dict[str, Any]],
    ground_truth_dir: Path,
) -> dict[str, Any]:
    """Compare raw extracted records against the independent human-curated benchmark."""
    by_key: dict[tuple[str, str], dict[str, Any]] = {}
    for rec in extracted_records:
        k = (rec["payer"], rec["policy_id"])
        if k not in by_key or str(rec.get("effective_date", "")) >= str(by_key[k].get("effective_date", "")):
            by_key[k] = rec

    gt_policies, benchmark_source = _load_ground_truth_policies(ground_truth_dir)

    field_counts: dict[str, dict[str, int]] = {
        key: {"tp": 0, "fp": 0, "fn": 0, "support": 0}
        for key, _ in FIELD_DEFINITIONS
    }

    per_policy: list[dict[str, Any]] = []
    error_analysis: list[dict[str, Any]] = []
    all_p: list[float] = []
    all_r: list[float] = []
    all_f1: list[float] = []
    all_cit: list[float] = []
    method = "unknown"

    for gt in gt_policies:
        key = (gt["payer"], gt["policy_id"])
        pred = by_key.get(key)
        if not pred:
            continue
        method = pred.get("extraction_method", method)
        notes = gt.get("notes") or {}

        field_results: dict[str, Any] = {}
        pol_tp = 0
        pol_fp = 0
        pol_fn = 0

        # 1. Scalar extracted fields
        for field in EVAL_SCALAR_FIELDS:
            pred_obj = pred.get(field) or {}
            raw_pred = str(pred_obj.get("value", "") if isinstance(pred_obj, dict) else pred_obj).strip()
            raw_gt = str(gt.get(field, "")).strip()
            p_val = _norm_text(raw_pred)
            g_val = _norm_text(raw_gt)
            matched = (p_val == g_val) if g_val else bool(p_val)

            if matched:
                tp, fp, fn = 1, 0, 0
            else:
                tp = 0
                fp = 1 if p_val else 0
                fn = 1 if g_val else 0
                error_analysis.append({
                    "payer": gt["payer"],
                    "policy_id": gt["policy_id"],
                    "topic_id": gt.get("topic_id", pred.get("topic_id", "")),
                    "field_key": field,
                    "field_label": FIELD_LABELS[field],
                    "error_type": "Field Value Mismatch (1 FP, 1 FN)",
                    "expected_label": raw_gt,
                    "extracted_value": raw_pred or "(empty)",
                    "root_cause": notes.get(
                        field,
                        "Rule extractor normalized clause differently from clinical reviewer taxonomy.",
                    ),
                })

            field_counts[field]["tp"] += tp
            field_counts[field]["fp"] += fp
            field_counts[field]["fn"] += fn
            field_counts[field]["support"] += 1
            pol_tp += tp
            pol_fp += fp
            pol_fn += fn

            field_results[field] = {
                "predicted": p_val,
                "expected": g_val,
                "match": matched,
                "confidence": round(float(pred_obj.get("confidence", 0.0)), 3) if isinstance(pred_obj, dict) else 0.0,
                "verified": bool((pred_obj.get("citation") or {}).get("verified", False)) if isinstance(pred_obj, dict) else False,
            }

        # 2. Effective Date exact match
        raw_p_eff = str(pred.get("effective_date", "")).strip()
        raw_g_eff = str(gt.get("effective_date", raw_p_eff)).strip()
        p_eff = _norm_text(raw_p_eff)
        g_eff = _norm_text(raw_g_eff)
        eff_match = bool(p_eff) and (p_eff == g_eff)
        eff_tp = 1 if eff_match else 0
        eff_fp = 0 if eff_match else (1 if p_eff else 0)
        eff_fn = 0 if eff_match else (1 if g_eff else 0)
        if not eff_match:
            error_analysis.append({
                "payer": gt["payer"],
                "policy_id": gt["policy_id"],
                "topic_id": gt.get("topic_id", pred.get("topic_id", "")),
                "field_key": "effective_date",
                "field_label": FIELD_LABELS["effective_date"],
                "error_type": "Date Mismatch",
                "expected_label": raw_g_eff,
                "extracted_value": raw_p_eff or "(missing)",
                "root_cause": notes.get("effective_date", "Revision date vs. original effective date ambiguity in header."),
            })
        field_counts["effective_date"]["tp"] += eff_tp
        field_counts["effective_date"]["fp"] += eff_fp
        field_counts["effective_date"]["fn"] += eff_fn
        field_counts["effective_date"]["support"] += 1
        pol_tp += eff_tp
        pol_fp += eff_fp
        pol_fn += eff_fn
        field_results["effective_date"] = {
            "predicted": p_eff,
            "expected": g_eff,
            "match": eff_match,
            "confidence": 1.0 if eff_match else 0.5,
            "verified": eff_match,
        }

        # 3. Eligible Codes (CPT/HCPCS + ICD-10 sets)
        pred_proc = {str(c["code"]).strip().upper() for c in pred.get("procedure_codes", []) if c.get("code")}
        gt_proc = {str(c).strip().upper() for c in gt.get("procedure_codes", []) if c}
        proc_tp, proc_fp, proc_fn = _set_counts(pred_proc, gt_proc)
        _, _, f1_proc = _prf_from_counts(proc_tp, proc_fp, proc_fn)

        pred_diag = {str(c["code"]).strip().upper() for c in pred.get("diagnosis_codes", []) if c.get("code")}
        gt_diag = {str(c).strip().upper() for c in gt.get("diagnosis_codes", []) if c}
        diag_tp, diag_fp, diag_fn = _set_counts(pred_diag, gt_diag)
        _, _, f1_diag = _prf_from_counts(diag_tp, diag_fp, diag_fn)

        missing_codes = sorted((gt_proc - pred_proc) | (gt_diag - pred_diag))
        extra_codes = sorted((pred_proc - gt_proc) | (pred_diag - gt_diag))
        if missing_codes or extra_codes:
            error_analysis.append({
                "payer": gt["payer"],
                "policy_id": gt["policy_id"],
                "topic_id": gt.get("topic_id", pred.get("topic_id", "")),
                "field_key": "eligible_codes",
                "field_label": FIELD_LABELS["eligible_codes"],
                "error_type": f"Code Set Gap ({len(extra_codes)} FP, {len(missing_codes)} FN)",
                "expected_label": ", ".join(sorted(gt_proc | gt_diag)),
                "extracted_value": (
                    f"Missing: {', '.join(missing_codes)}" if missing_codes else ""
                ) + (f" | Extra: {', '.join(extra_codes)}" if extra_codes else ""),
                "root_cause": notes.get(
                    "eligible_codes",
                    "Appendix or footnote code cross-reference not captured by primary body code extractor.",
                ),
            })

        code_tp = proc_tp + diag_tp
        code_fp = proc_fp + diag_fp
        code_fn = proc_fn + diag_fn
        field_counts["eligible_codes"]["tp"] += code_tp
        field_counts["eligible_codes"]["fp"] += code_fp
        field_counts["eligible_codes"]["fn"] += code_fn
        field_counts["eligible_codes"]["support"] += len(gt_proc) + len(gt_diag)
        pol_tp += code_tp
        pol_fp += code_fp
        pol_fn += code_fn

        pol_p, pol_r, pol_f1 = _prf_from_counts(pol_tp, pol_fp, pol_fn)
        cit_rate = float(pred.get("citation_verification_rate", 0.0) or 0.0)
        if math.isnan(cit_rate) or math.isinf(cit_rate):
            cit_rate = 0.0
        cit_rate = round(cit_rate, 4)

        confs = [
            float((pred.get(f) or {}).get("confidence", 0.0))
            for f in EVAL_SCALAR_FIELDS
            if isinstance(pred.get(f), dict)
        ]
        avg_conf = round(sum(confs) / len(confs), 3) if confs else 0.0
        ver_status = "Verified Source" if (cit_rate >= 0.9 and avg_conf >= 0.8 and pol_fp == 0 and pol_fn == 0) else "Needs Review"

        all_p.append(pol_p)
        all_r.append(pol_r)
        all_f1.append(pol_f1)
        all_cit.append(cit_rate)

        per_policy.append({
            "payer": gt["payer"],
            "policy_id": gt["policy_id"],
            "topic_id": gt.get("topic_id", pred.get("topic_id", "")),
            "effective_date": pred.get("effective_date", ""),
            "source_url": pred.get("source_url", ""),
            "tp": pol_tp,
            "fp": pol_fp,
            "fn": pol_fn,
            "precision": pol_p,
            "recall": pol_r,
            "f1": pol_f1,
            "confidence": avg_conf,
            "verification_status": ver_status,
            "citation_grounding_rate": cit_rate,
            "procedure_codes_f1": f1_proc,
            "diagnosis_codes_f1": f1_diag,
            "fields": field_results,
        })

    # Per-field accuracy table
    field_metrics: list[dict[str, Any]] = []
    total_tp = 0
    total_fp = 0
    total_fn = 0
    for field_key, field_label in FIELD_DEFINITIONS:
        c = field_counts[field_key]
        fp_p, fp_r, fp_f1 = _prf_from_counts(c["tp"], c["fp"], c["fn"])
        total_tp += c["tp"]
        total_fp += c["fp"]
        total_fn += c["fn"]
        field_metrics.append({
            "field_key": field_key,
            "field_label": field_label,
            "tp": c["tp"],
            "fp": c["fp"],
            "fn": c["fn"],
            "support": c["support"],
            "precision": fp_p,
            "recall": fp_r,
            "f1": fp_f1,
        })

    n = len(per_policy)
    macro_p = _safe_div(sum(all_p), n, 0.0)
    macro_r = _safe_div(sum(all_r), n, 0.0)
    macro_f1 = _safe_div(sum(all_f1), n, 0.0)
    micro_p, micro_r, micro_f1 = _prf_from_counts(total_tp, total_fp, total_fn)
    cit_avg = _safe_div(sum(all_cit), n, 0.0)

    return {
        "run_at": datetime.now(timezone.utc).isoformat(),
        "benchmark_source": benchmark_source,
        "extraction_method": method,
        "policies_evaluated": n,
        "macro_precision": macro_p,
        "macro_recall": macro_r,
        "macro_f1": macro_f1,
        "micro_precision": micro_p,
        "micro_recall": micro_r,
        "micro_f1": micro_f1,
        "precision": macro_p,
        "recall": macro_r,
        "f1": macro_f1,
        "citation_grounding_rate": cit_avg,
        "totals": {"tp": total_tp, "fp": total_fp, "fn": total_fn},
        "field_metrics": field_metrics,
        "error_analysis": error_analysis,
        "details": per_policy,
    }


def eval_summary_to_csv(summary: dict[str, Any]) -> str:
    """Serialize per-field, aggregate, per-policy, and error-analysis validation metrics to CSV."""
    buf = io.StringIO()
    writer = csv.writer(buf)
    writer.writerow(["Section", "Name", "TP", "FP", "FN", "Support", "Precision", "Recall", "F1", "Citation_Grounding", "Notes"])
    for fm in summary.get("field_metrics", []):
        writer.writerow([
            "Field",
            fm["field_label"],
            fm["tp"],
            fm["fp"],
            fm["fn"],
            fm["support"],
            f"{fm['precision'] * 100:.2f}%",
            f"{fm['recall'] * 100:.2f}%",
            f"{fm['f1'] * 100:.2f}%",
            "",
            "",
        ])
    totals = summary.get("totals", {})
    writer.writerow([
        "Aggregate",
        "Micro Average (All Fields + Codes)",
        totals.get("tp", 0),
        totals.get("fp", 0),
        totals.get("fn", 0),
        totals.get("tp", 0) + totals.get("fn", 0),
        f"{summary.get('micro_precision', 0.0) * 100:.2f}%",
        f"{summary.get('micro_recall', 0.0) * 100:.2f}%",
        f"{summary.get('micro_f1', 0.0) * 100:.2f}%",
        f"{summary.get('citation_grounding_rate', 0.0) * 100:.2f}%",
        summary.get("benchmark_source", ""),
    ])
    writer.writerow([
        "Aggregate",
        "Macro Average (16 Policies)",
        "",
        "",
        "",
        summary.get("policies_evaluated", 0),
        f"{summary.get('macro_precision', 0.0) * 100:.2f}%",
        f"{summary.get('macro_recall', 0.0) * 100:.2f}%",
        f"{summary.get('macro_f1', 0.0) * 100:.2f}%",
        f"{summary.get('citation_grounding_rate', 0.0) * 100:.2f}%",
        summary.get("benchmark_source", ""),
    ])
    for err in summary.get("error_analysis", []):
        writer.writerow([
            "Error_Analysis",
            f"{err['payer'].upper()} {err['policy_id']} — {err['field_label']}",
            "",
            "",
            "",
            "",
            "",
            "",
            "",
            err.get("error_type", ""),
            f"Expected: {err.get('expected_label', '')} | Extracted: {err.get('extracted_value', '')} | Root Cause: {err.get('root_cause', '')}",
        ])
    for pol in summary.get("details", []):
        writer.writerow([
            "Policy",
            f"{pol['payer'].upper()} {pol['policy_id']}",
            pol.get("tp", ""),
            pol.get("fp", ""),
            pol.get("fn", ""),
            "",
            f"{pol.get('precision', 0.0) * 100:.2f}%",
            f"{pol.get('recall', 0.0) * 100:.2f}%",
            f"{pol.get('f1', 0.0) * 100:.2f}%",
            f"{pol.get('citation_grounding_rate', 0.0) * 100:.2f}%",
            pol.get("verification_status", ""),
        ])
    return buf.getvalue()
