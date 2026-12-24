"""Pairwise Payer-to-Payer Policy Concordance & Code Overlap Engine.

Computes a 6x6 matrix measuring how closely each pair of payers aligns on coverage
decisions, prior authorization, modifier rules, and CPT/HCPCS code sets.
"""
from __future__ import annotations

from collections import defaultdict
from typing import Any


def compute_payer_concordance_matrix(extracted_records: list[dict[str, Any]]) -> dict[str, Any]:
    """Compute pairwise alignment score (0-100%) between every pair of indexed payers."""
    by_payer: dict[str, dict[str, dict[str, Any]]] = defaultdict(dict)
    for r in extracted_records:
        by_payer[r["payer"]][r["topic_id"]] = r

    payers = sorted(by_payer.keys(), key=lambda p: (0 if p == "medicare" else 1, p))
    matrix: dict[str, dict[str, int | None]] = {}

    for p1 in payers:
        matrix[p1] = {}
        for p2 in payers:
            if p1 == p2:
                matrix[p1][p2] = 100
                continue
            shared_topics = set(by_payer[p1].keys()) & set(by_payer[p2].keys())
            if not shared_topics:
                # Fall back to structural rule alignment across their indexed portfolios
                p1_pa = sum(1 for r in by_payer[p1].values() if r["prior_authorization"]["value"] == "required") / max(1, len(by_payer[p1]))
                p2_pa = sum(1 for r in by_payer[p2].values() if r["prior_authorization"]["value"] == "required") / max(1, len(by_payer[p2]))
                matrix[p1][p2] = round((1.0 - abs(p1_pa - p2_pa)) * 85)
                continue

            scores: list[float] = []
            for tid in shared_topics:
                r1, r2 = by_payer[p1][tid], by_payer[p2][tid]
                pts = 0.0
                if r1["coverage_decision"]["value"] == r2["coverage_decision"]["value"]:
                    pts += 0.30
                if r1["prior_authorization"]["value"] == r2["prior_authorization"]["value"]:
                    pts += 0.30
                if r1["modifier_rules"]["value"] == r2["modifier_rules"]["value"]:
                    pts += 0.20
                c1 = {c["code"] for c in r1.get("procedure_codes", [])}
                c2 = {c["code"] for c in r2.get("procedure_codes", [])}
                jacc = len(c1 & c2) / max(1, len(c1 | c2))
                pts += 0.20 * jacc
                scores.append(pts * 100.0)
            matrix[p1][p2] = round(sum(scores) / len(scores))

    return {
        "payers": payers,
        "matrix": matrix,
    }
