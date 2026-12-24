"""Policy-to-Code-to-NCCI Interactive Knowledge Graph Builder.

Constructs a structured entity graph connecting Payers -> Policies -> Clinical Topics ->
CPT/HCPCS Codes -> CMS NCCI Bundling Pairs so executives and auditors can visually trace
cross-payer coverage lineage and regulatory risk hubs.
"""
from __future__ import annotations

from typing import Any

from pipeline.compare.ncci_engine import NCCI_PTP_EDITS


def build_policy_knowledge_graph(
    extracted_records: list[dict[str, Any]],
    findings: list[dict[str, Any]],
) -> dict[str, Any]:
    """Build layered graph nodes and edges for interactive SVG visualization."""
    nodes: dict[str, dict[str, Any]] = {}
    edges: list[dict[str, Any]] = []

    high_pairs = {(f["payer"], f["topic_id"]) for f in findings if f["severity"] == "HIGH"}

    for rec in extracted_records:
        payer_id = f"payer:{rec['payer']}"
        topic_id = f"topic:{rec['topic_id']}"
        policy_id = f"policy:{rec['payer']}:{rec['policy_id']}"

        if payer_id not in nodes:
            nodes[payer_id] = {
                "id": payer_id,
                "label": "CMS Medicare" if rec["payer"] == "medicare" else rec["payer"].upper(),
                "type": "payer",
                "is_baseline": rec["payer"] == "medicare",
            }
        if topic_id not in nodes:
            nodes[topic_id] = {
                "id": topic_id,
                "label": rec["topic_id"].replace("_", " ").title(),
                "type": "topic",
            }
        nodes[policy_id] = {
            "id": policy_id,
            "label": rec["policy_id"],
            "title": rec["policy_title"],
            "payer": rec["payer"],
            "topic_id": rec["topic_id"],
            "pa": rec["prior_authorization"]["value"],
            "coverage": rec["coverage_decision"]["value"],
            "type": "policy",
            "has_high_risk": (rec["payer"], rec["topic_id"]) in high_pairs,
        }

        edges.append({
            "source": payer_id,
            "target": policy_id,
            "relation": "PUBLISHES",
            "risk": "HIGH" if (rec["payer"], rec["topic_id"]) in high_pairs else "NORMAL",
        })
        edges.append({
            "source": policy_id,
            "target": topic_id,
            "relation": "GOVERNS",
            "risk": "HIGH" if (rec["payer"], rec["topic_id"]) in high_pairs else "NORMAL",
        })

        for c in rec.get("procedure_codes", [])[:4]:
            code_id = f"cpt:{c['code']}"
            if code_id not in nodes:
                nodes[code_id] = {
                    "id": code_id,
                    "label": c["code"],
                    "type": "cpt",
                    "topic_id": rec["topic_id"],
                }
            edges.append({
                "source": topic_id,
                "target": code_id,
                "relation": "ANCHORS_CODE",
                "risk": "NORMAL",
            })

    # Add NCCI PTP conflict links between CPT nodes present in graph
    for pair in NCCI_PTP_EDITS:
        c1 = f"cpt:{pair['column1']}"
        c2 = f"cpt:{pair['column2']}"
        if c1 in nodes and c2 in nodes:
            edges.append({
                "source": c1,
                "target": c2,
                "relation": f"NCCI_PTP_IND_{pair['modifier_indicator']}",
                "risk": "HIGH" if pair["modifier_indicator"] == "0" else "MEDIUM",
            })

    # Deduplicate edges
    seen: set[tuple[str, str, str]] = set()
    unique_edges: list[dict[str, Any]] = []
    for e in edges:
        k = (e["source"], e["target"], e["relation"])
        if k not in seen:
            seen.add(k)
            unique_edges.append(e)

    return {
        "node_count": len(nodes),
        "edge_count": len(unique_edges),
        "nodes": list(nodes.values()),
        "edges": unique_edges,
    }
