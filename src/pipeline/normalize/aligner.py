"""Normalize policies across payers using Medicare NCD/LCD baselines and code overlap."""
from __future__ import annotations

from pathlib import Path
from typing import Any

import yaml


def load_topics_config(topics_path: Path) -> dict[str, Any]:
    return yaml.safe_load(topics_path.read_text(encoding="utf-8"))["topics"]


def compute_code_jaccard(codes_a: list[str], codes_b: list[str]) -> float:
    set_a, set_b = set(codes_a), set(codes_b)
    if not set_a and not set_b:
        return 1.0
    if not set_a or not set_b:
        return 0.0
    return round(len(set_a & set_b) / len(set_a | set_b), 3)


def align_policy_to_topic(
    record: dict[str, Any],
    topics_cfg: dict[str, Any],
) -> str:
    """Verify or infer canonical topic_id via code Jaccard overlap + title keyword match."""
    if record.get("topic_id") in topics_cfg:
        return record["topic_id"]

    rec_codes = [c["code"] for c in record.get("procedure_codes", [])]
    title_low = record.get("policy_title", "").lower()

    best_topic = "uncategorized"
    best_score = 0.0
    for topic_id, tcfg in topics_cfg.items():
        code_score = compute_code_jaccard(rec_codes, tcfg.get("anchor_codes", []))
        kw_hits = sum(1 for kw in tcfg.get("keywords", []) if kw.lower() in title_low)
        kw_score = kw_hits / max(1, len(tcfg.get("keywords", [])))
        combined = 0.65 * code_score + 0.35 * kw_score
        if combined > best_score:
            best_score = combined
            best_topic = topic_id
    return best_topic
