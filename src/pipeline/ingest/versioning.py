"""Content-addressed versioning and field-level policy diffing."""
from __future__ import annotations

import hashlib
from typing import Any


def compute_content_hash(pages: list[dict[str, Any]]) -> str:
    """Compute a deterministic SHA-256 hash over normalized page text."""
    canonical = "\n---PAGE---\n".join(
        " ".join(p["text"].split()) for p in sorted(pages, key=lambda x: x["page"])
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def compute_policy_diff(old_record: dict[str, Any], new_record: dict[str, Any]) -> list[dict[str, Any]]:
    """Compute structured field-level changes between two versions of the same policy."""
    changes: list[dict[str, Any]] = []
    tracked_cited_fields = [
        "coverage_decision",
        "prior_authorization",
        "frequency_limits",
        "clinical_criteria",
        "modifier_rules",
    ]
    for field in tracked_cited_fields:
        old_val = old_record[field]["value"]
        new_val = new_record[field]["value"]
        if old_val != new_val:
            changes.append({
                "field": field,
                "old_value": old_val,
                "new_value": new_val,
                "new_citation": new_record[field]["citation"],
            })

    for code_field in ("procedure_codes", "diagnosis_codes", "modifier_codes"):
        old_codes = sorted({c["code"] for c in old_record.get(code_field, [])})
        new_codes = sorted({c["code"] for c in new_record.get(code_field, [])})
        added = sorted(set(new_codes) - set(old_codes))
        removed = sorted(set(old_codes) - set(new_codes))
        if added or removed:
            changes.append({
                "field": code_field,
                "added": added,
                "removed": removed,
            })

    return changes
