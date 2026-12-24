"""Programmatic hallucination guard verifying that every citation quote exists on its cited page."""
from __future__ import annotations

from difflib import SequenceMatcher
from typing import Any

from pipeline.extract.schemas import Citation, ExtractedPolicy


def _normalize(text: str) -> str:
    return " ".join(text.lower().split())


def verify_quote_on_page(quote: str, page_text: str, threshold: float = 0.85) -> tuple[bool, float]:
    """Check whether `quote` appears verbatim or near-verbatim in `page_text`."""
    norm_q = _normalize(quote)
    norm_p = _normalize(page_text)
    if not norm_q or not norm_p:
        return False, 0.0
    if norm_q in norm_p:
        return True, 1.0

    # Sliding window fallback for minor whitespace/OCR differences
    q_len = len(norm_q)
    best = 0.0
    step = max(1, q_len // 4)
    for start in range(0, max(1, len(norm_p) - q_len + 1), step):
        window = norm_p[start:start + q_len + 12]
        ratio = SequenceMatcher(None, norm_q, window).ratio()
        if ratio > best:
            best = ratio
            if best >= threshold:
                return True, round(best, 3)
    return best >= threshold, round(best, 3)


def verify_extracted_policy(
    policy: ExtractedPolicy,
    pages: list[dict[str, Any]],
    threshold: float = 0.85,
) -> tuple[ExtractedPolicy, float]:
    """Verify all CitedFields against source pages and return (updated_policy, verification_rate)."""
    page_map = {p["page"]: p["text"] for p in pages}
    cited_fields = [
        "coverage_decision",
        "prior_authorization",
        "frequency_limits",
        "clinical_criteria",
        "modifier_rules",
    ]
    verified_count = 0
    for field_name in cited_fields:
        cited_field = getattr(policy, field_name)
        cit: Citation = cited_field.citation
        page_text = page_map.get(cit.page, "")
        ok, score = verify_quote_on_page(cit.exact_quote, page_text, threshold=threshold)
        cit.verified = ok
        cit.match_score = score
        if ok:
            verified_count += 1
        else:
            # Penalize confidence when a quote cannot be grounded on the cited page
            cited_field.confidence = round(min(cited_field.confidence, 0.35), 2)

    rate = round(verified_count / len(cited_fields), 4)
    return policy, rate
