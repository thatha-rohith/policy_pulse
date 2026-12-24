"""IP & Licensing Compliance Firewall for AMA CPT descriptions and InterQual/MCG criteria."""
from __future__ import annotations

import re

PROPRIETARY_PATTERNS = [
    re.compile(r"\bInterQual\b", re.IGNORECASE),
    re.compile(r"\bMCG\s+Care\s+Guidelines\b", re.IGNORECASE),
    re.compile(r"\bMilliman\s+Care\s+Guidelines\b", re.IGNORECASE),
    re.compile(r"Current\s+Procedural\s+Terminology\s*\(CPT\)\s*is\s+copyright", re.IGNORECASE),
]


def detect_proprietary_content(text: str) -> list[str]:
    """Return list of proprietary vendor/copyright markers found in raw text."""
    hits: list[str] = []
    for pat in PROPRIETARY_PATTERNS:
        m = pat.search(text)
        if m:
            hits.append(m.group(0))
    return hits


def sanitize_proprietary_text(text: str) -> tuple[str, bool]:
    """Redact any proprietary InterQual/MCG sentence fragments so licensed criteria are never reproduced."""
    redacted = False
    out = text
    for pat in PROPRIETARY_PATTERNS:
        if pat.search(out):
            redacted = True
            out = pat.sub("[PROPRIETARY-CRITERIA-OMITTED]", out)
    return out, redacted
