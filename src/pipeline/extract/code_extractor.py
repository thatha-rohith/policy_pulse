"""Deterministic extractor for CPT, HCPCS, ICD-10, and Modifier code numbers.

Compliance note: Extracts code numbers only; never reproduces licensed AMA CPT
descriptions or proprietary InterQual/MCG criteria.
"""
from __future__ import annotations

import re
from typing import Any

from pipeline.extract.schemas import CodeReference


CPT_RE = re.compile(r"\b(\d{5})\b")
HCPCS_RE = re.compile(r"\b([A-V]\d{4})\b")
ICD10_RE = re.compile(r"\b([A-TV-Z]\d{2}(?:\.[0-9A-Z]{1,4})?)\b")
MODIFIER_RE = re.compile(r"\bModifier\s+(25|59|XE|XS|XP|XU|24|57|26|TC)\b", re.IGNORECASE)

PROPRIETARY_RE = re.compile(r"\b(InterQual|MCG\s+Care\s+Guidelines|Milliman\s+Care\s+Guidelines)\b", re.IGNORECASE)

# Exclude years or ZIP-like numbers that look like 5-digit CPT codes
NON_CPT_CONTEXT_RE = re.compile(r"(?:effective|revised|version|zip|copyright|page)\s*[:#]?\s*$", re.IGNORECASE)


def extract_codes_from_pages(
    pages: list[dict[str, Any]],
) -> tuple[list[CodeReference], list[CodeReference], list[CodeReference], bool]:
    """Return (procedure_codes, diagnosis_codes, modifier_codes, proprietary_redacted)."""
    proc_seen: set[str] = set()
    diag_seen: set[str] = set()
    mod_seen: set[str] = set()

    procedure_codes: list[CodeReference] = []
    diagnosis_codes: list[CodeReference] = []
    modifier_codes: list[CodeReference] = []
    proprietary_detected = False

    for page_obj in pages:
        page_num = page_obj["page"]
        for sec in page_obj.get("sections", []):
            heading = sec["heading"]
            text = sec["text"]
            if PROPRIETARY_RE.search(text):
                proprietary_detected = True

            # Procedure codes: CPT (5 digits) and HCPCS Level II
            for m in CPT_RE.finditer(text):
                code = m.group(1)
                prefix = text[max(0, m.start() - 25):m.start()]
                if NON_CPT_CONTEXT_RE.search(prefix):
                    continue
                if code.startswith(("19", "20")) and int(code) < 21000 and "code" not in heading.lower():
                    continue
                if code not in proc_seen:
                    proc_seen.add(code)
                    procedure_codes.append(
                        CodeReference(code=code, code_system="CPT", page=page_num, section=heading)
                    )

            for m in HCPCS_RE.finditer(text):
                code = m.group(1)
                # Avoid misclassifying ICD-10 codes without dots if inside Diagnosis section
                if "diagnosis" in heading.lower() or "icd" in heading.lower():
                    continue
                if code not in proc_seen:
                    proc_seen.add(code)
                    procedure_codes.append(
                        CodeReference(code=code, code_system="HCPCS", page=page_num, section=heading)
                    )

            # Diagnosis codes: ICD-10-CM (require dot or diagnosis section context)
            for m in ICD10_RE.finditer(text):
                code = m.group(1)
                if "." not in code and "diagnosis" not in heading.lower() and "icd" not in heading.lower():
                    continue
                if code in proc_seen:
                    continue
                if code not in diag_seen:
                    diag_seen.add(code)
                    diagnosis_codes.append(
                        CodeReference(code=code, code_system="ICD10", page=page_num, section=heading)
                    )

            # Modifier codes
            for m in MODIFIER_RE.finditer(text):
                code = m.group(1).upper()
                if code not in mod_seen:
                    mod_seen.add(code)
                    modifier_codes.append(
                        CodeReference(code=code, code_system="MODIFIER", page=page_num, section=heading)
                    )

    return procedure_codes, diagnosis_codes, modifier_codes, proprietary_detected
