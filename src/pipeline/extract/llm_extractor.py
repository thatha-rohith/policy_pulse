"""Pluggable extraction layer supporting Gemini API, local Ollama, and zero-cost heuristic fallback."""
from __future__ import annotations

import json
import os
import re
from typing import Any

import httpx

from pipeline.extract.code_extractor import PROPRIETARY_RE, extract_codes_from_pages
from pipeline.extract.schemas import Citation, CitedField, ExtractedPolicy


def _strip_json_fences(raw: str) -> str:
    cleaned = raw.strip()
    if cleaned.startswith("```"):
        cleaned = re.sub(r"^```(?:json)?\s*", "", cleaned)
        cleaned = re.sub(r"\s*```$", "", cleaned)
    return cleaned.strip()


def _find_section_and_sentence(
    pages: list[dict[str, Any]],
    heading_keywords: list[str],
    body_keywords: list[str],
) -> tuple[int, str, str]:
    """Locate the most relevant (page, section_heading, exact_sentence) for a field."""
    for p in pages:
        for sec in p.get("sections", []):
            if any(k in sec["heading"].lower() for k in heading_keywords):
                for line in sec["text"].splitlines():
                    clean = line.strip()
                    if clean and clean.lower() != sec["heading"].lower():
                        if not PROPRIETARY_RE.search(clean):
                            return p["page"], sec["heading"], clean
    for p in pages:
        for sec in p.get("sections", []):
            for line in sec["text"].splitlines():
                clean = line.strip()
                if any(k in clean.lower() for k in body_keywords) and not PROPRIETARY_RE.search(clean):
                    return p["page"], sec["heading"], clean
    first_page = pages[0]
    first_sec = first_page["sections"][0] if first_page.get("sections") else {"heading": "General", "text": first_page["text"]}
    first_line = next((l.strip() for l in first_sec["text"].splitlines() if l.strip()), "Not stated in policy.")
    return first_page["page"], first_sec["heading"], first_line


def _heuristic_extract(policy_version: dict[str, Any]) -> ExtractedPolicy:
    """Deterministic zero-cost extractor for offline/reproducible execution and unit tests."""
    pages = policy_version["pages"]
    proc_codes, diag_codes, mod_codes, prop_redacted = extract_codes_from_pages(pages)

    p_cov, s_cov, q_cov = _find_section_and_sentence(
        pages, ["coverage decision", "coverage criteria"], ["covered", "medically necessary", "not covered"]
    )
    q_cov_low = q_cov.lower()
    if "not covered" in q_cov_low or "investigational" in q_cov_low:
        cov_val = "not_covered"
    elif "conditional" in q_cov_low or "medically necessary when" in q_cov_low or "criteria" in q_cov_low:
        cov_val = "conditional"
    else:
        cov_val = "covered"

    p_pa, s_pa, q_pa = _find_section_and_sentence(
        pages, ["prior authorization"], ["prior authorization", "preauthorization", "pre-authorization"]
    )
    q_pa_low = q_pa.lower()
    if any(neg in q_pa_low for neg in ("not required", "no prior authorization", "does not require")):
        pa_val = "not_required"
    elif "required" in q_pa_low or "mandatory" in q_pa_low or "must obtain" in q_pa_low:
        pa_val = "required"
    else:
        pa_val = "not_specified"

    p_lim, s_lim, q_lim = _find_section_and_sentence(
        pages, ["frequency", "limits"], ["limit", "per year", "lifetime", "maximum", "once per", "no frequency"]
    )
    lim_val = _summarize_limit(q_lim)

    p_crit, s_crit, q_crit = _find_section_and_sentence(
        pages, ["clinical criteria", "coverage criteria"], ["bmi", "ahi", "conservative", "months", "documentation"]
    )
    crit_val = q_crit[:160].strip()

    p_mod, s_mod, q_mod = _find_section_and_sentence(
        pages, ["modifier", "bundling"], ["modifier 25", "modifier 59", "separately identifiable", "bundled", "no specific modifier"]
    )
    mod_val = _summarize_modifier(q_mod)

    return ExtractedPolicy(
        payer=policy_version["payer"],
        policy_id=policy_version["policy_id"],
        policy_title=policy_version["policy_title"],
        topic_id=policy_version["topic_id"],
        version_hash=policy_version["version_hash"],
        effective_date=policy_version["effective_date"],
        source_url=policy_version["source_url"],
        extraction_method="heuristic",
        model_name="deterministic-rule-v1",
        procedure_codes=proc_codes,
        diagnosis_codes=diag_codes,
        modifier_codes=mod_codes,
        coverage_decision=CitedField(
            value=cov_val, confidence=0.92,
            citation=Citation(page=p_cov, section=s_cov, exact_quote=q_cov),
        ),
        prior_authorization=CitedField(
            value=pa_val, confidence=0.94,
            citation=Citation(page=p_pa, section=s_pa, exact_quote=q_pa),
        ),
        frequency_limits=CitedField(
            value=lim_val, confidence=0.88,
            citation=Citation(page=p_lim, section=s_lim, exact_quote=q_lim),
        ),
        clinical_criteria=CitedField(
            value=crit_val, confidence=0.89,
            citation=Citation(page=p_crit, section=s_crit, exact_quote=q_crit),
        ),
        modifier_rules=CitedField(
            value=mod_val, confidence=0.90,
            citation=Citation(page=p_mod, section=s_mod, exact_quote=q_mod),
        ),
        proprietary_criteria_redacted=prop_redacted,
    )


def _summarize_limit(quote: str) -> str:
    m = re.search(r"((?:one|once|1|2|3|4|up to \d+)[^.;]*(?:lifetime|year|12 months|rolling|day|session)[^.;]*)", quote, re.I)
    if m:
        return m.group(1).strip()
    if "no frequency" in quote.lower() or "no annual limit" in quote.lower():
        return "no_stated_limit"
    return quote[:120].strip()


def _summarize_modifier(quote: str) -> str:
    low = quote.lower()
    if "50%" in low or "reduced by 50" in low:
        return "modifier_25_50pct_reduction_with_procedure"
    if "separate" in low and "documentation" in low and "25" in low:
        return "modifier_25_requires_separate_documentation"
    if "59" in low or "xe" in low:
        return "modifier_59_or_x_required_for_distinct_service"
    if "no specific modifier" in low or "standard ncci" in low:
        return "standard_ncci_edits_only"
    return quote[:140].strip()


def _build_llm_prompt(policy_version: dict[str, Any]) -> str:
    tagged_pages = [f"=== PAGE {p['page']} ===\n{p['text']}" for p in policy_version["pages"]]
    doc_text = "\n\n".join(tagged_pages)
    return (
        "Extract structured coverage and payment policy fields as strict JSON. "
        "NEVER reproduce proprietary AMA CPT descriptions or InterQual/MCG criteria. "
        "Every field MUST include an exact verbatim quote from the source text and its exact 1-based page number.\n"
        "Return JSON with keys: coverage_decision, prior_authorization, frequency_limits, "
        "clinical_criteria, modifier_rules. Each key maps to {value, confidence, citation: {page, section, exact_quote}}.\n"
        f"POLICY METADATA: payer={policy_version['payer']}, id={policy_version['policy_id']}\n"
        f"DOCUMENT:\n{doc_text}"
    )


def extract_policy_record(
    policy_version: dict[str, Any],
    provider: str = "heuristic",
    model_name: str | None = None,
) -> ExtractedPolicy:
    """Extract a structured ExtractedPolicy using 'heuristic', 'gemini', or 'ollama'."""
    if provider == "heuristic":
        return _heuristic_extract(policy_version)

    proc_codes, diag_codes, mod_codes, prop_redacted = extract_codes_from_pages(policy_version["pages"])
    prompt = _build_llm_prompt(policy_version)

    if provider == "gemini":
        api_key = os.environ.get("GEMINI_API_KEY")
        if not api_key:
            raise EnvironmentError("GEMINI_API_KEY is required when using --provider gemini")
        model = model_name or "gemini-2.5-flash"
        url = f"https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent?key={api_key}"
        payload = {
            "contents": [{"parts": [{"text": prompt}]}],
            "generationConfig": {"responseMimeType": "application/json", "temperature": 0.0},
        }
        resp = httpx.post(url, json=payload, timeout=60.0)
        resp.raise_for_status()
        raw_json = resp.json()["candidates"][0]["content"]["parts"][0]["text"]
        parsed = json.loads(_strip_json_fences(raw_json))
    elif provider == "ollama":
        model = model_name or "qwen2.5:14b"
        base_url = os.environ.get("OLLAMA_HOST", "http://localhost:11434")
        resp = httpx.post(
            f"{base_url}/api/generate",
            json={"model": model, "prompt": prompt, "format": "json", "stream": False},
            timeout=120.0,
        )
        resp.raise_for_status()
        parsed = json.loads(_strip_json_fences(resp.json()["response"]))
    else:
        raise ValueError(f"Unsupported provider: {provider}")

    return ExtractedPolicy(
        payer=policy_version["payer"],
        policy_id=policy_version["policy_id"],
        policy_title=policy_version["policy_title"],
        topic_id=policy_version["topic_id"],
        version_hash=policy_version["version_hash"],
        effective_date=policy_version["effective_date"],
        source_url=policy_version["source_url"],
        extraction_method=provider,
        model_name=model,
        procedure_codes=proc_codes,
        diagnosis_codes=diag_codes,
        modifier_codes=mod_codes,
        coverage_decision=CitedField(**parsed["coverage_decision"]),
        prior_authorization=CitedField(**parsed["prior_authorization"]),
        frequency_limits=CitedField(**parsed["frequency_limits"]),
        clinical_criteria=CitedField(**parsed["clinical_criteria"]),
        modifier_rules=CitedField(**parsed["modifier_rules"]),
        proprietary_criteria_redacted=prop_redacted,
    )
