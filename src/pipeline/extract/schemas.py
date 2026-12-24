"""Strict Pydantic schemas enforcing source traceability and IP compliance."""
from __future__ import annotations

from typing import Any, Literal
from pydantic import BaseModel, Field


class Citation(BaseModel):
    """Exact pointer to the source text supporting an extracted fact."""
    page: int = Field(..., ge=1, description="1-based page number in source document.")
    section: str = Field(..., min_length=1, description="Section heading where fact appears.")
    exact_quote: str = Field(..., min_length=5, description="Verbatim snippet from source text.")
    verified: bool = Field(default=False, description="True if programmatic quote verifier matched source.")
    match_score: float = Field(default=0.0, ge=0.0, le=1.0, description="Fuzzy match ratio against cited page.")


class CitedField(BaseModel):
    """Any extracted policy attribute bundled with confidence and mandatory citation."""
    value: Any
    confidence: float = Field(..., ge=0.0, le=1.0)
    citation: Citation


class CodeReference(BaseModel):
    """Code number only (no licensed AMA CPT descriptions)."""
    code: str
    code_system: Literal["CPT", "HCPCS", "ICD10", "MODIFIER"]
    page: int = Field(..., ge=1)
    section: str


class ExtractedPolicy(BaseModel):
    """Normalized structured record extracted from a single policy version."""
    payer: str
    policy_id: str
    policy_title: str
    topic_id: str
    version_hash: str
    effective_date: str
    source_url: str
    extraction_method: str
    model_name: str

    procedure_codes: list[CodeReference] = Field(default_factory=list)
    diagnosis_codes: list[CodeReference] = Field(default_factory=list)
    modifier_codes: list[CodeReference] = Field(default_factory=list)

    coverage_decision: CitedField
    prior_authorization: CitedField
    frequency_limits: CitedField
    clinical_criteria: CitedField
    modifier_rules: CitedField
    proprietary_criteria_redacted: bool = Field(
        default=False,
        description="True if proprietary InterQual/MCG references were detected and excluded."
    )


class VariationFinding(BaseModel):
    """Actionable difference between a commercial payer and Medicare or peer payers."""
    topic_id: str
    topic_name: str
    payer: str
    baseline_payer: str
    dimension: Literal[
        "coverage_decision",
        "prior_authorization",
        "frequency_limits",
        "clinical_criteria",
        "modifier_rules",
        "code_scope",
    ]
    payer_value: str
    baseline_value: str
    severity: Literal["HIGH", "MEDIUM", "LOW"]
    severity_score: int = Field(..., ge=0, le=100)
    audit_hypothesis: str
    payer_citation: Citation
    baseline_citation: Citation | None = None
