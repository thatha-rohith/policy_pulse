# Validation Set Protocol

This directory holds the **12-policy ground-truth validation set** used by `python -m pipeline eval` to compute Precision, Recall, F1, and Citation Grounding Rate.

## How to Expand with Live Payer PDFs
1. Download 10–15 public payer policy PDFs/HTML pages from UHC, Aetna, Cigna, Anthem, Humana, and CMS NCD/LCD portals.
2. Add their URLs or local paths to `config/payers.yaml` (or a new manifest file).
3. For each policy, two team members independently label:
   - `coverage_decision` (`covered`, `conditional`, `not_covered`)
   - `prior_authorization` (`required`, `not_required`, `not_specified`)
   - `modifier_rules` (canonical rule tag)
   - `procedure_codes` (CPT/HCPCS code numbers only — no AMA descriptions)
   - `diagnosis_codes` (ICD-10-CM codes)
4. Resolve any disagreements by citing the exact page and section, save one JSON per policy in `data/validation/ground_truth/`, and re-run `python -m pipeline eval`.
