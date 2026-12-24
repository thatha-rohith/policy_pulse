# PolicyPulse AI v4.0 — Enterprise Payment Integrity Control Tower

**Problem Statement 1: Policy Benchmarking Pipeline Across Top Payers**

PolicyPulse AI is an end-to-end, citation-locked, full-stack payment integrity intelligence platform that automatically downloads public US health insurer coverage and reimbursement policies, extracts structured clinical & coding rules, benchmarks commercial payers against **CMS Medicare NCD/LCD & NCCI** baselines, models financial overpayment exposure, and serves an interactive **9-workspace Enterprise SaaS Control Tower** with a built-in **Daily Automatic Downloader**.

---

## Key Enterprise Capabilities (v4.0)

1. **Built-In Daily Automatic Downloader & Polite Crawler (`src/pipeline/ingest/scheduler.py`, `crawler.py`)**
   - Monitors **19 verified public official policy URLs** across **CMS Medicare, UnitedHealthcare, Aetna, Cigna, Elevance/Anthem, and Humana**.
   - Respects `robots.txt`, rate-limits requests per domain, hashes documents (SHA-256) to skip unchanged files, and automatically triggers version diffing + re-extraction on updates.
   - Configurable directly inside the web UI (daily `HH:MM` or N-hour interval) + drag-and-drop local PDF/HTML policy upload.

2. **Citation-Locked AI/NLP Extraction & IP Compliance Firewall (`src/pipeline/extract/`)**
   - Supports zero-cost deterministic **Heuristic extraction** (default), **Google Gemini API** (`GEMINI_API_KEY`), and local **Ollama** LLMs.
   - **Source-Grounded Verifier (`verifier.py`)**: Every extracted value is verified verbatim against source page text; uncited outputs are rejected.
   - **AMA CPT & InterQual/MCG IP Firewall (`ip_guard.py`)**: Stores only public CPT/HCPCS/ICD-10 code numbers; proprietary criteria and AMA descriptions are never reproduced.

3. **CMS NCCI PTP & MUE Cross-Check Engine (`src/pipeline/compare/ncci_engine.py`)**
   - Cross-checks indexed policies and simulated claims against public CMS Procedure-to-Procedure (PTP) bundling pairs (modifier indicators `0`/`1`) and Medically Unlikely Edits (MUE).

4. **6-Payer Pre-Pay Claim Adjudication Simulator (`src/pipeline/compare/claim_simulator.py`)**
   - Simulates any CPT/HCPCS + companion CPT + ICD-10 + Modifier (25/59/XE) + Prior Auth + Annual Units across Medicare, UHC, Aetna, Cigna, Anthem, and Humana simultaneously.

5. **Payer Strictness & Compliance Scorecard + Financial ROI Estimator (`scorecard.py`, `roi_engine.py`)**
   - Benchmarks every payer (0–100) across Prior Auth rigor, clinical criteria, coding guardrails, and frequency caps.
   - Interactive population & utilization sliders model annual payment integrity review exposure (explicitly framed as review leads, not confirmed overpayments).

6. **Grounded Policy Q&A Copilot & Slack/Teams Alert Webhooks (`copilot.py`, `alerts.py`)**
   - Answers natural-language policy and CPT/ICD questions strictly from verified SQLite records with inline page/section citations.
   - Formats and dispatches Slack Block Kit, Microsoft Teams, or JSON regulatory alert digests.

7. **16-Policy Hand-Labeled Validation Benchmark (`data/validation/ground_truth/`)**
   - Evaluates Precision, Recall, F1, and Citation Grounding across **6 payers** and **6 clinical/payment topics** (Bariatric Surgery, Sleep Studies, Spinal Procedures, Modifier 25, Genetic Testing, Diabetes CGM).

---

## Quick Start (One-Click on Windows / macOS)

### Windows (Zero C++ Build Tools Required)
1. Extract `policypulse-ai-v4-enterprise.zip`.
2. Double-click **`RUN_ALL.bat`**.
3. It automatically creates `.venv`, installs pure-Python dependencies, runs the full pipeline + 16-policy validation benchmark, and opens the live Control Tower at **`http://127.0.0.1:8080`**.

### macOS / Linux
```bash
chmod +x RUN_ALL.command && ./RUN_ALL.command
```

### CLI Commands
```bash
# Run full offline benchmark pipeline (ingest -> extract -> diff -> compare -> eval -> export)
PYTHONPATH=src python3 -m pipeline run-all

# Launch the live Enterprise Control Tower web app + daily auto-scheduler
PYTHONPATH=src python3 -m pipeline serve --port 8080

# Run a single live official-website download cycle now
PYTHONPATH=src python3 -m pipeline live-sync

# Run all 16 automated unit & integration tests
PYTHONPATH=src pytest -v
```

---

## AI Disclosure & Responsible Framing
- **Public / Synthetic Data Only:** Zero PHI and zero login-gated portals.
- **AI Transparency:** Offline benchmark runs use deterministic heuristic extraction by default; optional Gemini API or Ollama extraction is explicitly user-configured and strictly gated by verbatim citation verification.
- **Responsible Presentation:** All variation findings and modeled dollar estimates are **payment integrity leads for clinical/coding review**, not accusations or confirmed overpayments.
