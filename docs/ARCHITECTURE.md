# PolicyPulse Enterprise — System Architecture & Production Design

## 1. Architectural Overview
PolicyPulse Enterprise is a modular, citation-locked healthcare payment integrity platform built to ingest unstructured public payer coverage and reimbursement policies, normalize clinical and coding criteria against CMS Medicare baselines, detect actionable cross-payer variations, compile executable claim edits, and serve multi-tenant operational teams.

```
Official Payer Portals (CMS, UHC, Aetna, Cigna, Anthem, Humana)
        │  [robots.txt guard · rate limiter · SHA-256 content hash]
        ▼
Ingestion & Versioning Layer (ingest/{crawler,parser,versioning,scheduler}.py)
        │  [pdfplumber multi-page PDF · BeautifulSoup4 HTML sections]
        ▼
Extraction & Compliance Firewall (extract/{code_extractor,ip_guard,llm_extractor,verifier}.py)
        │  [Zero AMA CPT descriptions · InterQual/MCG redaction · 100% verbatim quote verifier]
        ▼
Normalization & Analytics Engines (compare/{variation_engine,ncci_engine,scorecard,similarity,roi_engine,rule_compiler,batch_engine,knowledge_graph}.py)
        │  [Medicare NCD/LCD baseline · CMS NCCI PTP/MUE · X12 CARC/RARC · SQL Compiler]
        ▼
SQLite / Enterprise REST API (server.py · OpenAPI 3.1 · Multi-Tenant · SHA-256 Audit Trail)
        │
        ▼
Institutional Control Tower UI (dashboard_export.py · 12 Operational Workspaces)
```

## 2. Hard Compliance & Governance Guarantees
- **Zero PHI & Public Data Only**: No login-gated portals, no real patient records. Synthetic claim streams are explicitly labeled.
- **IP Compliance Firewall (`ip_guard.py`)**: Retains only public CPT/HCPCS/ICD-10 code numbers. AMA CPT descriptions and proprietary InterQual/MCG criteria are never reproduced.
- **Anti-Hallucination Citation Verifier (`verifier.py`)**: Every extracted value must match a verified verbatim substring on an indexed source page; ungrounded outputs are rejected.
- **Immutable Audit Trail**: Every HITL lead review, batch adjudication run, audit packet generation, and live crawl is SHA-256 chained in the audit log.

## 3. Production Scaling Path
- **Database**: Swap SQLite (`database.py`) for PostgreSQL 16 + `pgvector` via SQLAlchemy/psycopg with zero changes to domain engines.
- **Ingestion Workers**: Run `scripts/schedule_downloads.py` as a Kubernetes CronJob or Cloud Run Job writing raw PDFs to GCS/S3.
- **Claims Throughput**: Export compiled SQL rules (`/api/rules/compile`) directly into Snowflake, BigQuery, or Databricks for 10M+ daily claim-line evaluation.
