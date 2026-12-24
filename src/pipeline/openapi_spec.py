"""OpenAPI 3.1.0 Specification for PolicyPulse Enterprise REST API."""
from __future__ import annotations

from typing import Any


def build_openapi_spec(host: str = "http://localhost:8000") -> dict[str, Any]:
    return {
        "openapi": "3.1.0",
        "info": {
            "title": "PolicyPulse Enterprise Payment Integrity API",
            "version": "8.0.0",
            "description": (
                "Enterprise multi-payer healthcare policy benchmarking, automated SQL rule compilation, "
                "batch claims adjudication, and source-grounded extraction verification against "
                "CMS Medicare NCD/LCD and NCCI PTP/MUE baselines. Zero PHI; AMA CPT & InterQual/MCG IP-compliant."
            ),
        },
        "servers": [{"url": host, "description": "Local / Production Enterprise Server"}],
        "paths": {
            "/api/health": {"get": {"summary": "Liveness & Readiness Health Check"}},
            "/api/metrics": {"get": {"summary": "Prometheus / Observability Metrics"}},
            "/api/overview": {"get": {"summary": "Full Multi-Payer Benchmarking Dataset"}},
            "/api/scorecard": {"get": {"summary": "5-Dimension Payer Strictness & Medicare Alignment Scorecard"}},
            "/api/concordance": {"get": {"summary": "6x6 Payer-to-Payer Policy Concordance Matrix"}},
            "/api/tenants": {"get": {"summary": "Multi-Tenant Enterprise Organization Profiles"}},
            "/api/knowledge-graph": {"get": {"summary": "Policy-to-Topic-to-CPT-to-NCCI Knowledge Graph"}},
            "/api/rules/compile": {"get": {"summary": "Compile Variations into Snowflake/BigQuery SQL, JSON AST & Audit SOPs"}},
            "/api/market-access": {"get": {"summary": "Covered-Lives Market Access & Prior Auth Friction Index"}},
            "/api/batch-adjudicate": {"post": {"summary": "High-Throughput Synthetic Batch Claims Adjudicator (500-2,500 claims)"}},
            "/api/simulate-claim": {"post": {"summary": "Single-Claim Multi-Payer & CMS NCCI Adjudication Simulator"}},
            "/api/ncci-check": {"get": {"summary": "CMS NCCI PTP & MUE Public Compliance Check"}},
            "/api/roi-estimate": {"post": {"summary": "Configurable Financial Leakage & ROI Calculator"}},
            "/api/ask": {"post": {"summary": "Source-Grounded Policy Q&A Engine"}},
            "/api/generate-packet": {"post": {"summary": "Generate Source-Grounded Clinical Audit & Negotiation Evidence Packet"}},
            "/api/alerts": {"get": {"summary": "Policy Change & High-Risk Alert Feed"}},
            "/api/alerts/test": {"post": {"summary": "Dispatch Live Slack / Teams / JSON Webhook Payload"}},
            "/api/audit-log": {"get": {"summary": "SHA-256 Hash-Chained Audit Log"}},
            "/api/search": {"get": {"summary": "Full-Text Policy & Code Search"}},
            "/api/leads/review": {"post": {"summary": "Persist HITL Auditor Approval / Rejection Status"}},
            "/api/trigger-live-sync": {"post": {"summary": "Trigger robots.txt-Compliant Official Payer Sync"}},
            "/api/fetch-url": {"post": {"summary": "Fetch & Ingest Live Public Policy URL (robots.txt + Rate-Limited)"}},
            "/api/sync-sources": {"post": {"summary": "Sync CMS & Configured Public Payer Sources (Fetched Live vs Cached Fallback)"}},
            "/api/upload-policy": {"post": {"summary": "Upload Custom Payer Policy PDF/HTML for Instant Extraction"}},
            "/api/export-eval-json": {"get": {"summary": "Download Full Per-Field & Per-Policy Validation Report (JSON)"}},
            "/api/export-eval-csv": {"get": {"summary": "Download Per-Field TP/FP/FN Validation Report (CSV)"}},
            "/api/export-brief": {"get": {"summary": "Export Printable Executive Briefing (HTML/PDF)"}},
            "/api/export-csv": {"get": {"summary": "Export Audit Leads CSV"}},
            "/api/export-json": {"get": {"summary": "Export Full JSON Dataset"}},
        },
    }
