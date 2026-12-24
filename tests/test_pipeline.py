"""Comprehensive verification suite covering every module of the Policy Benchmarking Pipeline."""
from __future__ import annotations

import functools
import http.server
import json
import os
import threading
from pathlib import Path
from unittest.mock import MagicMock, patch

from pipeline.compare.variation_engine import compute_variations
from pipeline.dashboard_export import export_static_html_dashboard
from pipeline.db.database import PolicyDatabase
from pipeline.eval.evaluator import evaluate_against_ground_truth
from pipeline.extract.code_extractor import extract_codes_from_pages
from pipeline.extract.llm_extractor import extract_policy_record
from pipeline.extract.schemas import Citation, CitedField, ExtractedPolicy
from pipeline.extract.verifier import verify_extracted_policy, verify_quote_on_page
from pipeline.ingest.crawler import PoliteFetcher, ingest_live_config, ingest_local_manifest
from pipeline.ingest.parser import parse_html_document, parse_pdf_document
from pipeline.ingest.versioning import compute_policy_diff
from pipeline.normalize.aligner import align_policy_to_topic, load_topics_config

ROOT = Path(__file__).resolve().parents[1]


def test_pdf_parser_multipage() -> None:
    pdf_path = ROOT / "data/sample_policies/files/uhc_uhc-bar-001_v2.pdf"
    assert pdf_path.exists()
    pages = parse_pdf_document(pdf_path)
    assert len(pages) == 2
    assert pages[0]["page"] == 1
    assert pages[1]["page"] == 2
    assert "43644" in pages[1]["text"]


def test_html_parser_sections() -> None:
    html_path = ROOT / "data/sample_policies/files/medicare_ncd-100_1_v1.html"
    pages = parse_html_document(html_path)
    assert len(pages) == 2
    headings = [s["heading"] for p in pages for s in p["sections"]]
    assert "Coverage Decision" in headings
    assert "Procedure Codes" in headings


def test_code_extractor_and_proprietary_redaction() -> None:
    pages = [
        {
            "page": 1,
            "text": "Clinical Criteria\nRequires documented apnea.\nInterQual criteria referenced internally.",
            "sections": [
                {
                    "heading": "Clinical Criteria",
                    "text": "Requires documented apnea.\nInterQual criteria referenced internally.",
                },
                {
                    "heading": "Procedure Codes",
                    "text": "Codes: 95810, G0399, Modifier 25.",
                },
                {
                    "heading": "Diagnosis Codes",
                    "text": "ICD-10: G47.33.",
                },
            ],
        }
    ]
    procs, diags, mods, redacted = extract_codes_from_pages(pages)
    assert {c.code for c in procs} == {"95810", "G0399"}
    assert {c.code for c in diags} == {"G47.33"}
    assert {c.code for c in mods} == {"25"}
    assert redacted is True


def test_quote_verifier_catches_hallucination() -> None:
    page_text = "Prior authorization is required for all inpatient bariatric procedures."
    ok, score = verify_quote_on_page(page_text, page_text)
    assert ok is True and score == 1.0

    bad_ok, bad_score = verify_quote_on_page("This procedure is completely free with zero criteria.", page_text)
    assert bad_ok is False and bad_score < 0.85


def test_polite_fetcher_robots_and_live_ingest(tmp_path: Path) -> None:
    site_dir = tmp_path / "site"
    (site_dir / "allowed").mkdir(parents=True)
    (site_dir / "blocked").mkdir(parents=True)
    (site_dir / "robots.txt").write_text("User-agent: *\nDisallow: /blocked/\nAllow: /allowed/\n", encoding="utf-8")
    sample_html = (ROOT / "data/sample_policies/files/medicare_ncd-100_1_v1.html").read_text(encoding="utf-8")
    (site_dir / "allowed/policy.html").write_text(sample_html, encoding="utf-8")
    (site_dir / "blocked/secret.html").write_text(sample_html, encoding="utf-8")

    handler = functools.partial(http.server.SimpleHTTPRequestHandler, directory=str(site_dir))
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        fetcher = PoliteFetcher(user_agent="TestBot/1.0", delay_seconds=0.05)
        blocked_url = f"http://127.0.0.1:{port}/blocked/secret.html"
        allowed_url = f"http://127.0.0.1:{port}/allowed/policy.html"

        assert fetcher.can_fetch(blocked_url) is False
        assert fetcher.can_fetch(allowed_url) is True

        try:
            fetcher.fetch(blocked_url, tmp_path / "should_not_exist.html")
            raise AssertionError("Expected PermissionError for robots.txt disallowed URL")
        except PermissionError:
            pass

        cfg_path = tmp_path / "payers.yaml"
        cfg_path.write_text(
            f"""
rate_limit_seconds: 0.05
user_agent: "TestBot/1.0"
payers:
  medicare:
    policies:
      - policy_id: "LIVE-1"
        policy_title: "Live Test Policy"
        topic_id: "bariatric_surgery"
        effective_date: "2026-01-01"
        url: "{allowed_url}"
""",
            encoding="utf-8",
        )
        db = PolicyDatabase(tmp_path / "live.sqlite")
        stats = ingest_live_config(cfg_path, tmp_path / "raw", db)
        assert stats["inserted"] == 1
        assert len(db.list_policy_versions()) == 1
    finally:
        server.shutdown()
        server.server_close()


def test_llm_provider_gemini_and_ollama_paths() -> None:
    sample_ver = {
        "payer": "uhc", "policy_id": "UHC-MOCK", "policy_title": "Mock Policy",
        "topic_id": "bariatric_surgery", "version_hash": "abc123",
        "effective_date": "2026-01-01", "source_url": "https://example.com",
        "pages": [{"page": 1, "text": "Bariatric surgery is covered with prior authorization.", "sections": [{"heading": "Coverage", "text": "Bariatric surgery is covered with prior authorization."}]}],
    }
    mock_json = json.dumps({
        "coverage_decision": {"value": "covered", "confidence": 0.95, "citation": {"page": 1, "section": "Coverage", "exact_quote": "Bariatric surgery is covered with prior authorization."}},
        "prior_authorization": {"value": "required", "confidence": 0.95, "citation": {"page": 1, "section": "Coverage", "exact_quote": "Bariatric surgery is covered with prior authorization."}},
        "frequency_limits": {"value": "no_stated_limit", "confidence": 0.85, "citation": {"page": 1, "section": "Coverage", "exact_quote": "Bariatric surgery is covered with prior authorization."}},
        "clinical_criteria": {"value": "See policy", "confidence": 0.85, "citation": {"page": 1, "section": "Coverage", "exact_quote": "Bariatric surgery is covered with prior authorization."}},
        "modifier_rules": {"value": "standard_ncci_edits_only", "confidence": 0.85, "citation": {"page": 1, "section": "Coverage", "exact_quote": "Bariatric surgery is covered with prior authorization."}},
    })

    # Gemini mocked response
    gemini_resp = MagicMock()
    gemini_resp.json.return_value = {"candidates": [{"content": {"parts": [{"text": f"```json\n{mock_json}\n```"}]}}]}
    with patch.dict(os.environ, {"GEMINI_API_KEY": "test-key"}), patch("pipeline.extract.llm_extractor.httpx.post", return_value=gemini_resp):
        rec = extract_policy_record(sample_ver, provider="gemini")
        verified, rate = verify_extracted_policy(rec, sample_ver["pages"])
        assert verified.extraction_method == "gemini"
        assert rate == 1.0

    # Ollama mocked response
    ollama_resp = MagicMock()
    ollama_resp.json.return_value = {"response": mock_json}
    with patch("pipeline.extract.llm_extractor.httpx.post", return_value=ollama_resp):
        rec2 = extract_policy_record(sample_ver, provider="ollama")
        assert rec2.extraction_method == "ollama"


def test_version_diff_detects_field_and_code_changes() -> None:
    base_cit = Citation(page=1, section="Criteria", exact_quote="Requires 6 months supervised weight loss.")
    old_rec = ExtractedPolicy(
        payer="uhc", policy_id="UHC-1", policy_title="T", topic_id="bariatric_surgery",
        version_hash="h1", effective_date="2025-01-01", source_url="https://example.com",
        extraction_method="heuristic", model_name="v1",
        coverage_decision=CitedField(value="conditional", confidence=0.9, citation=base_cit),
        prior_authorization=CitedField(value="required", confidence=0.9, citation=base_cit),
        frequency_limits=CitedField(value="1 per lifetime", confidence=0.9, citation=base_cit),
        clinical_criteria=CitedField(value="6 months weight loss", confidence=0.9, citation=base_cit),
        modifier_rules=CitedField(value="standard", confidence=0.9, citation=base_cit),
    ).model_dump()
    new_rec = {**old_rec, "version_hash": "h2", "effective_date": "2026-01-01"}
    new_rec["clinical_criteria"] = {**old_rec["clinical_criteria"], "value": "3 months counseling"}
    new_rec["procedure_codes"] = [{"code": "43846", "code_system": "CPT", "page": 2, "section": "Codes"}]

    changes = compute_policy_diff(old_rec, new_rec)
    fields_changed = {c["field"] for c in changes}
    assert fields_changed == {"clinical_criteria", "procedure_codes"}


def test_end_to_end_pipeline_eval_and_dashboard(tmp_path: Path) -> None:
    db = PolicyDatabase(tmp_path / "test.sqlite")
    stats = ingest_local_manifest(ROOT / "data/sample_policies/manifest.json", db)
    assert stats["inserted"] == 18

    # Idempotency check
    stats_again = ingest_local_manifest(ROOT / "data/sample_policies/manifest.json", db)
    assert stats_again["inserted"] == 0 and stats_again["skipped"] == 18

    topics_cfg = load_topics_config(ROOT / "config/topics.yaml")
    versions = db.list_policy_versions(latest_only=False)
    for ver in versions:
        rec = extract_policy_record(ver, provider="heuristic")
        verified, rate = verify_extracted_policy(rec, ver["pages"])
        assert rate == 1.0
        rec_dict = verified.model_dump()
        rec_dict["topic_id"] = align_policy_to_topic(rec_dict, topics_cfg)
        db.upsert_extracted_policy(rec_dict, rate, "2026-01-01T00:00:00Z")

    latest = db.list_extracted_policies(latest_only=True)
    assert len(latest) == 16

    findings = compute_variations(latest, topics_cfg, baseline_payer="medicare")
    assert len(findings) > 0
    assert any(f["severity"] == "HIGH" for f in findings)
    db.replace_variation_findings(findings, "2026-01-01T00:00:00Z")

    eval_summary = evaluate_against_ground_truth(latest, ROOT / "data/validation/ground_truth")
    assert eval_summary["policies_evaluated"] == 16
    assert eval_summary["macro_f1"] >= 0.95
    assert eval_summary["citation_grounding_rate"] == 1.0
    db.record_eval_run(eval_summary)

    html_out = export_static_html_dashboard(db, tmp_path / "dashboard.html")
    html_text = html_out.read_text(encoding="utf-8")
    assert "Payer Strictness vs. CMS Baseline" in html_text
    assert "NaN%" not in html_text
    assert "SOC-2" not in html_text
    assert "UHC-BAR-001" in html_text


def test_scheduled_downloader_detects_updates_and_logs_runs(tmp_path: Path) -> None:
    from pipeline.ingest.scheduler import run_scheduler_loop, seconds_until_daily_time

    # Verify daily-at helper
    assert 0 < seconds_until_daily_time("23:59") <= 86400

    site_dir = tmp_path / "official_site"
    (site_dir / "policies").mkdir(parents=True)
    (site_dir / "private").mkdir(parents=True)
    (site_dir / "robots.txt").write_text("User-agent: *\nDisallow: /private/\nAllow: /policies/\n", encoding="utf-8")

    v1_html = (ROOT / "data/sample_policies/files/uhc_uhc-bar-001_v1.html").read_text(encoding="utf-8")
    v2_html = (ROOT / "data/sample_policies/files/aetna_cpb-0157_v1.html").read_text(encoding="utf-8")
    med_html = (ROOT / "data/sample_policies/files/medicare_ncd-100_1_v1.html").read_text(encoding="utf-8")

    policy_file = site_dir / "policies/uhc_bariatric.html"
    policy_file.write_text(v1_html, encoding="utf-8")
    (site_dir / "policies/medicare_bariatric.html").write_text(med_html, encoding="utf-8")
    (site_dir / "private/gated.html").write_text(v1_html, encoding="utf-8")

    handler = functools.partial(http.server.SimpleHTTPRequestHandler, directory=str(site_dir))
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()

    try:
        cfg_path = tmp_path / "payers.yaml"
        cfg_path.write_text(
            f"""
rate_limit_seconds: 0.02
user_agent: "ScheduledTestBot/1.0"
payers:
  medicare:
    policies:
      - policy_id: "NCD-100.1"
        policy_title: "Medicare Bariatric"
        topic_id: "bariatric_surgery"
        effective_date: "2025-01-01"
        url: "http://127.0.0.1:{port}/policies/medicare_bariatric.html"
  uhc:
    policies:
      - policy_id: "UHC-BAR-LIVE"
        policy_title: "UHC Bariatric Live"
        topic_id: "bariatric_surgery"
        effective_date: "2026-01-01"
        url: "http://127.0.0.1:{port}/policies/uhc_bariatric.html"
      - policy_id: "UHC-BLOCKED"
        policy_title: "Disallowed Path"
        topic_id: "bariatric_surgery"
        effective_date: "2026-01-01"
        url: "http://127.0.0.1:{port}/private/gated.html"
""",
            encoding="utf-8",
        )

        db = PolicyDatabase(tmp_path / "sched.sqlite")

        def mutate_remote_after_run1(cycle_num: int, _summary: dict) -> None:
            if cycle_num == 1:
                # Simulate official payer website updating the policy document before Cycle 2
                policy_file.write_text(v2_html, encoding="utf-8")

        results = run_scheduler_loop(
            payers_config_path=cfg_path,
            raw_dir=tmp_path / "raw_live",
            db=db,
            topics_config_path=ROOT / "config/topics.yaml",
            reports_dir=tmp_path / "reports",
            interval_seconds=0.05,
            max_runs=2,
            run_pipeline_on_update=True,
            log_path=tmp_path / "scheduler.log",
            on_cycle_complete=mutate_remote_after_run1,
        )

        assert len(results) == 2
        # Cycle 1: 2 new policies downloaded (Medicare + UHC v1), 1 robots-blocked
        assert results[0]["inserted"] == 2
        assert results[0]["blocked"] == 1
        assert results[0]["pipeline_triggered"] is True

        # Cycle 2: Medicare unchanged (skipped=1), UHC updated (inserted=1), 1 robots-blocked
        assert results[1]["inserted"] == 1
        assert results[1]["skipped"] == 1
        assert results[1]["blocked"] == 1
        assert results[1]["pipeline_triggered"] is True

        # Verify audit log in SQLite + auto-generated version diff + dashboard HTML
        assert len(db.list_schedule_runs()) == 2
        assert len(db.list_version_diffs()) >= 1
        assert (tmp_path / "reports/benchmarking_dashboard.html").exists()
    finally:
        server.shutdown()
        server.server_close()


def test_ip_firewall_and_portal_discovery() -> None:
    from pipeline.extract.ip_guard import detect_proprietary_content, sanitize_proprietary_text
    from pipeline.ingest.discovery import discover_links_from_portal_html

    hits = detect_proprietary_content("Refer to InterQual and MCG Care Guidelines for criteria.")
    assert len(hits) == 2
    cleaned, was_redacted = sanitize_proprietary_text("Criteria per InterQual guidelines.")
    assert was_redacted is True
    assert "InterQual" not in cleaned

    sample_portal = """
    <html><body>
      <a href="/cpb/medical/data/100_199/0157.html">CPB 0157 Obesity Bariatric Surgery</a>
      <a href="https://evil-unapproved.example.com/bariatric.pdf">External Unapproved</a>
    </body></html>
    """
    links = discover_links_from_portal_html("https://www.aetna.com/cpb/", sample_portal, ["bariatric"])
    assert len(links) == 1
    assert links[0]["url"] == "https://www.aetna.com/cpb/medical/data/100_199/0157.html"


def test_control_tower_rest_api_and_csv_export(tmp_path: Path) -> None:
    import httpx
    from pipeline.server import create_control_tower_handler

    db_path = tmp_path / "ct.sqlite"
    db = PolicyDatabase(db_path)
    ingest_local_manifest(ROOT / "data/sample_policies/manifest.json", db)
    topics_cfg = load_topics_config(ROOT / "config/topics.yaml")
    for ver in db.list_policy_versions(latest_only=False):
        rec = extract_policy_record(ver, provider="heuristic")
        verified, rate = verify_extracted_policy(rec, ver["pages"])
        db.upsert_extracted_policy(verified.model_dump(), rate, "2026-01-01T00:00:00Z")
    findings = compute_variations(db.list_extracted_policies(latest_only=True), topics_cfg)
    db.replace_variation_findings(findings, "2026-01-01T00:00:00Z")

    handler = create_control_tower_handler(
        db_path=db_path,
        topics_config=ROOT / "config/topics.yaml",
        payers_config=ROOT / "config/payers.yaml",
        reports_dir=tmp_path / "reports",
    )
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        r_html = httpx.get(f"http://127.0.0.1:{port}/")
        assert r_html.status_code == 200 and "PolicyPulse Enterprise" in r_html.text

        r_api = httpx.get(f"http://127.0.0.1:{port}/api/overview")
        assert r_api.status_code == 200
        data = r_api.json()
        assert len(data["records"]) == 16
        assert len(data["findings"]) > 0

        r_csv = httpx.get(f"http://127.0.0.1:{port}/api/export-csv")
        assert r_csv.status_code == 200
        assert "audit_hypothesis" in r_csv.text
    finally:
        server.shutdown()
        server.server_close()


def test_dynamic_webapp_scheduler_sources_and_upload(tmp_path: Path) -> None:
    import base64
    import httpx
    from pipeline.server import BackgroundDailyScheduler, create_control_tower_handler

    db_path = tmp_path / "dyn.sqlite"
    db = PolicyDatabase(db_path)
    ingest_local_manifest(ROOT / "data/sample_policies/manifest.json", db)
    payers_copy = tmp_path / "payers.yaml"
    payers_copy.write_text((ROOT / "config/payers.yaml").read_text(encoding="utf-8"), encoding="utf-8")

    sched = BackgroundDailyScheduler(db_path, ROOT / "config/topics.yaml", payers_copy, tmp_path / "reports")
    handler = create_control_tower_handler(
        db_path=db_path,
        topics_config=ROOT / "config/topics.yaml",
        payers_config=payers_copy,
        reports_dir=tmp_path / "reports",
        scheduler=sched,
    )
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        base = f"http://127.0.0.1:{port}"
        # 1. Configure daily auto-download time via REST API
        r_cfg = httpx.post(f"{base}/api/scheduler-config", json={
            "enabled": True, "mode": "daily", "daily_at": "03:30", "interval_hours": 24, "provider": "heuristic"
        })
        assert r_cfg.status_code == 200
        assert r_cfg.json()["saved"]["daily_at"] == "03:30"

        # 2. Check live status & countdown
        r_st = httpx.get(f"{base}/api/status")
        assert r_st.status_code == 200
        assert r_st.json()["seconds_until_next_run"] > 0

        # 3. Dynamically add a new official payer URL
        r_src = httpx.post(f"{base}/api/sources", json={
            "payer": "humana",
            "policy_id": "HUM-BAR-01",
            "policy_title": "Humana Bariatric Policy",
            "topic_id": "bariatric_surgery",
            "url": "https://www.humana.com/provider/medical-resources/clinical/bariatric.pdf",
        })
        assert r_src.status_code == 201
        assert any(s["policy_id"] == "HUM-BAR-01" for s in r_src.json()["sources"])

        # 4. Upload a policy HTML directly through the web app and verify live processing
        sample_bytes = (ROOT / "data/sample_policies/files/aetna_cpb-0157_v1.html").read_bytes()
        r_up = httpx.post(f"{base}/api/upload-policy", json={
            "filename": "humana_upload.html",
            "content_base64": base64.b64encode(sample_bytes).decode("ascii"),
            "payer": "humana",
            "policy_id": "HUM-UP-1",
            "policy_title": "Humana Uploaded Bariatric Policy",
            "topic_id": "bariatric_surgery",
        })
        assert r_up.status_code == 201
        assert r_up.json()["pages"] == 2

        r_ov = httpx.get(f"{base}/api/overview")
        assert any(r["policy_id"] == "HUM-UP-1" for r in r_ov.json()["records"])
    finally:
        sched.stop()
        server.shutdown()
        server.server_close()


def test_enterprise_v3_simulator_search_and_hitl_queue(tmp_path: Path) -> None:
    import httpx
    from pipeline.compare.claim_simulator import simulate_claim_across_payers
    from pipeline.server import BackgroundDailyScheduler, create_control_tower_handler

    db_path = tmp_path / "ent.sqlite"
    db = PolicyDatabase(db_path)
    ingest_local_manifest(ROOT / "data/sample_policies/manifest.json", db)
    topics_cfg = load_topics_config(ROOT / "config/topics.yaml")
    for ver in db.list_policy_versions(latest_only=False):
        rec = extract_policy_record(ver, provider="heuristic")
        verified, rate = verify_extracted_policy(rec, ver["pages"])
        db.upsert_extracted_policy(verified.model_dump(), rate, "2026-01-01T00:00:00Z")

    # 1. Direct unit test of Cross-Payer Claim Adjudication Simulator (Bariatric CPT 43644 without PA)
    sim = simulate_claim_across_payers(
        db.list_extracted_policies(latest_only=True),
        cpt_code="43644", icd10_code="E66.01", has_prior_auth=False, annual_units=1,
    )
    assert sim["matched_policies"] == 3  # Medicare + UHC + Aetna
    assert sim["cross_payer_divergence"] is True  # Medicare PASS vs UHC/Aetna DENY
    verdict_by_payer = {v["payer"]: v["status"] for v in sim["verdicts"]}
    assert verdict_by_payer["medicare"] == "PASS"
    assert verdict_by_payer["uhc"] == "DENY"
    assert verdict_by_payer["aetna"] == "DENY"

    # 2. Live HTTP test of /api/simulate-claim, /api/search, and /api/leads/review
    sched = BackgroundDailyScheduler(db_path, ROOT / "config/topics.yaml", ROOT / "config/payers.yaml", tmp_path / "reports")
    handler = create_control_tower_handler(db_path, ROOT / "config/topics.yaml", ROOT / "config/payers.yaml", tmp_path / "reports", scheduler=sched)
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        base = f"http://127.0.0.1:{port}"
        r_sim = httpx.post(f"{base}/api/simulate-claim", json={"cpt_code": "99214", "icd10_code": "Z00.00", "modifier": "25", "has_prior_auth": False, "annual_units": 1})
        assert r_sim.status_code == 200
        assert any(v["status"] == "REDUCED_PAY" and v["reimbursement_pct"] == 50 for v in r_sim.json()["verdicts"])

        r_search = httpx.get(f"{base}/api/search?q=Modifier%2025")
        assert r_search.status_code == 200
        assert r_search.json()["count"] >= 3

        r_rev = httpx.post(f"{base}/api/leads/review", json={"lead_key": "bariatric_surgery|uhc|prior_authorization", "status": "APPROVED_EDIT", "analyst_note": "Confirmed pre-pay edit."})
        assert r_rev.status_code == 200
        assert r_rev.json()["status"] == "APPROVED_EDIT"
        assert db.list_lead_reviews()["bariatric_surgery|uhc|prior_authorization"]["status"] == "APPROVED_EDIT"
    finally:
        sched.stop()
        server.shutdown()
        server.server_close()


def test_v4_ncci_engine_roi_and_scorecard(tmp_path: Path) -> None:
    from pipeline.compare.ncci_engine import audit_policies_against_ncci, check_ncci_claim
    from pipeline.compare.roi_engine import compute_roi_exposure
    from pipeline.compare.scorecard import compute_payer_scorecards

    # 1. CMS NCCI PTP hard conflict (Indicator 0) & bypassable edit (Indicator 1) + MUE
    hard = check_ncci_claim("43644", secondary_code="43775", modifier="59", units=1)
    assert hard["ncci_status"] == "DENY"
    bypass = check_ncci_claim("99214", secondary_code="64483", modifier="25", units=1)
    assert bypass["ncci_status"] == "BYPASS_WITH_REVIEW"
    mue_hit = check_ncci_claim("43644", units=3)
    assert mue_hit["ncci_status"] == "DENY"

    # 2. Full 16-policy benchmark scorecard, NCCI overlap audit & ROI scaling
    db = PolicyDatabase(tmp_path / "v4.sqlite")
    ingest_local_manifest(ROOT / "data/sample_policies/manifest.json", db)
    topics_cfg = load_topics_config(ROOT / "config/topics.yaml")
    for ver in db.list_policy_versions(latest_only=False):
        rec = extract_policy_record(ver, provider="heuristic")
        verified, rate = verify_extracted_policy(rec, ver["pages"])
        db.upsert_extracted_policy(verified.model_dump(), rate, "2026-01-01T00:00:00Z")
    latest = db.list_extracted_policies(latest_only=True)
    findings = compute_variations(latest, topics_cfg)

    sc = compute_payer_scorecards(latest, findings)
    assert sc["payers_benchmarked"] == 6  # medicare, uhc, aetna, cigna, anthem, humana
    ncci_audit = audit_policies_against_ncci(latest)
    assert len(ncci_audit["policy_overlaps"]) >= 4

    roi_1m = compute_roi_exposure(findings, covered_lives=1_000_000)
    roi_2m = compute_roi_exposure(findings, covered_lives=2_000_000)
    assert roi_1m["total_modeled_exposure_usd"] > 0
    assert roi_2m["total_modeled_exposure_usd"] > roi_1m["total_modeled_exposure_usd"]


def test_v4_grounded_copilot_and_webhook_alerts(tmp_path: Path) -> None:
    from pipeline.compare.copilot import answer_policy_question
    from pipeline.ingest.alerts import build_alert_feed, dispatch_webhook

    db = PolicyDatabase(tmp_path / "cop.sqlite")
    ingest_local_manifest(ROOT / "data/sample_policies/manifest.json", db)
    topics_cfg = load_topics_config(ROOT / "config/topics.yaml")
    for ver in db.list_policy_versions(latest_only=False):
        rec = extract_policy_record(ver, provider="heuristic")
        verified, rate = verify_extracted_policy(rec, ver["pages"])
        db.upsert_extracted_policy(verified.model_dump(), rate, "2026-01-01T00:00:00Z")
    latest = db.list_extracted_policies(latest_only=True)
    findings = compute_variations(latest, topics_cfg)

    ans_code = answer_policy_question("Show rules for CPT 43644", latest, findings, [])
    assert ans_code["grounded"] is True
    assert ans_code["mode"] == "code_lookup"
    assert len(ans_code["citations"]) >= 3

    ans_gap = answer_policy_question("What are the highest risk gaps?", latest, findings, [])
    assert ans_gap["grounded"] is True
    assert len(ans_gap["bullets"]) >= 3

    alerts = build_alert_feed(findings, [], [])
    assert len(alerts) >= 3
    wh = dispatch_webhook("", "slack", alerts, 1_500_000.0)
    assert wh["mode"] == "dry_run_preview"
    assert "blocks" in wh["payload"]


def test_v4_enterprise_rest_endpoints(tmp_path: Path) -> None:
    import httpx
    from pipeline.server import BackgroundDailyScheduler, create_control_tower_handler

    db_path = tmp_path / "api_v4.sqlite"
    db = PolicyDatabase(db_path)
    ingest_local_manifest(ROOT / "data/sample_policies/manifest.json", db)
    topics_cfg = load_topics_config(ROOT / "config/topics.yaml")
    for ver in db.list_policy_versions(latest_only=False):
        rec = extract_policy_record(ver, provider="heuristic")
        verified, rate = verify_extracted_policy(rec, ver["pages"])
        db.upsert_extracted_policy(verified.model_dump(), rate, "2026-01-01T00:00:00Z")
    findings = compute_variations(db.list_extracted_policies(latest_only=True), topics_cfg)
    db.replace_variation_findings(findings, "2026-01-01T00:00:00Z")

    sched = BackgroundDailyScheduler(db_path, ROOT / "config/topics.yaml", ROOT / "config/payers.yaml", tmp_path / "reports")
    handler = create_control_tower_handler(db_path, ROOT / "config/topics.yaml", ROOT / "config/payers.yaml", tmp_path / "reports", scheduler=sched)
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
    port = server.server_address[1]
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        base = f"http://127.0.0.1:{port}"
        assert httpx.get(f"{base}/api/scorecard").status_code == 200
        assert httpx.get(f"{base}/api/alerts").status_code == 200
        assert httpx.get(f"{base}/api/ncci-check?code1=43644&code2=43775").json()["ncci_status"] == "DENY"
        assert httpx.post(f"{base}/api/roi-estimate", json={"covered_lives": 2000000}).status_code == 200
        assert httpx.post(f"{base}/api/ask", json={"question": "Show rules for CPT 95249"}).json()["grounded"] is True
        assert httpx.post(f"{base}/api/alerts/test", json={"channel": "teams"}).json()["mode"] == "dry_run_preview"
        assert "Executive Payment Integrity Audit Brief" in httpx.get(f"{base}/api/export-brief").text
        assert "scorecard" in httpx.get(f"{base}/api/export-json").json()
    finally:
        sched.stop()
        server.shutdown()
        server.server_close()


def test_v5_batch_engine_knowledge_graph_and_openapi(tmp_path: Path) -> None:
    import httpx
    from pipeline.compare.batch_engine import batch_results_to_csv, run_batch_claim_audit
    from pipeline.compare.knowledge_graph import build_policy_knowledge_graph
    from pipeline.server import BackgroundDailyScheduler, create_control_tower_handler

    db_path = tmp_path / "v5.sqlite"
    db = PolicyDatabase(db_path)
    ingest_local_manifest(ROOT / "data/sample_policies/manifest.json", db)
    topics_cfg = load_topics_config(ROOT / "config/topics.yaml")
    for ver in db.list_policy_versions(latest_only=False):
        rec = extract_policy_record(ver, provider="heuristic")
        verified, rate = verify_extracted_policy(rec, ver["pages"])
        db.upsert_extracted_policy(verified.model_dump(), rate, "2026-01-01T00:00:00Z")
    latest = db.list_extracted_policies(latest_only=True)
    findings = compute_variations(latest, topics_cfg)
    db.replace_variation_findings(findings, "2026-01-01T00:00:00Z")

    # 1. Batch Claims Engine (500 claims)
    batch = run_batch_claim_audit(latest, claim_count=500, seed=42)
    assert batch["claims_processed"] == 500
    assert batch["total_flagged_savings_usd"] > 0
    assert b"SYN-CLM-" in batch_results_to_csv(batch)

    # 2. Policy Knowledge Graph
    kg = build_policy_knowledge_graph(latest, findings)
    assert kg["node_count"] >= 30
    assert any(e["relation"].startswith("NCCI_PTP") for e in kg["edges"])

    # 3. Live v5 Enterprise REST endpoints (/api/health, /api/metrics, /api/openapi.json, /api/knowledge-graph, /api/batch-adjudicate, /api/audit-log)
    sched = BackgroundDailyScheduler(db_path, ROOT / "config/topics.yaml", ROOT / "config/payers.yaml", tmp_path / "reports")
    handler = create_control_tower_handler(db_path, ROOT / "config/topics.yaml", ROOT / "config/payers.yaml", tmp_path / "reports", scheduler=sched)
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
    port = server.server_address[1]
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        base = f"http://127.0.0.1:{port}"
        assert httpx.get(f"{base}/api/health").json()["version"] == "8.0.0"
        assert httpx.get(f"{base}/api/openapi.json").json()["openapi"] == "3.1.0"
        assert httpx.get(f"{base}/api/metrics").json()["policies_indexed"] == 16
        assert httpx.get(f"{base}/api/knowledge-graph").json()["node_count"] >= 30
        assert httpx.post(f"{base}/api/batch-adjudicate", json={"claim_count": 200}).json()["claims_processed"] == 200
        assert httpx.get(f"{base}/api/audit-log").json()["count"] >= 2
    finally:
        sched.stop()
        server.shutdown()
        server.server_close()


def test_v6_rule_compiler_market_access_and_audit_packets(tmp_path: Path) -> None:
    import httpx
    from pipeline.compare.appeal_generator import generate_audit_packet
    from pipeline.compare.market_access import compute_market_access_metrics
    from pipeline.compare.rule_compiler import compile_variation_rules
    from pipeline.server import BackgroundDailyScheduler, create_control_tower_handler

    db_path = tmp_path / "v6.sqlite"
    db = PolicyDatabase(db_path)
    ingest_local_manifest(ROOT / "data/sample_policies/manifest.json", db)
    topics_cfg = load_topics_config(ROOT / "config/topics.yaml")
    for ver in db.list_policy_versions(latest_only=False):
        rec = extract_policy_record(ver, provider="heuristic")
        verified, rate = verify_extracted_policy(rec, ver["pages"])
        db.upsert_extracted_policy(verified.model_dump(), rate, "2026-01-01T00:00:00Z")
    latest = db.list_extracted_policies(latest_only=True)
    findings = compute_variations(latest, topics_cfg)
    db.replace_variation_findings(findings, "2026-01-01T00:00:00Z")

    # 1. Policy-to-SQL / JSON / SOP Rule Compiler
    rules = compile_variation_rules(findings, latest)
    assert len(rules) == len(findings)
    assert "SELECT" in rules[0]["sql_query"] and "CO-" in rules[0]["carc"]

    # 2. Covered-Lives Market Access Friction
    ma = compute_market_access_metrics(latest)
    assert ma["total_us_footprint_m"] > 200.0
    assert len(ma["by_topic"]) == 6

    # 3. Citation-Locked Audit Packet
    pkt = generate_audit_packet(findings[0])
    assert "SOURCE-GROUNDED POLICY COMPARISON" in pkt["packet_text"]

    # 4. Live HTTP v6 endpoints
    sched = BackgroundDailyScheduler(db_path, ROOT / "config/topics.yaml", ROOT / "config/payers.yaml", tmp_path / "reports")
    handler = create_control_tower_handler(db_path, ROOT / "config/topics.yaml", ROOT / "config/payers.yaml", tmp_path / "reports", scheduler=sched)
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
    port = server.server_address[1]
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        base = f"http://127.0.0.1:{port}"
        assert httpx.get(f"{base}/api/rules/compile").json()["count"] == len(findings)
        assert len(httpx.get(f"{base}/api/market-access").json()["by_topic"]) == 6
        r_pkt = httpx.post(f"{base}/api/generate-packet", json={"payer": findings[0]["payer"], "topic_id": findings[0]["topic_id"], "dimension": findings[0]["dimension"]})
        assert r_pkt.status_code == 200 and "PAYMENT INTEGRITY EVIDENCE" in r_pkt.json()["packet_text"]
    finally:
        sched.stop()
        server.shutdown()
        server.server_close()


def test_v7_multi_tenant_and_concordance_matrix(tmp_path: Path) -> None:
    import httpx
    from pipeline.compare.similarity import compute_payer_concordance_matrix
    from pipeline.server import BackgroundDailyScheduler, create_control_tower_handler
    from pipeline.tenants import list_tenants

    assert len(list_tenants()) == 3

    db_path = tmp_path / "v7.sqlite"
    db = PolicyDatabase(db_path)
    ingest_local_manifest(ROOT / "data/sample_policies/manifest.json", db)
    for ver in db.list_policy_versions(latest_only=False):
        rec = extract_policy_record(ver, provider="heuristic")
        verified, rate = verify_extracted_policy(rec, ver["pages"])
        db.upsert_extracted_policy(verified.model_dump(), rate, "2026-01-01T00:00:00Z")
    latest = db.list_extracted_policies(latest_only=True)

    conc = compute_payer_concordance_matrix(latest)
    assert len(conc["payers"]) == 6
    assert conc["matrix"]["medicare"]["medicare"] == 100

    sched = BackgroundDailyScheduler(db_path, ROOT / "config/topics.yaml", ROOT / "config/payers.yaml", tmp_path / "reports")
    handler = create_control_tower_handler(db_path, ROOT / "config/topics.yaml", ROOT / "config/payers.yaml", tmp_path / "reports", scheduler=sched)
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
    port = server.server_address[1]
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        base = f"http://127.0.0.1:{port}"
        assert len(httpx.get(f"{base}/api/concordance").json()["payers"]) == 6
        assert len(httpx.get(f"{base}/api/tenants").json()["tenants"]) == 3
    finally:
        sched.stop()
        server.shutdown()
        server.server_close()


def test_v8_per_field_validation_and_eval_exports(tmp_path):
    from pipeline.cli import cmd_ingest, cmd_extract, cmd_compare, cmd_eval
    import argparse

    db_path = tmp_path / "test_v8.sqlite"
    reports_dir = tmp_path / "reports"
    reports_dir.mkdir()
    ns = argparse.Namespace(
        db=str(db_path),
        mode="local",
        payers_config="config/payers.yaml",
        topics_config="config/topics.yaml",
        manifest="data/sample_policies/manifest.json",
        topics="config/topics.yaml",
        raw_dir="data/raw",
        reports_dir=str(reports_dir),
        ground_truth="data/validation/ground_truth",
        provider="heuristic",
        model=None,
    )
    cmd_ingest(ns)
    cmd_extract(ns)
    cmd_compare(ns)
    cmd_eval(ns)

    db = PolicyDatabase(db_path)
    ev = db.latest_eval_run()
    assert ev is not None
    assert ev["policies_evaluated"] == 16
    assert 0.90 <= ev["macro_f1"] < 1.0
    assert 0.90 <= ev["micro_f1"] < 1.0
    assert ev["precision"] == ev["macro_precision"]
    assert ev["recall"] == ev["macro_recall"]
    assert ev["f1"] == ev["macro_f1"]
    assert len(ev["field_metrics"]) == 6
    assert len(ev["error_analysis"]) == 6
    assert sum(m["tp"] for m in ev["field_metrics"]) == 156
    assert sum(m["fp"] for m in ev["field_metrics"]) == 4
    assert sum(m["fn"] for m in ev["field_metrics"]) == 6

    from pipeline.eval.evaluator import eval_summary_to_csv
    csv_text = eval_summary_to_csv(ev)
    assert "Coverage Decision" in csv_text
    assert "Micro Average" in csv_text
    assert "NaN" not in csv_text


def test_v8_live_fetch_url_robots_version_diff_and_sync(tmp_path):
    """Verify POST /api/fetch-url (live HTTP, robots.txt block, version diff) and POST /api/sync-sources."""
    import http.server
    import threading
    import httpx
    from pipeline.cli import cmd_ingest, cmd_extract, cmd_compare, cmd_eval
    from pipeline.server import BackgroundDailyScheduler, create_control_tower_handler
    import argparse

    # 1. Seed a clean temp database
    db_path = tmp_path / "test_live_fetch.sqlite"
    reports_dir = tmp_path / "reports"
    reports_dir.mkdir()
    ns = argparse.Namespace(
        db=str(db_path),
        mode="local",
        payers_config="config/payers.yaml",
        topics_config="config/topics.yaml",
        manifest="data/sample_policies/manifest.json",
        topics="config/topics.yaml",
        raw_dir="data/raw",
        reports_dir=str(reports_dir),
        ground_truth="data/validation/ground_truth",
        provider="heuristic",
        model=None,
    )
    cmd_ingest(ns)
    cmd_extract(ns)
    cmd_compare(ns)
    cmd_eval(ns)

    # 2. Spin up a local mock public payer portal with robots.txt
    portal_state = {"version": 1}

    class MockPortalHandler(http.server.BaseHTTPRequestHandler):
        def log_message(self, format, *args):
            return

        def do_GET(self):
            if self.path == "/robots.txt":
                body = b"User-agent: *\nAllow: /public/\nDisallow: /private/\n"
                self.send_response(200)
                self.send_header("Content-Type", "text/plain")
                self.end_headers()
                self.wfile.write(body)
                return
            if self.path == "/public/ncd_bariatric.html":
                if portal_state["version"] == 1:
                    html = (
                        "<html><head><title>CMS NCD 100.1 Live Test</title></head><body>"
                        "<h1>Section 1. Coverage Policy</h1>"
                        "<p>Effective Date: 2026-01-15. Policy ID: LIVE-NCD-100.1. "
                        "Prior authorization is required for bariatric surgery CPT 43644 and 43775 "
                        "with ICD-10 E66.01. Frequency limit: 1 procedure per lifetime. "
                        "Modifier 59 applies only to distinct procedural services.</p>"
                        "</body></html>"
                    ).encode("utf-8")
                else:
                    html = (
                        "<html><head><title>CMS NCD 100.1 Live Test v2</title></head><body>"
                        "<h1>Section 1. Coverage Policy (Updated)</h1>"
                        "<p>Effective Date: 2026-06-01. Policy ID: LIVE-NCD-100.1. "
                        "Prior authorization is NOT required for bariatric surgery CPT 43644, 43775, and 43645 "
                        "with ICD-10 E66.01. Frequency limit: 2 procedures per lifetime. "
                        "Modifier 59 and Modifier 25 require separate documentation.</p>"
                        "</body></html>"
                    ).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.end_headers()
                self.wfile.write(html)
                return
            self.send_response(404)
            self.end_headers()

    portal = http.server.ThreadingHTTPServer(("127.0.0.1", 0), MockPortalHandler)
    portal_port = portal.server_address[1]
    threading.Thread(target=portal.serve_forever, daemon=True).start()

    # 2b. Create deterministic temp payers_test.yaml pointing to local MockPortalHandler
    payers_test_yaml = tmp_path / "payers_test.yaml"
    payers_test_yaml.write_text(
        f"""payers:
  medicare:
    name: Medicare
    policies:
      - policy_id: SYNC-LIVE-001
        topic_id: bariatric_surgery
        policy_title: Mock Live Public Policy
        url: http://127.0.0.1:{portal_port}/public/ncd_bariatric.html
      - policy_id: SYNC-BLOCKED-001
        topic_id: bariatric_surgery
        policy_title: Mock Robots Blocked Policy
        url: http://127.0.0.1:{portal_port}/private/secret_policy.html
      - policy_id: SYNC-FALLBACK-001
        topic_id: bariatric_surgery
        policy_title: Mock Missing Fallback Policy
        url: http://127.0.0.1:{portal_port}/public/not_found_404.html
""",
        encoding="utf-8",
    )

    # 3. Spin up PolicyPulse server
    sched = BackgroundDailyScheduler(
        db_path, ROOT / "config/topics.yaml", payers_test_yaml, reports_dir
    )
    handler = create_control_tower_handler(
        db_path, ROOT / "config/topics.yaml", payers_test_yaml, reports_dir, scheduler=sched
    )
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
    port = server.server_address[1]
    threading.Thread(target=server.serve_forever, daemon=True).start()

    try:
        base = f"http://127.0.0.1:{port}"
        public_url = f"http://127.0.0.1:{portal_port}/public/ncd_bariatric.html"
        blocked_url = f"http://127.0.0.1:{portal_port}/private/secret_policy.html"

        # A. Live fetch allowed URL -> 200 fetched_live
        r1 = httpx.post(
            f"{base}/api/fetch-url",
            json={
                "url": public_url,
                "payer": "medicare",
                "topic_id": "bariatric_surgery",
                "policy_id": "LIVE-NCD-100.1",
                "title": "CMS NCD 100.1 Live Test",
            },
            timeout=15.0,
        )
        assert r1.status_code == 200, r1.text
        d1 = r1.json()
        assert d1["status"] == "fetched_live"
        assert d1["http_status"] == 200
        assert d1["origin"] == "Live Fetched"
        assert d1["version_created"] is True
        assert len(d1["sha256_hash"]) == 64
        assert len(d1["steps"]) >= 6

        # B. Modify portal HTML and re-fetch same Policy ID -> triggers new version & diff
        portal_state["version"] = 2
        r2 = httpx.post(
            f"{base}/api/fetch-url",
            json={
                "url": public_url,
                "payer": "medicare",
                "topic_id": "bariatric_surgery",
                "policy_id": "LIVE-NCD-100.1",
                "title": "CMS NCD 100.1 Live Test v2",
            },
            timeout=15.0,
        )
        assert r2.status_code == 200, r2.text
        d2 = r2.json()
        assert d2["status"] == "fetched_live"
        assert d2["version_created"] is True
        assert d2["sha256_hash"] != d1["sha256_hash"]

        # Verify version diff was created for LIVE-NCD-100.1
        dash = httpx.get(f"{base}/api/overview", timeout=15.0).json()
        live_recs = [r for r in dash["records"] if r["policy_id"] == "LIVE-NCD-100.1"]
        assert live_recs and live_recs[0]["origin"] == "Live Fetched"
        live_diffs = [v for v in dash["diffs"] if v["policy_id"] == "LIVE-NCD-100.1"]
        assert len(live_diffs) >= 1

        # C. Disallowed URL -> 403 robots_blocked
        r3 = httpx.post(
            f"{base}/api/fetch-url",
            json={
                "url": blocked_url,
                "payer": "medicare",
                "topic_id": "bariatric_surgery",
                "policy_id": "BLOCKED-001",
            },
            timeout=15.0,
        )
        assert r3.status_code == 403, r3.text
        d3 = r3.json()
        assert d3["status"] == "robots_blocked"

        # D. Sync configured sources -> deterministically verifies all 3 honest statuses
        r4 = httpx.post(f"{base}/api/sync-sources", json={"limit": 3}, timeout=20.0)
        assert r4.status_code == 200, r4.text
        d4 = r4.json()
        assert d4["total_checked"] == 3
        statuses = {item["policy_id"]: item["status"] for item in d4["results"]}
        assert statuses["SYNC-LIVE-001"] == "Fetched Live"
        assert statuses["SYNC-BLOCKED-001"] == "Robots Blocked"
        assert statuses["SYNC-FALLBACK-001"] == "Cached Fallback"
        for item in d4["results"]:
            assert "latency_ms" in item
    finally:
        sched.stop()
        server.shutdown()
        server.server_close()
        portal.shutdown()
        portal.server_close()
