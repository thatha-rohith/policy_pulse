"""PolicyPulse AI — Re-runnable CLI entrypoint for the Policy Benchmarking Pipeline."""
from __future__ import annotations

import argparse
import json
from datetime import datetime, timezone
from pathlib import Path

from pipeline.compare.variation_engine import compute_variations, export_findings_csv
from pipeline.dashboard_export import export_static_html_dashboard
from pipeline.db.database import PolicyDatabase
from pipeline.eval.evaluator import evaluate_against_ground_truth
from pipeline.extract.llm_extractor import extract_policy_record
from pipeline.extract.verifier import verify_extracted_policy
from pipeline.ingest.crawler import ingest_live_config, ingest_local_manifest
from pipeline.ingest.discovery import discover_public_policies_live, register_discovered_policy
from pipeline.ingest.scheduler import run_scheduler_loop
from pipeline.ingest.versioning import compute_policy_diff
from pipeline.normalize.aligner import align_policy_to_topic, load_topics_config


DEFAULT_DB = Path("data/db/policies.sqlite")
DEFAULT_MANIFEST = Path("data/sample_policies/manifest.json")
DEFAULT_PAYERS_CFG = Path("config/payers.yaml")
DEFAULT_TOPICS_CFG = Path("config/topics.yaml")
DEFAULT_GT_DIR = Path("data/validation/ground_truth")
DEFAULT_REPORTS_DIR = Path("reports")


def cmd_ingest(args: argparse.Namespace) -> None:
    db = PolicyDatabase(args.db)
    if args.mode == "live":
        stats = ingest_live_config(Path(args.payers_config), Path("data/raw/live"), db)
    else:
        stats = ingest_local_manifest(Path(args.manifest), db)
    print(f"[ingest] mode={args.mode} inserted={stats['inserted']} skipped={stats['skipped']} total={stats['total']}")


def cmd_discover(args: argparse.Namespace) -> None:
    links = discover_public_policies_live(
        portal_url=args.portal_url,
        keywords=[k.strip() for k in args.keywords.split(",") if k.strip()],
        limit=args.limit,
    )
    added = 0
    for idx, item in enumerate(links, start=1):
        print(f"  [{idx}] {item['title']} -> {item['url']}")
        if args.register:
            ok = register_discovered_policy(
                payers_config_path=Path(args.payers_config),
                payer=args.payer,
                policy_id=f"{args.payer.upper()}-DISC-{idx:03d}",
                policy_title=item["title"],
                topic_id=args.topic_id,
                url=item["url"],
            )
            added += int(ok)
    print(f"[discover] found={len(links)} registered={added}")


def cmd_extract(args: argparse.Namespace) -> None:
    db = PolicyDatabase(args.db)
    topics_cfg = load_topics_config(Path(args.topics_config))
    versions = db.list_policy_versions(latest_only=False)
    now = datetime.now(timezone.utc).isoformat()

    extracted_by_policy: dict[tuple[str, str], list[dict]] = {}
    for ver in versions:
        record = extract_policy_record(ver, provider=args.provider, model_name=args.model)
        verified_record, rate = verify_extracted_policy(record, ver["pages"])
        rec_dict = verified_record.model_dump()
        rec_dict["topic_id"] = align_policy_to_topic(rec_dict, topics_cfg)
        db.upsert_extracted_policy(rec_dict, rate, now)
        extracted_by_policy.setdefault((ver["payer"], ver["policy_id"]), []).append(rec_dict)

    diffs_written = 0
    for (payer, policy_id), ver_list in extracted_by_policy.items():
        if len(ver_list) < 2:
            continue
        ver_list.sort(key=lambda r: r["effective_date"])
        for prev_rec, curr_rec in zip(ver_list[:-1], ver_list[1:]):
            changes = compute_policy_diff(prev_rec, curr_rec)
            db.upsert_version_diff({
                "payer": payer,
                "policy_id": policy_id,
                "topic_id": curr_rec["topic_id"],
                "from_version_hash": prev_rec["version_hash"],
                "to_version_hash": curr_rec["version_hash"],
                "from_effective_date": prev_rec["effective_date"],
                "to_effective_date": curr_rec["effective_date"],
                "changes": changes,
                "created_at": now,
            })
            diffs_written += 1

    print(f"[extract] provider={args.provider} extracted={len(versions)} version_diffs={diffs_written}")


def cmd_compare(args: argparse.Namespace) -> None:
    db = PolicyDatabase(args.db)
    topics_cfg = load_topics_config(Path(args.topics_config))
    latest_records = db.list_extracted_policies(latest_only=True)
    findings = compute_variations(latest_records, topics_cfg, baseline_payer="medicare")
    now = datetime.now(timezone.utc).isoformat()
    db.replace_variation_findings(findings, now)
    csv_path = export_findings_csv(findings, Path(args.reports_dir) / "audit_leads.csv")
    print(f"[compare] policies={len(latest_records)} variation_findings={len(findings)} csv={csv_path}")


def cmd_eval(args: argparse.Namespace) -> None:
    db = PolicyDatabase(args.db)
    latest_records = db.list_extracted_policies(latest_only=True)
    summary = evaluate_against_ground_truth(latest_records, Path(args.ground_truth))
    db.record_eval_run(summary)
    out_path = Path(args.reports_dir) / "eval_summary.json"
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(
        f"[eval] policies={summary['policies_evaluated']} "
        f"precision={summary['macro_precision']:.2%} "
        f"recall={summary['macro_recall']:.2%} "
        f"f1={summary['macro_f1']:.2%} "
        f"citation_grounding={summary['citation_grounding_rate']:.2%}"
    )


def cmd_export_dashboard(args: argparse.Namespace) -> None:
    db = PolicyDatabase(args.db)
    out_path = Path(args.reports_dir) / "benchmarking_dashboard.html"
    export_static_html_dashboard(db, out_path)
    print(f"[dashboard] exported static report to {out_path}")


def cmd_schedule(args: argparse.Namespace) -> None:
    db = PolicyDatabase(args.db)
    interval_sec = args.interval_seconds
    if args.interval_hours is not None:
        interval_sec = args.interval_hours * 3600.0
    results = run_scheduler_loop(
        payers_config_path=Path(args.payers_config),
        raw_dir=Path(args.raw_dir),
        db=db,
        topics_config_path=Path(args.topics_config),
        reports_dir=Path(args.reports_dir),
        interval_seconds=interval_sec,
        daily_at=args.daily_at,
        once=args.once,
        max_runs=args.max_runs,
        run_pipeline_on_update=args.run_pipeline,
        provider=args.provider,
        model_name=args.model,
    )
    last = results[-1] if results else {}
    print(
        f"[schedule] cycles={len(results)} last_inserted={last.get('inserted', 0)} "
        f"last_skipped={last.get('skipped', 0)} blocked={last.get('blocked', 0)} "
        f"errors={last.get('errors', 0)}"
    )


def cmd_serve(args: argparse.Namespace) -> None:
    from pipeline.server import run_control_tower_server
    run_control_tower_server(
        db_path=Path(args.db),
        topics_config=Path(args.topics_config),
        payers_config=Path(args.payers_config),
        reports_dir=Path(args.reports_dir),
        host=args.host,
        port=args.port,
        open_browser=not args.no_browser,
    )


def cmd_run_all(args: argparse.Namespace) -> None:
    cmd_ingest(args)
    cmd_extract(args)
    cmd_compare(args)
    cmd_eval(args)
    cmd_export_dashboard(args)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="policy-pipeline",
        description="PolicyPulse AI — Payment Integrity Policy Benchmarking Platform CLI",
    )
    parser.add_argument("--db", default=str(DEFAULT_DB), help="Path to SQLite database.")
    parser.add_argument("--topics-config", default=str(DEFAULT_TOPICS_CFG))
    parser.add_argument("--reports-dir", default=str(DEFAULT_REPORTS_DIR))
    sub = parser.add_subparsers(dest="command", required=True)

    p_ing = sub.add_parser("ingest", help="Ingest policy documents and track versions.")
    p_ing.add_argument("--mode", choices=["local", "live"], default="local")
    p_ing.add_argument("--manifest", default=str(DEFAULT_MANIFEST))
    p_ing.add_argument("--payers-config", default=str(DEFAULT_PAYERS_CFG))
    p_ing.set_defaults(func=cmd_ingest)

    p_disc = sub.add_parser("discover", help="Discover public policy PDF/HTML URLs from a payer portal.")
    p_disc.add_argument("--portal-url", required=True)
    p_disc.add_argument("--keywords", required=True, help="Comma-separated keywords, e.g. bariatric,sleep")
    p_disc.add_argument("--payer", default="aetna")
    p_disc.add_argument("--topic-id", default="bariatric_surgery")
    p_disc.add_argument("--limit", type=int, default=10)
    p_disc.add_argument("--register", action="store_true", help="Auto-append found URLs to config/payers.yaml")
    p_disc.add_argument("--payers-config", default=str(DEFAULT_PAYERS_CFG))
    p_disc.set_defaults(func=cmd_discover)

    p_ext = sub.add_parser("extract", help="Extract structured records, verify citations, compute diffs.")
    p_ext.add_argument("--provider", choices=["heuristic", "gemini", "ollama"], default="heuristic")
    p_ext.add_argument("--model", default=None)
    p_ext.set_defaults(func=cmd_extract)

    p_cmp = sub.add_parser("compare", help="Benchmark payers against Medicare baseline and export CSV leads.")
    p_cmp.set_defaults(func=cmd_compare)

    p_eval = sub.add_parser("eval", help="Score extraction accuracy against ground-truth validation set.")
    p_eval.add_argument("--ground-truth", default=str(DEFAULT_GT_DIR))
    p_eval.set_defaults(func=cmd_eval)

    p_dash = sub.add_parser("export-dashboard", help="Generate standalone HTML dashboard from SQLite.")
    p_dash.set_defaults(func=cmd_export_dashboard)

    p_sch = sub.add_parser("schedule", help="Schedule automatic downloads from official payer websites.")
    p_sch.add_argument("--payers-config", default=str(DEFAULT_PAYERS_CFG))
    p_sch.add_argument("--raw-dir", default="data/raw/live")
    p_sch.add_argument("--interval-hours", type=float, default=None)
    p_sch.add_argument("--interval-seconds", type=float, default=None)
    p_sch.add_argument("--daily-at", default=None)
    p_sch.add_argument("--once", action="store_true")
    p_sch.add_argument("--max-runs", type=int, default=None)
    p_sch.add_argument("--run-pipeline", action="store_true")
    p_sch.add_argument("--provider", choices=["heuristic", "gemini", "ollama"], default="heuristic")
    p_sch.add_argument("--model", default=None)
    p_sch.set_defaults(func=cmd_schedule)

    p_srv = sub.add_parser("serve", help="Launch PolicyPulse AI Live Control Tower web app (zero extra deps).")
    p_srv.add_argument("--host", default="127.0.0.1")
    p_srv.add_argument("--port", type=int, default=8080)
    p_srv.add_argument("--payers-config", default=str(DEFAULT_PAYERS_CFG))
    p_srv.add_argument("--no-browser", action="store_true")
    p_srv.set_defaults(func=cmd_serve)

    p_all = sub.add_parser("run-all", help="Run ingest -> extract -> compare -> eval -> export-dashboard.")
    p_all.add_argument("--mode", choices=["local", "live"], default="local")
    p_all.add_argument("--manifest", default=str(DEFAULT_MANIFEST))
    p_all.add_argument("--payers-config", default=str(DEFAULT_PAYERS_CFG))
    p_all.add_argument("--provider", choices=["heuristic", "gemini", "ollama"], default="heuristic")
    p_all.add_argument("--model", default=None)
    p_all.add_argument("--ground-truth", default=str(DEFAULT_GT_DIR))
    p_all.set_defaults(func=cmd_run_all)

    return parser


def main() -> None:
    parser = build_parser()
    args = parser.parse_args()
    args.func(args)


if __name__ == "__main__":
    main()
