"""Scheduled downloader for fetching public policy documents from official payer websites.

Features:
- Enforces robots.txt and per-domain rate limiting via PoliteFetcher.
- Retries transient HTTP failures with exponential backoff.
- Tracks SHA-256 content hashes in SQLite so unchanged policies are skipped.
- Automatically triggers extract -> compare -> dashboard export when updates arrive.
- Logs every run to SQLite (`schedule_runs`) and `logs/scheduler.log`.
- Runs either once (`--once`, for cron / Windows Task Scheduler / GitHub Actions) or
  continuously (`--interval-hours`, `--interval-seconds`, or `--daily-at HH:MM`).
"""
from __future__ import annotations

import logging
import signal
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable

import yaml

from pipeline.compare.variation_engine import compute_variations
from pipeline.dashboard_export import export_static_html_dashboard
from pipeline.db.database import PolicyDatabase
from pipeline.extract.llm_extractor import extract_policy_record
from pipeline.extract.verifier import verify_extracted_policy
from pipeline.ingest.crawler import PoliteFetcher
from pipeline.ingest.parser import parse_policy_file
from pipeline.ingest.versioning import compute_content_hash, compute_policy_diff
from pipeline.normalize.aligner import align_policy_to_topic, load_topics_config


def _get_logger(log_path: Path) -> logging.Logger:
    log_path.parent.mkdir(parents=True, exist_ok=True)
    logger = logging.getLogger("policy_scheduler")
    logger.setLevel(logging.INFO)
    if not logger.handlers:
        fmt = logging.Formatter("%(asctime)s [%(levelname)s] %(message)s")
        fh = logging.FileHandler(log_path, encoding="utf-8")
        fh.setFormatter(fmt)
        sh = logging.StreamHandler()
        sh.setFormatter(fmt)
        logger.addHandler(fh)
        logger.addHandler(sh)
    return logger


def _fetch_with_retries(
    fetcher: PoliteFetcher,
    url: str,
    dest: Path,
    max_retries: int = 3,
    backoff_seconds: float = 1.0,
) -> Path:
    last_exc: Exception | None = None
    for attempt in range(1, max_retries + 1):
        try:
            return fetcher.fetch(url, dest)
        except PermissionError:
            # Never retry robots.txt blocks
            raise
        except Exception as exc:
            last_exc = exc
            if attempt < max_retries:
                time.sleep(backoff_seconds * (2 ** (attempt - 1)))
    assert last_exc is not None
    raise last_exc


def _trigger_downstream_pipeline(
    db: PolicyDatabase,
    topics_config_path: Path,
    reports_dir: Path,
    provider: str = "heuristic",
    model_name: str | None = None,
) -> None:
    topics_cfg = load_topics_config(topics_config_path)
    versions = db.list_policy_versions(latest_only=False)
    now = datetime.now(timezone.utc).isoformat()

    extracted_by_policy: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for ver in versions:
        record = extract_policy_record(ver, provider=provider, model_name=model_name)
        verified_record, rate = verify_extracted_policy(record, ver["pages"])
        rec_dict = verified_record.model_dump()
        rec_dict["topic_id"] = align_policy_to_topic(rec_dict, topics_cfg)
        db.upsert_extracted_policy(rec_dict, rate, now)
        extracted_by_policy.setdefault((ver["payer"], ver["policy_id"]), []).append(rec_dict)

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

    latest_records = db.list_extracted_policies(latest_only=True)
    findings = compute_variations(latest_records, topics_cfg, baseline_payer="medicare")
    db.replace_variation_findings(findings, now)
    export_static_html_dashboard(db, reports_dir / "benchmarking_dashboard.html")


def run_download_cycle(
    payers_config_path: Path,
    raw_dir: Path,
    db: PolicyDatabase,
    topics_config_path: Path,
    reports_dir: Path,
    run_pipeline_on_update: bool = True,
    provider: str = "heuristic",
    model_name: str | None = None,
    log_path: Path = Path("logs/scheduler.log"),
) -> dict[str, Any]:
    """Execute one scheduled download cycle across all official URLs in payers.yaml."""
    logger = _get_logger(log_path)
    started_at = datetime.now(timezone.utc).isoformat()
    cfg = yaml.safe_load(payers_config_path.read_text(encoding="utf-8"))

    fetcher = PoliteFetcher(
        user_agent=cfg.get("user_agent", "PaymentIntegrityBenchmarkBot/1.0"),
        delay_seconds=float(cfg.get("rate_limit_seconds", 1.5)),
    )

    inserted = 0
    skipped = 0
    blocked = 0
    errors = 0
    details: list[dict[str, Any]] = []

    for payer_id, payer_cfg in cfg.get("payers", {}).items():
        for pol in payer_cfg.get("policies", []):
            url = pol["url"]
            policy_id = pol["policy_id"]
            ext = ".pdf" if url.lower().endswith(".pdf") else ".html"
            stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
            dest = raw_dir / payer_id / policy_id / f"{stamp}{ext}"

            try:
                _fetch_with_retries(fetcher, url, dest)
                pages = parse_policy_file(dest)
                content_hash = compute_content_hash(pages)
                now_iso = datetime.now(timezone.utc).isoformat()
                was_new = db.upsert_policy_version({
                    "payer": payer_id,
                    "policy_id": policy_id,
                    "policy_title": pol["policy_title"],
                    "topic_id": pol["topic_id"],
                    "version_label": pol.get("version_label", f"live-{stamp[:8]}"),
                    "version_hash": content_hash,
                    "effective_date": pol.get("effective_date", now_iso[:10]),
                    "source_url": url,
                    "local_path": str(dest),
                    "ingested_at": now_iso,
                    "pages": pages,
                })
                if was_new:
                    inserted += 1
                    status = "downloaded_new_version"
                    logger.info("NEW VERSION: %s/%s (%s)", payer_id, policy_id, content_hash[:10])
                else:
                    skipped += 1
                    status = "unchanged"
                    # Remove duplicate file snapshot to keep disk clean
                    dest.unlink(missing_ok=True)
                    logger.info("UNCHANGED: %s/%s", payer_id, policy_id)
                details.append({"payer": payer_id, "policy_id": policy_id, "url": url, "status": status})
            except PermissionError as exc:
                blocked += 1
                logger.warning("ROBOTS BLOCKED: %s/%s — %s", payer_id, policy_id, exc)
                details.append({"payer": payer_id, "policy_id": policy_id, "url": url, "status": "robots_blocked", "error": str(exc)})
            except Exception as exc:
                errors += 1
                logger.error("DOWNLOAD ERROR: %s/%s — %s", payer_id, policy_id, exc)
                details.append({"payer": payer_id, "policy_id": policy_id, "url": url, "status": "error", "error": str(exc)})

    pipeline_triggered = False
    if run_pipeline_on_update and inserted > 0:
        logger.info("Detected %d new/updated policy version(s); running downstream pipeline...", inserted)
        _trigger_downstream_pipeline(
            db=db,
            topics_config_path=topics_config_path,
            reports_dir=reports_dir,
            provider=provider,
            model_name=model_name,
        )
        pipeline_triggered = True

    finished_at = datetime.now(timezone.utc).isoformat()
    summary = {
        "started_at": started_at,
        "finished_at": finished_at,
        "mode": "scheduled_live",
        "inserted": inserted,
        "skipped": skipped,
        "blocked": blocked,
        "errors": errors,
        "pipeline_triggered": pipeline_triggered,
        "details": details,
    }
    db.record_schedule_run(summary)
    return summary


def seconds_until_daily_time(daily_at: str, now: datetime | None = None) -> float:
    """Return seconds from `now` until the next occurrence of HH:MM (24-hour local time)."""
    hour_str, min_str = daily_at.strip().split(":")
    hour, minute = int(hour_str), int(min_str)
    if not (0 <= hour <= 23 and 0 <= minute <= 59):
        raise ValueError(f"Invalid --daily-at time: {daily_at} (expected HH:MM in 24-hour format)")
    current = now or datetime.now()
    target = current.replace(hour=hour, minute=minute, second=0, microsecond=0)
    if target <= current:
        target += timedelta(days=1)
    return (target - current).total_seconds()


def run_scheduler_loop(
    payers_config_path: Path,
    raw_dir: Path,
    db: PolicyDatabase,
    topics_config_path: Path,
    reports_dir: Path,
    interval_seconds: float | None = None,
    daily_at: str | None = None,
    once: bool = False,
    max_runs: int | None = None,
    run_pipeline_on_update: bool = True,
    provider: str = "heuristic",
    model_name: str | None = None,
    log_path: Path = Path("logs/scheduler.log"),
    on_cycle_complete: Callable[[int, dict[str, Any]], None] | None = None,
) -> list[dict[str, Any]]:
    """Run scheduled download cycles until interrupted or `max_runs` is reached."""
    logger = _get_logger(log_path)
    stop_flag = {"stop": False}

    def _handle_stop(signum: int, _frame: Any) -> None:
        logger.info("Received signal %s; stopping scheduler after current cycle.", signum)
        stop_flag["stop"] = True

    try:
        signal.signal(signal.SIGINT, _handle_stop)
        signal.signal(signal.SIGTERM, _handle_stop)
    except ValueError:
        # Running inside a non-main thread (e.g. unit tests)
        pass

    results: list[dict[str, Any]] = []
    run_count = 0

    while not stop_flag["stop"]:
        if daily_at and not once and run_count == 0 and interval_seconds is None:
            wait_s = seconds_until_daily_time(daily_at)
            logger.info("Waiting %.1f seconds until scheduled daily run at %s...", wait_s, daily_at)
            time.sleep(wait_s)
            if stop_flag["stop"]:
                break

        run_count += 1
        summary = run_download_cycle(
            payers_config_path=payers_config_path,
            raw_dir=raw_dir,
            db=db,
            topics_config_path=topics_config_path,
            reports_dir=reports_dir,
            run_pipeline_on_update=run_pipeline_on_update,
            provider=provider,
            model_name=model_name,
            log_path=log_path,
        )
        results.append(summary)
        if on_cycle_complete:
            on_cycle_complete(run_count, summary)

        if once or (max_runs is not None and run_count >= max_runs):
            break

        sleep_s = seconds_until_daily_time(daily_at) if daily_at else float(interval_seconds or 86400.0)
        logger.info("Next scheduled download in %.1f seconds.", sleep_s)
        deadline = time.monotonic() + sleep_s
        while time.monotonic() < deadline and not stop_flag["stop"]:
            time.sleep(min(0.5, max(0.0, deadline - time.monotonic())))

    return results
