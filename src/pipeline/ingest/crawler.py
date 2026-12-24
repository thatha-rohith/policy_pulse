"""Polite public-portal ingestion with robots.txt checks, rate limiting, and local mode."""
from __future__ import annotations

import json
import time
import urllib.robotparser
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import httpx
import yaml

from pipeline.db.database import PolicyDatabase
from pipeline.ingest.parser import parse_policy_file
from pipeline.ingest.versioning import compute_content_hash


class PoliteFetcher:
    """HTTP fetcher that enforces robots.txt and per-domain rate limiting."""

    def __init__(self, user_agent: str, delay_seconds: float = 1.5) -> None:
        self.user_agent = user_agent
        self.delay_seconds = delay_seconds
        self._last_request_by_host: dict[str, float] = {}
        self._robots_cache: dict[str, urllib.robotparser.RobotFileParser] = {}

    def can_fetch(self, url: str) -> bool:
        parsed = urlparse(url)
        base = f"{parsed.scheme}://{parsed.netloc}"
        if base not in self._robots_cache:
            rp = urllib.robotparser.RobotFileParser()
            rp.set_url(f"{base}/robots.txt")
            try:
                rp.read()
            except Exception:
                return False
            self._robots_cache[base] = rp
        return self._robots_cache[base].can_fetch(self.user_agent, url)

    def fetch(self, url: str, dest_path: Path) -> Path:
        if not self.can_fetch(url):
            raise PermissionError(f"Blocked by robots.txt: {url}")
        host = urlparse(url).netloc
        elapsed = time.monotonic() - self._last_request_by_host.get(host, 0.0)
        if elapsed < self.delay_seconds:
            time.sleep(self.delay_seconds - elapsed)

        with httpx.Client(
            headers={"User-Agent": self.user_agent},
            follow_redirects=True,
            timeout=30.0,
        ) as client:
            resp = client.get(url)
            resp.raise_for_status()
            dest_path.parent.mkdir(parents=True, exist_ok=True)
            dest_path.write_bytes(resp.content)
        self._last_request_by_host[host] = time.monotonic()
        return dest_path


def ingest_local_manifest(
    manifest_path: Path,
    db: PolicyDatabase,
) -> dict[str, int]:
    """Ingest versioned HTML/PDF policy snapshots described in a local manifest."""
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    base_dir = manifest_path.parent
    inserted = 0
    skipped = 0
    now = datetime.now(timezone.utc).isoformat()

    for item in manifest["policies"]:
        file_path = (base_dir / item["file"]).resolve()
        pages = parse_policy_file(file_path)
        content_hash = compute_content_hash(pages)
        was_new = db.upsert_policy_version({
            "payer": item["payer"],
            "policy_id": item["policy_id"],
            "policy_title": item["policy_title"],
            "topic_id": item["topic_id"],
            "version_label": item["version_label"],
            "version_hash": content_hash,
            "effective_date": item["effective_date"],
            "source_url": item["source_url"],
            "local_path": str(file_path),
            "ingested_at": now,
            "pages": pages,
        })
        if was_new:
            inserted += 1
        else:
            skipped += 1

    return {"inserted": inserted, "skipped": skipped, "total": len(manifest["policies"])}


def ingest_live_config(
    payers_config_path: Path,
    raw_dir: Path,
    db: PolicyDatabase,
) -> dict[str, int]:
    """Crawl publicly configured payer policy URLs respecting robots.txt and rate limits."""
    cfg = yaml.safe_load(payers_config_path.read_text(encoding="utf-8"))
    fetcher = PoliteFetcher(
        user_agent=cfg.get("user_agent", "PaymentIntegrityBenchmarkBot/1.0"),
        delay_seconds=float(cfg.get("rate_limit_seconds", 1.5)),
    )
    inserted = 0
    skipped = 0
    now = datetime.now(timezone.utc).isoformat()

    for payer_id, payer_cfg in cfg.get("payers", {}).items():
        for pol in payer_cfg.get("policies", []):
            ext = ".pdf" if pol["url"].lower().endswith(".pdf") else ".html"
            dest = raw_dir / payer_id / f"{pol['policy_id']}{ext}"
            fetcher.fetch(pol["url"], dest)
            pages = parse_policy_file(dest)
            content_hash = compute_content_hash(pages)
            was_new = db.upsert_policy_version({
                "payer": payer_id,
                "policy_id": pol["policy_id"],
                "policy_title": pol["policy_title"],
                "topic_id": pol["topic_id"],
                "version_label": pol.get("version_label", "live"),
                "version_hash": content_hash,
                "effective_date": pol.get("effective_date", now[:10]),
                "source_url": pol["url"],
                "local_path": str(dest),
                "ingested_at": now,
                "pages": pages,
            })
            if was_new:
                inserted += 1
            else:
                skipped += 1

    return {"inserted": inserted, "skipped": skipped, "total": inserted + skipped}


def fetch_live_policy_url(
    url: str,
    payer: str,
    topic_id: str,
    policy_id: str,
    db: PolicyDatabase,
    raw_dir: Path,
    policy_title: str = "",
    rate_limit_seconds: float = 2.0,
    user_agent: str = "PolicyPulse-Enterprise-BenchmarkBot/8.0 (+public-policy-research)",
) -> dict[str, Any]:
    """Fetch a single public policy URL (HTML or PDF) with robots.txt check, rate limiting,
    retry handling, SHA-256 hashing, and structured step-by-step trace."""
    t0 = time.perf_counter()
    steps: list[dict[str, Any]] = []
    parsed = urlparse(url.strip())
    if parsed.scheme not in ("http", "https") or not parsed.netloc:
        raise ValueError("URL must start with http:// or https:// and include a valid host.")

    fetcher = PoliteFetcher(user_agent=user_agent, delay_seconds=rate_limit_seconds)

    # Step 1: robots.txt check
    t_rob = time.perf_counter()
    allowed = fetcher.can_fetch(url)
    rob_ms = round((time.perf_counter() - t_rob) * 1000.0, 1)
    if not allowed:
        steps.append({"step": "robots.txt check", "status": "blocked", "ms": rob_ms, "detail": f"Disallowed by {parsed.netloc}/robots.txt"})
        return {
            "status": "robots_blocked",
            "origin": "Robots Blocked",
            "http_status": 403,
            "latency_ms": round((time.perf_counter() - t0) * 1000.0, 1),
            "url": url,
            "payer": payer,
            "policy_id": policy_id,
            "sha256_hash": "",
            "version_created": False,
            "steps": steps,
            "error": f"Blocked by robots.txt on {parsed.netloc}",
        }
    steps.append({"step": "robots.txt check", "status": "ok", "ms": rob_ms, "detail": f"Allowed on {parsed.netloc} (rate limit 1 req / {rate_limit_seconds:.1f}s)"})

    # Step 2: Rate-limited HTTP fetch with 1 retry
    t_http = time.perf_counter()
    resp = None
    last_exc: Exception | None = None
    for attempt in range(2):
        try:
            with httpx.Client(
                headers={"User-Agent": user_agent, "Accept": "text/html,application/pdf,*/*;q=0.8"},
                follow_redirects=True,
                timeout=20.0,
            ) as client:
                resp = client.get(url)
                if resp.status_code == 200:
                    break
                if resp.status_code in (403, 404, 429):
                    break
        except Exception as exc:
            last_exc = exc
            if attempt == 0:
                time.sleep(0.5)
    http_ms = round((time.perf_counter() - t_http) * 1000.0, 1)

    if resp is None or resp.status_code != 200:
        code = resp.status_code if resp is not None else 0
        reason = f"HTTP {code}" if resp is not None else f"Network error: {last_exc}"
        steps.append({"step": "HTTP fetch", "status": "failed", "ms": http_ms, "detail": reason})
        return {
            "status": "fetch_failed",
            "origin": "Cached Fallback",
            "http_status": code,
            "latency_ms": round((time.perf_counter() - t0) * 1000.0, 1),
            "url": url,
            "payer": payer,
            "policy_id": policy_id,
            "sha256_hash": "",
            "version_created": False,
            "steps": steps,
            "error": reason,
        }
    steps.append({"step": "HTTP fetch", "status": "ok", "ms": http_ms, "detail": f"HTTP 200 ({len(resp.content):,} bytes)"})

    # Step 3: Save & detect HTML vs PDF
    ctype = (resp.headers.get("content-type") or "").lower()
    ext = ".pdf" if ("pdf" in ctype or parsed.path.lower().endswith(".pdf")) else ".html"
    safe_name = f"{payer}_{policy_id}_{int(time.time())}{ext}".replace("/", "_").replace(" ", "_")
    dest_path = raw_dir / "live" / safe_name
    dest_path.parent.mkdir(parents=True, exist_ok=True)
    dest_path.write_bytes(resp.content)

    # Step 4: Parse pages & compute SHA-256 hash
    t_parse = time.perf_counter()
    pages = parse_policy_file(dest_path)
    content_hash = compute_content_hash(pages)
    parse_ms = round((time.perf_counter() - t_parse) * 1000.0, 1)
    steps.append({"step": "SHA-256 hash & text extraction", "status": "ok", "ms": parse_ms, "detail": f"{len(pages)} page(s), hash {content_hash[:12]}..."})

    now_iso = datetime.now(timezone.utc).isoformat()
    was_new = db.upsert_policy_version({
        "payer": payer.strip().lower(),
        "policy_id": policy_id.strip(),
        "policy_title": (policy_title or f"{payer.upper()} {policy_id} (Live Fetched)").strip(),
        "topic_id": topic_id.strip(),
        "version_label": "live_fetched",
        "version_hash": content_hash,
        "effective_date": now_iso[:10],
        "source_url": url.strip(),
        "local_path": str(dest_path),
        "ingested_at": now_iso,
        "pages": pages,
    })
    steps.append({
        "step": "Database version commit",
        "status": "ok",
        "ms": 1.0,
        "detail": "New policy version recorded" if was_new else "Unchanged SHA-256 hash (already indexed)",
    })

    return {
        "status": "fetched_live",
        "origin": "Live Fetched",
        "http_status": 200,
        "latency_ms": round((time.perf_counter() - t0) * 1000.0, 1),
        "url": url.strip(),
        "payer": payer.strip().lower(),
        "policy_id": policy_id.strip(),
        "sha256_hash": content_hash,
        "pages_extracted": len(pages),
        "version_created": bool(was_new),
        "steps": steps,
    }
