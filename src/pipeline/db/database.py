"""SQLite storage layer for versioned policies, extractions, diffs, and findings."""
from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from typing import Any


SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS policy_versions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    payer TEXT NOT NULL,
    policy_id TEXT NOT NULL,
    policy_title TEXT NOT NULL,
    topic_id TEXT NOT NULL,
    version_label TEXT NOT NULL,
    version_hash TEXT NOT NULL,
    effective_date TEXT NOT NULL,
    source_url TEXT NOT NULL,
    local_path TEXT NOT NULL,
    ingested_at TEXT NOT NULL,
    pages_json TEXT NOT NULL,
    UNIQUE(payer, policy_id, version_hash)
);

CREATE TABLE IF NOT EXISTS extracted_policies (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    payer TEXT NOT NULL,
    policy_id TEXT NOT NULL,
    topic_id TEXT NOT NULL,
    version_hash TEXT NOT NULL,
    effective_date TEXT NOT NULL,
    extraction_method TEXT NOT NULL,
    model_name TEXT NOT NULL,
    record_json TEXT NOT NULL,
    citation_verification_rate REAL NOT NULL,
    extracted_at TEXT NOT NULL,
    UNIQUE(payer, policy_id, version_hash)
);

CREATE TABLE IF NOT EXISTS version_diffs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    payer TEXT NOT NULL,
    policy_id TEXT NOT NULL,
    topic_id TEXT NOT NULL,
    from_version_hash TEXT NOT NULL,
    to_version_hash TEXT NOT NULL,
    from_effective_date TEXT NOT NULL,
    to_effective_date TEXT NOT NULL,
    diff_json TEXT NOT NULL,
    created_at TEXT NOT NULL,
    UNIQUE(payer, policy_id, from_version_hash, to_version_hash)
);

CREATE TABLE IF NOT EXISTS variation_findings (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    topic_id TEXT NOT NULL,
    topic_name TEXT NOT NULL,
    payer TEXT NOT NULL,
    baseline_payer TEXT NOT NULL,
    dimension TEXT NOT NULL,
    payer_value TEXT NOT NULL,
    baseline_value TEXT NOT NULL,
    severity TEXT NOT NULL,
    severity_score INTEGER NOT NULL,
    audit_hypothesis TEXT NOT NULL,
    payer_citation_json TEXT NOT NULL,
    baseline_citation_json TEXT,
    computed_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS eval_runs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_at TEXT NOT NULL,
    extraction_method TEXT NOT NULL,
    policies_evaluated INTEGER NOT NULL,
    macro_precision REAL NOT NULL,
    macro_recall REAL NOT NULL,
    macro_f1 REAL NOT NULL,
    citation_grounding_rate REAL NOT NULL,
    details_json TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS schedule_runs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    started_at TEXT NOT NULL,
    finished_at TEXT NOT NULL,
    mode TEXT NOT NULL,
    inserted INTEGER NOT NULL,
    skipped INTEGER NOT NULL,
    blocked INTEGER NOT NULL,
    errors INTEGER NOT NULL,
    pipeline_triggered INTEGER NOT NULL,
    details_json TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS scheduler_settings (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    enabled INTEGER NOT NULL DEFAULT 1,
    daily_at TEXT NOT NULL DEFAULT '02:00',
    interval_hours REAL NOT NULL DEFAULT 24.0,
    mode TEXT NOT NULL DEFAULT 'daily',
    provider TEXT NOT NULL DEFAULT 'heuristic',
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS lead_reviews (
    lead_key TEXT PRIMARY KEY,
    status TEXT NOT NULL DEFAULT 'NEW',
    analyst_note TEXT NOT NULL DEFAULT '',
    updated_at TEXT NOT NULL
);
"""


class PolicyDatabase:
    """Thin, zero-dependency SQLite repository for pipeline artifacts."""

    def __init__(self, db_path: str | Path) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._init_schema()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.db_path)
        conn.row_factory = sqlite3.Row
        return conn

    def _init_schema(self) -> None:
        with self._connect() as conn:
            conn.executescript(SCHEMA_SQL)

    def upsert_policy_version(self, row: dict[str, Any]) -> bool:
        """Insert a policy version if its content hash is new. Returns True if inserted."""
        with self._connect() as conn:
            cur = conn.execute(
                """
                INSERT OR IGNORE INTO policy_versions (
                    payer, policy_id, policy_title, topic_id, version_label,
                    version_hash, effective_date, source_url, local_path,
                    ingested_at, pages_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    row["payer"], row["policy_id"], row["policy_title"],
                    row["topic_id"], row["version_label"], row["version_hash"],
                    row["effective_date"], row["source_url"], row["local_path"],
                    row["ingested_at"], json.dumps(row["pages"]),
                ),
            )
            return cur.rowcount > 0

    def list_policy_versions(self, latest_only: bool = False) -> list[dict[str, Any]]:
        query = """
            SELECT * FROM policy_versions
            ORDER BY payer, policy_id, effective_date ASC, id ASC
        """
        with self._connect() as conn:
            rows = [dict(r) for r in conn.execute(query).fetchall()]
        for r in rows:
            r["pages"] = json.loads(r.pop("pages_json"))
        if not latest_only:
            return rows
        latest: dict[tuple[str, str], dict[str, Any]] = {}
        for r in rows:
            latest[(r["payer"], r["policy_id"])] = r
        return list(latest.values())

    def upsert_extracted_policy(
        self,
        record: dict[str, Any],
        citation_verification_rate: float,
        extracted_at: str,
    ) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO extracted_policies (
                    payer, policy_id, topic_id, version_hash, effective_date,
                    extraction_method, model_name, record_json,
                    citation_verification_rate, extracted_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    record["payer"], record["policy_id"], record["topic_id"],
                    record["version_hash"], record["effective_date"],
                    record["extraction_method"], record["model_name"],
                    json.dumps(record), citation_verification_rate, extracted_at,
                ),
            )

    def list_extracted_policies(self, latest_only: bool = True) -> list[dict[str, Any]]:
        with self._connect() as conn:
            rows = [
                dict(r) for r in conn.execute(
                    """
                    SELECT ep.*, rd.version_label AS raw_version_label
                    FROM extracted_policies ep
                    LEFT JOIN policy_versions rd
                      ON rd.payer = ep.payer AND rd.policy_id = ep.policy_id AND rd.version_hash = ep.version_hash
                    ORDER BY ep.payer, ep.policy_id, ep.effective_date ASC, ep.id ASC
                    """
                ).fetchall()
            ]
        parsed = []
        for r in rows:
            rec = json.loads(r["record_json"])
            rec["citation_verification_rate"] = r["citation_verification_rate"]
            if r.get("raw_version_label"):
                rec["version_label"] = r["raw_version_label"]
            parsed.append(rec)
        if not latest_only:
            return parsed
        latest: dict[tuple[str, str], dict[str, Any]] = {}
        for rec in parsed:
            latest[(rec["payer"], rec["policy_id"])] = rec
        return list(latest.values())

    def upsert_version_diff(self, diff_row: dict[str, Any]) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO version_diffs (
                    payer, policy_id, topic_id, from_version_hash, to_version_hash,
                    from_effective_date, to_effective_date, diff_json, created_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    diff_row["payer"], diff_row["policy_id"], diff_row["topic_id"],
                    diff_row["from_version_hash"], diff_row["to_version_hash"],
                    diff_row["from_effective_date"], diff_row["to_effective_date"],
                    json.dumps(diff_row["changes"]), diff_row["created_at"],
                ),
            )

    def list_version_diffs(self) -> list[dict[str, Any]]:
        with self._connect() as conn:
            rows = [dict(r) for r in conn.execute("SELECT * FROM version_diffs ORDER BY to_effective_date DESC").fetchall()]
        for r in rows:
            r["changes"] = json.loads(r.pop("diff_json"))
        return rows

    def replace_variation_findings(self, findings: list[dict[str, Any]], computed_at: str) -> None:
        with self._connect() as conn:
            conn.execute("DELETE FROM variation_findings")
            for f in findings:
                conn.execute(
                    """
                    INSERT INTO variation_findings (
                        topic_id, topic_name, payer, baseline_payer, dimension,
                        payer_value, baseline_value, severity, severity_score,
                        audit_hypothesis, payer_citation_json, baseline_citation_json,
                        computed_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        f["topic_id"], f["topic_name"], f["payer"], f["baseline_payer"],
                        f["dimension"], f["payer_value"], f["baseline_value"],
                        f["severity"], f["severity_score"], f["audit_hypothesis"],
                        json.dumps(f["payer_citation"]),
                        json.dumps(f["baseline_citation"]) if f.get("baseline_citation") else None,
                        computed_at,
                    ),
                )

    def list_variation_findings(self) -> list[dict[str, Any]]:
        with self._connect() as conn:
            rows = [
                dict(r) for r in conn.execute(
                    "SELECT * FROM variation_findings ORDER BY severity_score DESC, topic_id, payer"
                ).fetchall()
            ]
        for r in rows:
            r["payer_citation"] = json.loads(r.pop("payer_citation_json"))
            bc = r.pop("baseline_citation_json")
            r["baseline_citation"] = json.loads(bc) if bc else None
        return rows

    def record_eval_run(self, summary: dict[str, Any]) -> None:
        payload = {
            "details": summary.get("details", []),
            "field_metrics": summary.get("field_metrics", []),
            "micro_precision": summary.get("micro_precision", summary.get("macro_precision", 0.0)),
            "micro_recall": summary.get("micro_recall", summary.get("macro_recall", 0.0)),
            "micro_f1": summary.get("micro_f1", summary.get("macro_f1", 0.0)),
            "totals": summary.get("totals", {"tp": 0, "fp": 0, "fn": 0}),
            "error_analysis": summary.get("error_analysis", []),
            "benchmark_source": summary.get("benchmark_source", "ground_truth_policies.json"),
        }
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO eval_runs (
                    run_at, extraction_method, policies_evaluated,
                    macro_precision, macro_recall, macro_f1,
                    citation_grounding_rate, details_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    summary["run_at"], summary["extraction_method"],
                    summary["policies_evaluated"], summary["macro_precision"],
                    summary["macro_recall"], summary["macro_f1"],
                    summary["citation_grounding_rate"], json.dumps(payload),
                ),
            )

    def latest_eval_run(self) -> dict[str, Any] | None:
        with self._connect() as conn:
            row = conn.execute("SELECT * FROM eval_runs ORDER BY id DESC LIMIT 1").fetchone()
        if not row:
            return None
        d = dict(row)
        raw = json.loads(d.pop("details_json"))
        if isinstance(raw, dict):
            d["details"] = raw.get("details", [])
            d["field_metrics"] = raw.get("field_metrics", [])
            d["micro_precision"] = float(raw.get("micro_precision", d["macro_precision"]))
            d["micro_recall"] = float(raw.get("micro_recall", d["macro_recall"]))
            d["micro_f1"] = float(raw.get("micro_f1", d["macro_f1"]))
            d["totals"] = raw.get("totals", {"tp": 0, "fp": 0, "fn": 0})
            d["error_analysis"] = raw.get("error_analysis", [])
            d["benchmark_source"] = raw.get("benchmark_source", "ground_truth_policies.json")
        else:
            d["details"] = raw
            d["field_metrics"] = []
            d["micro_precision"] = float(d["macro_precision"])
            d["micro_recall"] = float(d["macro_recall"])
            d["micro_f1"] = float(d["macro_f1"])
            d["totals"] = {"tp": 0, "fp": 0, "fn": 0}
            d["error_analysis"] = []
            d["benchmark_source"] = "legacy"
        # Canonical aliases so every client/UI always gets valid numbers
        d["precision"] = float(d["macro_precision"])
        d["recall"] = float(d["macro_recall"])
        d["f1"] = float(d["macro_f1"])
        return d


    def record_schedule_run(self, run: dict[str, Any]) -> None:
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO schedule_runs (
                    started_at, finished_at, mode, inserted, skipped,
                    blocked, errors, pipeline_triggered, details_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    run["started_at"], run["finished_at"], run["mode"],
                    run["inserted"], run["skipped"], run["blocked"],
                    run["errors"], int(run["pipeline_triggered"]),
                    json.dumps(run.get("details", [])),
                ),
            )

    def list_schedule_runs(self, limit: int = 20) -> list[dict[str, Any]]:
        with self._connect() as conn:
            rows = [
                dict(r) for r in conn.execute(
                    "SELECT * FROM schedule_runs ORDER BY id DESC LIMIT ?", (limit,)
                ).fetchall()
            ]
        for r in rows:
            r["pipeline_triggered"] = bool(r["pipeline_triggered"])
            r["details"] = json.loads(r.pop("details_json"))
        return rows


    def get_scheduler_settings(self) -> dict[str, Any]:
        with self._connect() as conn:
            row = conn.execute("SELECT * FROM scheduler_settings WHERE id = 1").fetchone()
        if not row:
            return {
                "enabled": True,
                "daily_at": "02:00",
                "interval_hours": 24.0,
                "mode": "daily",
                "provider": "heuristic",
                "updated_at": "",
            }
        d = dict(row)
        d["enabled"] = bool(d["enabled"])
        return d

    def save_scheduler_settings(self, cfg: dict[str, Any], updated_at: str) -> dict[str, Any]:
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO scheduler_settings (id, enabled, daily_at, interval_hours, mode, provider, updated_at)
                VALUES (1, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(id) DO UPDATE SET
                    enabled=excluded.enabled,
                    daily_at=excluded.daily_at,
                    interval_hours=excluded.interval_hours,
                    mode=excluded.mode,
                    provider=excluded.provider,
                    updated_at=excluded.updated_at
                """,
                (
                    int(bool(cfg.get("enabled", True))),
                    str(cfg.get("daily_at", "02:00")),
                    float(cfg.get("interval_hours", 24.0)),
                    str(cfg.get("mode", "daily")),
                    str(cfg.get("provider", "heuristic")),
                    updated_at,
                ),
            )
        return self.get_scheduler_settings()


    def upsert_lead_review(self, lead_key: str, status: str, analyst_note: str, updated_at: str) -> dict[str, Any]:
        with self._connect() as conn:
            conn.execute(
                """
                INSERT INTO lead_reviews (lead_key, status, analyst_note, updated_at)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(lead_key) DO UPDATE SET
                    status=excluded.status,
                    analyst_note=excluded.analyst_note,
                    updated_at=excluded.updated_at
                """,
                (lead_key, status, analyst_note, updated_at),
            )
        return {"lead_key": lead_key, "status": status, "analyst_note": analyst_note, "updated_at": updated_at}

    def list_lead_reviews(self) -> dict[str, dict[str, Any]]:
        with self._connect() as conn:
            rows = [dict(r) for r in conn.execute("SELECT * FROM lead_reviews").fetchall()]
        return {r["lead_key"]: r for r in rows}

    def search_policy_corpus(self, query: str, limit: int = 30) -> list[dict[str, Any]]:
        """Full-text search across every page of every latest ingested policy."""
        q = query.strip().lower()
        if not q:
            return []
        hits: list[dict[str, Any]] = []
        for ver in self.list_policy_versions(latest_only=True):
            for page_obj in ver["pages"]:
                for line in page_obj["text"].splitlines():
                    clean = line.strip()
                    if q in clean.lower():
                        hits.append({
                            "payer": ver["payer"],
                            "policy_id": ver["policy_id"],
                            "policy_title": ver["policy_title"],
                            "topic_id": ver["topic_id"],
                            "effective_date": ver["effective_date"],
                            "page": page_obj["page"],
                            "snippet": clean[:280],
                        })
                        if len(hits) >= limit:
                            return hits
        return hits
