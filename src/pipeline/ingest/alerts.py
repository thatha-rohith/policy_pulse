"""Regulatory Change Alert Feed & Slack/Teams Webhook Dispatcher."""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

import httpx


def build_alert_feed(
    findings: list[dict[str, Any]],
    diffs: list[dict[str, Any]],
    schedule_runs: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Build a prioritized, real-time notification feed for the Control Tower bell."""
    alerts: list[dict[str, Any]] = []

    for d in diffs[:10]:
        alerts.append({
            "id": f"diff-{d['payer']}-{d['policy_id']}",
            "type": "VERSION_CHANGE",
            "severity": "HIGH",
            "title": f"Policy Update Detected: {d['payer'].upper()} {d['policy_id']}",
            "detail": f"Effective {d['to_effective_date']} (was {d['from_effective_date']}): " + "; ".join(f"{c['field']} updated" for c in d.get("changes", [])),
            "timestamp": d.get("to_effective_date", ""),
        })

    for f in sorted(findings, key=lambda x: x["severity_score"], reverse=True)[:8]:
        if f["severity"] == "HIGH":
            alerts.append({
                "id": f"lead-{f['payer']}-{f['topic_id']}-{f['dimension']}",
                "type": "HIGH_SEVERITY_LEAD",
                "severity": "HIGH",
                "title": f"High-Risk Variation ({f['severity_score']}): {f['payer'].upper()} — {f['topic_name']}",
                "detail": f"{f['dimension']}: Payer='{f['payer_value']}' vs Medicare='{f['baseline_value']}'",
                "timestamp": "Active Benchmark",
            })

    for r in schedule_runs[:3]:
        alerts.append({
            "id": f"sched-{r.get('run_id', r.get('started_at', ''))}",
            "type": "SCHEDULER_SYNC",
            "severity": "INFO" if r.get("errors", 0) == 0 else "MEDIUM",
            "title": f"Scheduled Official Web Sync ({r.get('trigger', 'auto')})",
            "detail": f"Inserted/Updated: {r.get('inserted', 0)} | Unchanged: {r.get('skipped', 0)} | Blocked: {r.get('blocked', 0)}",
            "timestamp": r.get("started_at", ""),
        })

    return alerts


def format_webhook_payload(
    channel: str,
    alerts: list[dict[str, Any]],
    total_exposure_usd: float = 0.0,
) -> dict[str, Any]:
    """Format an enterprise Slack, Microsoft Teams, or generic JSON webhook alert payload."""
    top_lines = [f"• [{a['severity']}] {a['title']} — {a['detail']}" for a in alerts[:5]]
    summary_text = (
        f"PolicyPulse AI Payment Integrity Alert Digest ({len(alerts)} active alerts | "
        f"Modeled Annual Exposure: ${total_exposure_usd:,.0f})\n" + "\n".join(top_lines)
    )
    if channel == "teams":
        return {
            "@type": "MessageCard",
            "@context": "https://schema.org/extensions",
            "summary": "PolicyPulse AI Regulatory & Audit Alert",
            "themeColor": "4F46E5",
            "title": f"PolicyPulse AI Alert Digest ({len(alerts)} active)",
            "text": summary_text,
        }
    if channel == "slack":
        return {
            "text": summary_text,
            "blocks": [
                {"type": "header", "text": {"type": "plain_text", "text": f"PolicyPulse AI Digest ({len(alerts)} Alerts)"}},
                {"type": "section", "text": {"type": "mrkdwn", "text": summary_text}},
            ],
        }
    return {
        "source": "PolicyPulse AI v4.0 Enterprise",
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "alert_count": len(alerts),
        "modeled_exposure_usd": total_exposure_usd,
        "alerts": alerts[:10],
    }


def dispatch_webhook(webhook_url: str, channel: str, alerts: list[dict[str, Any]], total_exposure_usd: float = 0.0) -> dict[str, Any]:
    """Send webhook if a valid HTTP(S) URL is given, or return dry-run preview payload."""
    payload = format_webhook_payload(channel, alerts, total_exposure_usd)
    if not webhook_url or not webhook_url.startswith(("http://", "https://")):
        return {"dispatched": False, "mode": "dry_run_preview", "payload": payload}
    try:
        resp = httpx.post(webhook_url, json=payload, timeout=10.0)
        return {
            "dispatched": resp.status_code < 300,
            "mode": "live_webhook",
            "status_code": resp.status_code,
            "payload": payload,
        }
    except Exception as exc:
        return {"dispatched": False, "mode": "error", "error": str(exc), "payload": payload}
