"""Dynamic public policy link discovery from payer portals and public web search."""
from __future__ import annotations

import re
from pathlib import Path
from typing import Any
from urllib.parse import urljoin, urlparse

import httpx
import yaml
from bs4 import BeautifulSoup

from pipeline.ingest.crawler import PoliteFetcher

APPROVED_PUBLIC_DOMAINS = (
    "cms.gov",
    "uhcprovider.com",
    "aetna.com",
    "static.cigna.com",
    "cigna.com",
    "anthem.com",
    "providers.anthem.com",
    "humana.com",
)


def is_approved_public_domain(url: str) -> bool:
    host = (urlparse(url).hostname or "").lower()
    return any(host == d or host.endswith("." + d) for d in APPROVED_PUBLIC_DOMAINS)


def discover_links_from_portal_html(
    portal_url: str,
    html_text: str,
    keywords: list[str],
    limit: int = 10,
) -> list[dict[str, str]]:
    """Extract public PDF/HTML policy links matching `keywords` from a payer portal page."""
    soup = BeautifulSoup(html_text, "html.parser")
    results: list[dict[str, str]] = []
    seen: set[str] = set()
    kw_low = [k.lower() for k in keywords]

    for a in soup.find_all("a", href=True):
        href = urljoin(portal_url, a["href"].strip())
        if href in seen or not href.startswith(("http://", "https://")):
            continue
        if not is_approved_public_domain(href):
            continue
        label = a.get_text(" ", strip=True)
        hay = f"{label} {href}".lower()
        is_policy_doc = href.lower().endswith((".pdf", ".html", ".htm")) or "ncd.aspx" in href.lower() or "lcd.aspx" in href.lower()
        if is_policy_doc and any(k in hay for k in kw_low):
            seen.add(href)
            results.append({"title": label or Path(urlparse(href).path).stem, "url": href})
            if len(results) >= limit:
                break
    return results


def discover_public_policies_live(
    portal_url: str,
    keywords: list[str],
    user_agent: str = "PolicyPulseBenchmarkBot/2.0",
    limit: int = 10,
) -> list[dict[str, str]]:
    """Fetch a public payer portal page (respecting robots.txt) and discover policy links."""
    fetcher = PoliteFetcher(user_agent=user_agent, delay_seconds=1.0)
    if not fetcher.can_fetch(portal_url):
        raise PermissionError(f"Portal blocked by robots.txt: {portal_url}")
    with httpx.Client(headers={"User-Agent": user_agent}, follow_redirects=True, timeout=25.0) as client:
        resp = client.get(portal_url)
        resp.raise_for_status()
        return discover_links_from_portal_html(portal_url, resp.text, keywords, limit=limit)


def register_discovered_policy(
    payers_config_path: Path,
    payer: str,
    policy_id: str,
    policy_title: str,
    topic_id: str,
    url: str,
    effective_date: str = "2026-01-01",
) -> bool:
    """Append a newly discovered public policy URL to config/payers.yaml if not already present."""
    cfg = yaml.safe_load(payers_config_path.read_text(encoding="utf-8"))
    payer_block = cfg.setdefault("payers", {}).setdefault(
        payer, {"display_name": payer.upper(), "role": "commercial", "portal_url": url, "policies": []}
    )
    existing_urls = {p["url"] for p in payer_block.get("policies", [])}
    if url in existing_urls:
        return False
    payer_block.setdefault("policies", []).append({
        "policy_id": re.sub(r"[^A-Za-z0-9_.-]+", "-", policy_id),
        "policy_title": policy_title,
        "topic_id": topic_id,
        "effective_date": effective_date,
        "url": url,
    })
    payers_config_path.write_text(yaml.safe_dump(cfg, sort_keys=False), encoding="utf-8")
    return True
