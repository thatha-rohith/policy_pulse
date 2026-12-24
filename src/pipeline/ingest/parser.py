"""Page- and section-aware parsers for HTML and PDF policy documents."""
from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import pdfplumber
from bs4 import BeautifulSoup


SECTION_HEADING_RE = re.compile(
    r"^(?:[0-9]+\.\s+)?("
    r"Policy\s+Overview|Coverage\s+Decision|Coverage\s+Criteria|Clinical\s+Criteria|"
    r"Prior\s+Authorization|Frequency\s+and\s+Limits|Limits\s+and\s+Exclusions|"
    r"Modifier\s+and\s+Bundling\s+Rules|Coding\s+Information|Procedure\s+Codes|"
    r"Diagnosis\s+Codes|Effective\s+Date|Revision\s+History|References"
    r")\b.*$",
    re.IGNORECASE,
)


def parse_pdf_document(pdf_path: Path) -> list[dict[str, Any]]:
    """Extract text page-by-page from a PDF, preserving exact page numbers and sections."""
    pages: list[dict[str, Any]] = []
    with pdfplumber.open(pdf_path) as pdf:
        for idx, page in enumerate(pdf.pages, start=1):
            text = (page.extract_text() or "").strip()
            sections = _split_into_sections(text)
            pages.append({"page": idx, "text": text, "sections": sections})
    return pages


def parse_html_document(html_path: Path) -> list[dict[str, Any]]:
    """Parse an HTML policy page into logical page/section blocks."""
    raw = html_path.read_text(encoding="utf-8", errors="ignore")
    soup = BeautifulSoup(raw, "html.parser")
    for tag in soup(["script", "style", "nav", "footer"]):
        tag.decompose()

    page_divs = soup.find_all(attrs={"data-page": True})
    if page_divs:
        pages: list[dict[str, Any]] = []
        for div in page_divs:
            page_num = int(div.get("data-page", len(pages) + 1))
            text = _extract_clean_text(div)
            pages.append({
                "page": page_num,
                "text": text,
                "sections": _extract_html_sections(div) or _split_into_sections(text),
            })
        return pages

    full_text = _extract_clean_text(soup)
    sections = _extract_html_sections(soup) or _split_into_sections(full_text)
    return [{"page": 1, "text": full_text, "sections": sections}]


def parse_policy_file(file_path: Path) -> list[dict[str, Any]]:
    """Dispatch parser by file extension."""
    suffix = file_path.suffix.lower()
    if suffix == ".pdf":
        return parse_pdf_document(file_path)
    if suffix in {".html", ".htm"}:
        return parse_html_document(file_path)
    text = file_path.read_text(encoding="utf-8", errors="ignore").strip()
    return [{"page": 1, "text": text, "sections": _split_into_sections(text)}]


def _extract_clean_text(node: Any) -> str:
    lines = [line.strip() for line in node.get_text("\n").splitlines()]
    return "\n".join(line for line in lines if line)


def _extract_html_sections(node: Any) -> list[dict[str, str]]:
    sections: list[dict[str, str]] = []
    for sec in node.find_all("section"):
        heading_el = sec.find(["h1", "h2", "h3", "h4"])
        heading = heading_el.get_text(" ", strip=True) if heading_el else "General"
        body = _extract_clean_text(sec)
        sections.append({"heading": heading, "text": body})
    return sections


def _split_into_sections(text: str) -> list[dict[str, str]]:
    sections: list[dict[str, str]] = []
    current_heading = "Header / Summary"
    buffer: list[str] = []
    for line in text.splitlines():
        clean = line.strip()
        if not clean:
            continue
        if SECTION_HEADING_RE.match(clean) and len(clean) <= 60 and not clean.endswith("."):
            if buffer:
                sections.append({"heading": current_heading, "text": "\n".join(buffer)})
                buffer = []
            current_heading = clean
        else:
            buffer.append(clean)
    if buffer:
        sections.append({"heading": current_heading, "text": "\n".join(buffer)})
    return sections
