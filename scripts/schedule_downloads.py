#!/usr/bin/env python3
"""Standalone Python scheduler script for downloading official payer policy documents.

Examples:
  # Run every day at 02:00 AM and auto-refresh the dashboard on changes:
  python scripts/schedule_downloads.py --daily-at 02:00 --run-pipeline

  # Run every 24 hours continuously:
  python scripts/schedule_downloads.py --interval-hours 24 --run-pipeline

  # Single run (for cron, Windows Task Scheduler, or GitHub Actions):
  python scripts/schedule_downloads.py --once --run-pipeline
"""
from __future__ import annotations

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT / "src") not in sys.path:
    sys.path.insert(0, str(ROOT / "src"))

from pipeline.cli import main

if __name__ == "__main__":
    sys.argv = [sys.argv[0], "schedule", *sys.argv[1:]]
    main()
