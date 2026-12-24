#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"

echo "============================================================"
echo "  Payment Integrity: Policy Benchmarking Pipeline"
echo "============================================================"

if [ ! -x ".venv/bin/python" ]; then
  echo "[1/5] Creating virtual environment (.venv)..."
  python3 -m venv .venv
else
  echo "[1/5] Using existing virtual environment (.venv)..."
fi

echo "[2/5] Installing project dependencies..."
.venv/bin/python -m pip install --prefer-binary -q -e ".[dev]"

echo "[3/5] Running full pipeline..."
.venv/bin/python -m pipeline run-all

echo "[4/5] Verifying all automated tests..."
.venv/bin/python -m pytest -v

echo "[5/5] Opening interactive HTML dashboard..."
if command -v open >/dev/null 2>&1; then
  open reports/benchmarking_dashboard.html
elif command -v xdg-open >/dev/null 2>&1; then
  xdg-open reports/benchmarking_dashboard.html
fi

echo "DONE! To launch optional Streamlit UI: .venv/bin/pip install --prefer-binary -e '.[dashboard]' && .venv/bin/streamlit run dashboard/app.py"
