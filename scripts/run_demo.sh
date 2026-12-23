#!/usr/bin/env bash
set -euo pipefail

# End-to-end demo runner for the Modern Lakehouse Pipeline.
# Usage: ./scripts/run_demo.sh [sample|remote]

MODE="${1:-sample}"
ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

if [ ! -d ".venv" ]; then
  echo "[demo] Creating virtual environment..."
  python3 -m venv .venv
  .venv/bin/pip install --upgrade pip
  .venv/bin/pip install -e .
fi

if [ ! -f ".env" ]; then
  cp .env.example .env
  echo "[demo] Created .env from .env.example"
fi

echo "[demo] Running EL + Bronze/Silver (mode=$MODE)..."
.venv/bin/python -m src.pipeline --mode "$MODE"

echo "[demo] Building Gold layer with dbt..."
export WAREHOUSE_PATH="${WAREHOUSE_PATH:-$ROOT_DIR/data/warehouse/nyc_taxi.duckdb}"
cd dbt_project
../.venv/bin/dbt deps --profiles-dir .
../.venv/bin/dbt seed --profiles-dir .
../.venv/bin/dbt run --profiles-dir .
../.venv/bin/dbt test --profiles-dir .
cd "$ROOT_DIR"

echo "[demo] Done. Warehouse: $WAREHOUSE_PATH"
echo "[demo] Launch dashboard with: make dashboard"
