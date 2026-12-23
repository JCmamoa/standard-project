# Demo Guide

A recruiter can see this project "in action" in three ways:

## 1. Static report (zero setup)
Open [`demo_report.html`](demo_report.html) in any browser. It is a real export of the Gold layer built from an actual pipeline run: KPIs + 4 interactive Plotly charts (revenue by day, trips by payment type, top pickup zones, average tip % by hour).

Regenerate it after any pipeline run:
```bash
.venv/bin/python scripts/export_demo_report.py
```

## 2. GitHub Actions (live CI execution)
When this repository is pushed to GitHub, the **Pipeline CI** workflow (`.github/workflows/ci.yml`) runs the full EL + dbt pipeline + 46 data quality tests + Python unit tests on every push and uploads the warehouse and dbt docs as build artifacts. The Actions tab shows pass/fail status and logs.

## 3. Local interactive dashboard
```bash
./scripts/run_demo.sh sample
make dashboard
```
Opens the Streamlit + Plotly dashboard connected to `data/warehouse/nyc_taxi.duckdb` (Gold marts).

## Full execution transcript
See [`demo.md`](demo.md) for the actual console output of each stage (Extract/Bronze/Silver, dbt seed/run, 46 dbt tests, warehouse row counts, pytest).
