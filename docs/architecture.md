# Architecture Notes

## Overview

This project implements a batch **ELT** pipeline following the **Medallion (Bronze/Silver/Gold)** Lakehouse pattern. The goal is to convert raw, public NYC Yellow Taxi trip records into trusted, analytics-ready business metrics.

## Flow

1. **Extract (Python)**
   - Source: NYC TLC public Parquet files hosted on CloudFront.
   - Two modes:
     - `sample`: copies bundled deterministic Parquet files from `data/sample/` (offline, reproducible).
     - `remote`: downloads real monthly TLC files over HTTPS with **exponential-backoff retries** (`tenacity`) and a configurable politeness delay between requests.
   - Downloads are streamed and atomically written (`.tmp` -> rename) to avoid partial files.

2. **Load — Bronze (Python / PyArrow)**
   - Reads raw Parquet and writes to `data/lake/bronze/nyc_taxi/year=YYYY/month=MM/`.
   - Adds lineage metadata: `_ingested_at_utc`, `_source_file`, `_source_year`, `_source_month`.
   - Writes a `.meta.json` sidecar per file for traceability.
   - Bronze is immutable/raw-aligned (no business-rule filtering).

3. **Load — Silver (Python / Pandas + PyArrow)**
   - Reads Bronze Parquet, enforces schema/types, normalizes fields.
   - Applies data-quality rules (valid codes, non-negative amounts, sane ranges, pickup <= dropoff, etc.).
   - Deduplicates on a natural trip key.
   - Writes clean rows to `data/lake/silver/`; writes rejected rows to `data/lake/quarantine/` (never silently dropped).
   - Adds derived fields (`pickup_date`, `pickup_hour`, `trip_duration_minutes`).

4. **Transform — Gold (dbt + DuckDB)**
   - dbt reads Silver Parquet as a source and builds:
     - `stg_nyc_taxi__trips` (staging view)
     - `int_trips_enriched` (surrogate key, derived metrics, friendly labels)
     - `dim_date`, `dim_vendor`, `dim_payment_type`, `dim_location` (seed-based)
     - `fct_trips` (trip-grain fact)
   - Materialized as tables/views in a local DuckDB warehouse (`data/warehouse/nyc_taxi.duckdb`).
   - The same model can be re-pointed to Postgres/BigQuery/Snowflake by switching the dbt adapter/profile.

5. **Serve**
   - **Streamlit dashboard** queries Gold marts from DuckDB for KPIs and charts.
   - The warehouse can also be opened directly in DBeaver/DataGrip/VS Code SQL tools, or by Metabase/Superset.

## Data Quality Strategy

- **Pipeline-level (Silver):** defensive typing, rule validation, dedupe, quarantine of rejects.
- **Model-level (dbt):** schema tests (`not_null`, `unique`, `accepted_values`, `relationships`) + singular business-rule tests (non-negative amounts, pickup before dropoff, reasonable duration).
- CI runs the full pipeline and all dbt tests on every push.

## Orchestration

- **Prefect** (`src/orchestration/prefect_flow.py`): runnable locally, task retries, single flow.
- **Airflow** (`src/orchestration/airflow_dag.py`): production-style DAG with explicit task dependencies and retries, ready to be dropped into an Airflow environment.

## Storage / Platform Mapping

| Local (this repo) | Cloud production equivalent |
|---|---|
| Local filesystem (`data/lake/`) | S3 / GCS / ADLS (object storage) |
| MinIO (Docker demo) | S3-compatible managed storage |
| DuckDB file warehouse | BigQuery / Snowflake / Redshift / Postgres |
| Prefect/Airflow definitions | Managed Airflow (MWAA/Cloud Composer) / Prefect Cloud |
| Streamlit | Metabase / Superset / Looker |

## Why This Design

- **Reproducible**: deterministic sample mode + pinned-style deps + CI.
- **Observable**: structured logging, quarantine layer, dbt test suite.
- **Portable**: Parquet + SQL/dbt means the same logic moves to cloud warehouses with minimal change.
- **Honest scope**: batch is the right tool for monthly-published TLC files; streaming would add complexity without value for this source.
