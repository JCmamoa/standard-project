# Modern Lakehouse Pipeline (NYC Taxi Analytics)

An end-to-end, production-style **batch data pipeline** that implements a modern **Lakehouse** on the **Medallion Architecture (Bronze / Silver / Gold)**. It ingests real-world NYC Yellow Taxi trip data, lands it as immutable Parquet, applies data-quality rules, models a business-ready **star schema** with **dbt**, validates it with automated tests, and serves the results through a **DuckDB** warehouse and a **Streamlit** dashboard.

This repository is designed as a portfolio project that mirrors how a real analytics platform is built: reproducible, testable, documented, and runnable locally from a VS Code terminal on Linux.

---

## Table of Contents

- [Problem Statement](#problem-statement)
- [What This Project Delivers](#what-this-project-delivers)
- [Scope](#scope)
- [Architecture](#architecture)
- [Data Source](#data-source)
- [Data Model (Gold / Star Schema)](#data-model-gold--star-schema)
- [Repository Layout](#repository-layout)
- [Quick Start (VS Code Terminal on Linux)](#quick-start-vs-code-terminal-on-linux)
- [How to Run (Step by Step)](#how-to-run-step-by-step)
- [Running with Real NYC TLC Data](#running-with-real-nyc-tlc-data)
- [Dashboard](#dashboard)
- [Data Quality & Testing](#data-quality--testing)
- [Orchestration](#orchestration)
- [Docker / MinIO (Object Storage) Demo](#docker--minio-object-storage-demo)
- [Design Decisions & Trade-offs](#design-decisions--trade-offs)
- [Limitations & Next Steps](#limitations--next-steps)
- [Demo Guide](#demo-guide)
- [License](#license)

---

## Problem Statement

Raw operational data (trip records) is **not analytics-ready**: schemas drift, values are missing or invalid, duplicates appear, and business users cannot reliably compute KPIs from raw files. Without a structured pipeline, metrics like revenue, average fare, tip behavior, or demand by zone become inconsistent and untrustworthy.

**The problem this project solves:** build a reliable, repeatable batch pipeline that turns raw public trip data into **trusted, documented, tested business metrics**—the same pattern used by modern data teams to power BI, reporting, and decision-making.

## What This Project Delivers

- **Automated extraction** from a public, high-volume real-world dataset (NYC TLC) with retries, backoff, and polite rate limiting; plus a deterministic offline sample mode for reproducible demos.
- **Medallion Lakehouse** storage (Bronze → Silver → Gold) persisted as columnar **Parquet**.
- **Data quality gates**: type coercion, validation rules, deduplication, and quarantining of invalid records.
- **Dimensional modeling (Star Schema)** in the Gold layer, built with **dbt**.
- **Automated data tests** (dbt): uniqueness, not-null, accepted values, referential integrity, and custom business-rule assertions.
- **Analytics warehouse** powered by **DuckDB** (local, zero-infrastructure) with a clear path to BigQuery/Snowflake/Postgres.
- **Dashboard** (Streamlit + Plotly) that reads the Gold marts for business-facing KPIs.
- **Orchestration** definitions for **Prefect** (runnable locally) and **Apache Airflow** (production-style DAG).
- **Docker Compose** stack including **MinIO** (S3-compatible object storage) to mirror the cloud reference architecture.
- **CI (GitHub Actions)** that runs the full pipeline end-to-end on every push.

## Scope

**In scope (this repository):**
- Batch ELT for NYC Yellow Taxi trips (configurable months/years).
- Local lakehouse on Parquet + DuckDB warehouse.
- Bronze/Silver/Gold layers, star-schema marts, dbt tests and docs.
- Reproducible local execution (Linux / VS Code terminal), Docker demo, and CI proof.

**Out of scope (deliberate, documented for realism):**
- Streaming/real-time ingestion (a batch design is the right fit for monthly-published TLC files).
- PII handling (the public TLC dataset is anonymized/aggregated at the zone level).
- Production cloud provisioning (Terraform/IaC) — the architecture maps 1:1 to S3/GCS + BigQuery/Snowflake and is noted below.

---

## Architecture

```mermaid
flowchart LR
    A[NYC TLC Public Data\nCloudFront Parquet] -->|Python extract\nretries + rate limit| B[(Raw Landing\nParquet)]
    B -->|Bronze load\n+ lineage metadata| C[(Bronze\nraw Parquet)]
    C -->|clean + type + DQ rules\nquarantine rejects| D[(Silver\nclean Parquet)]
    D -->|dbt models\nstaging -> marts| E[(Gold\nStar Schema)]
    E --> F[(DuckDB Warehouse\nnyc_taxi.duckdb)]
    F --> G[Streamlit Dashboard\nKPIs & charts]
    F --> H[BI / SQL Consumers]

    subgraph Orchestration
      P[Prefect Flow] -.-> A
      P -.-> B
      P -.-> C
      P -.-> D
      Q[Airflow DAG] -.-> A
    end

    subgraph Storage target (local / cloud)
      S3[(MinIO / S3 / GCS)]
    end
    C --- S3
    D --- S3
    E --- S3
```

### Layer responsibilities

| Layer | Purpose | Format | Location |
|---|---|---|---|
| **Raw (landing)** | Exact source files as downloaded/copied | Parquet | `data/lake/raw/nyc_taxi/` |
| **Bronze** | Immutable raw + ingestion lineage metadata (`_ingested_at_utc`, `_source_file`) | Parquet (partitioned by year/month) | `data/lake/bronze/nyc_taxi/` |
| **Silver** | Cleaned, typed, deduped, validated; invalid rows quarantined | Parquet (partitioned) | `data/lake/silver/nyc_taxi/` + `data/lake/quarantine/` |
| **Gold** | Business-ready star schema (facts + dimensions) | DuckDB tables + Parquet exports | `data/warehouse/nyc_taxi.duckdb` + `data/lake/gold/` |

### Technology mapping (spec → implementation)

| Spec component | This project | Cloud equivalent |
|---|---|---|
| Extraction | Python (`requests`, `tenacity`) with rate-limit/backoff/pagination-ready design | Same, or Airbyte / dlt |
| Object storage | Local Parquet lake (+ MinIO in Docker Compose) | AWS S3 / GCP GCS / Azure ADLS |
| Transformations | dbt (`dbt-duckdb`) | dbt on BigQuery / Snowflake / Postgres |
| Warehouse | DuckDB (file-based, SQL) | BigQuery / Snowflake / PostgreSQL |
| Orchestration | Prefect flow + Airflow DAG | Airflow / Prefect / Mage (managed) |
| Data quality | dbt tests (schema + relationships + custom SQL) | Same |
| BI / Dashboard | Streamlit + Plotly | Metabase / Superset / Looker |

---

## Data Source

**NYC Taxi & Limousine Commission (TLC) — Yellow Taxi Trip Records** (public, real, high-volume).

- Official page: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
- Data files (Parquet): `https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_YYYY-MM.parquet`
- Reference data: Taxi Zone Lookup (bundled as a dbt seed: `dbt_project/seeds/taxi_zone_lookup.csv`)

Each monthly file contains millions of rows. The pipeline is configurable to ingest any set of years/months. For a deterministic, offline demo, the repo includes a small **sample dataset** that mirrors the real TLC schema.

---

## Data Model (Gold / Star Schema)

The Gold layer is a classic **Kimball star schema** optimized for analytics:

```mermaid
erDiagram
    FCT_TRIPS }o--|| DIM_DATE : pickup_date_key
    FCT_TRIPS }o--|| DIM_VENDOR : vendor_id
    FCT_TRIPS }o--|| DIM_PAYMENT_TYPE : payment_type_id
    FCT_TRIPS }o--|| DIM_LOCATION : pickup_location_id
    FCT_TRIPS }o--|| DIM_LOCATION : dropoff_location_id

    FCT_TRIPS {
        string trip_id PK
        int pickup_date_key FK
        int vendor_id FK
        int payment_type_id FK
        int pickup_location_id FK
        int dropoff_location_id FK
        timestamp pickup_at
        timestamp dropoff_at
        double trip_distance_miles
        double trip_duration_minutes
        double fare_amount
        double tip_amount
        double total_amount
        double tip_pct
    }
    DIM_DATE {
        int date_key PK
        date date_day
        int year
        int month
        string day_name
        bool is_weekend
    }
    DIM_LOCATION {
        int location_id PK
        string borough
        string zone_name
        string service_zone
    }
    DIM_PAYMENT_TYPE {
        int payment_type_id PK
        string payment_type_name
    }
    DIM_VENDOR {
        int vendor_id PK
        string vendor_name
    }
```

**Fact grain:** one row per taxi trip.  
**Key measures:** `total_amount`, `fare_amount`, `tip_amount`, `tip_pct`, `trip_distance_miles`, `trip_duration_minutes`, `avg_speed_mph`.

---

## Repository Layout

```text
.
├── README.md
├── Makefile                       # One-command entry points
├── requirements.txt
├── pyproject.toml
├── .env.example                   # Configuration (copy to .env)
├── docker/
│   ├── Dockerfile
│   ├── docker-compose.yml         # Pipeline + dashboard + MinIO
│   └── .dockerignore
├── data/
│   └── sample/                    # Bundled offline sample (real TLC schema)
├── dbt_project/
│   ├── dbt_project.yml
│   ├── profiles.yml               # DuckDB profile (env-driven)
│   ├── packages.yml               # dbt_utils
│   ├── seeds/
│   │   └── taxi_zone_lookup.csv   # NYC TLC zone reference data
│   ├── models/
│   │   ├── staging/               # stg_nyc_taxi__trips (view over Silver)
│   │   ├── intermediate/          # int_trips_enriched (surrogate key, derived fields)
│   │   └── marts/                 # dim_* + fct_trips (star schema)
│   └── tests/                     # Custom singular data-quality tests
├── src/
│   ├── config.py                  # Env-driven settings
│   ├── pipeline.py                # EL orchestrator (extract -> bronze -> silver)
│   ├── extract/nyc_taxi.py        # Download/copy source with retries & rate limiting
│   ├── load/bronze.py             # Raw -> Bronze (Parquet + lineage metadata)
│   ├── load/silver.py             # Bronze -> Silver (clean/type/dedupe/quarantine)
│   ├── load/gold.py               # Portable DuckDB fallback Gold builder
│   ├── orchestration/
│   │   ├── prefect_flow.py        # Prefect flow
│   │   └── airflow_dag.py         # Airflow DAG definition
│   ├── dashboard/app.py           # Streamlit dashboard (Gold layer)
│   └── utils/logging.py
├── scripts/
│   ├── generate_sample_data.py    # Rebuilds the deterministic sample dataset
│   └── run_demo.sh                # One-shot end-to-end demo
├── tests/python/                  # Unit tests (pytest)
├── docs/
│   └── architecture.md
└── .github/workflows/ci.yml       # CI: runs the full pipeline + dbt tests
```

---

## Quick Start (VS Code Terminal on Linux)

**Prerequisites:** Python 3.10+ and `git`. (Docker is optional, only for the containerized demo.)

Open the repository folder in VS Code, then run the following in the integrated terminal (`Ctrl+`` `):

```bash
# 1) Create a virtual environment and install dependencies
python3 -m venv .venv
source .venv/bin/activate
pip install --upgrade pip
pip install -r requirements.txt

# 2) Configure environment
cp .env.example .env

# 3) Run the full pipeline end-to-end (offline sample data, no internet required)
./scripts/run_demo.sh sample
```

What this does, in order:
1. Extracts the bundled sample NYC taxi files into the raw landing area.
2. Loads **Bronze** Parquet (with lineage metadata).
3. Builds **Silver** Parquet (cleaned/typed/deduped; invalid rows quarantined).
4. Runs `dbt seed` + `dbt run` to build the **Gold** star schema in DuckDB.
5. Runs `dbt test` to validate data quality (46 tests).

When it finishes you will have a populated warehouse at `data/warehouse/nyc_taxi.duckdb` and Gold Parquet exports in `data/lake/gold/`.

> **Note on dbt inside the script:** `run_demo.sh` sets `WAREHOUSE_PATH` to an absolute path so dbt always resolves the warehouse correctly regardless of the working directory.

---

## How to Run (Step by Step)

If you prefer to run each stage manually (useful for understanding / demoing each layer):

```bash
# Activate the venv (once per terminal session)
source .venv/bin/activate
cp .env.example .env

# --- Extract + Load (Python EL) ---
python -m src.pipeline --mode sample        # runs extract -> bronze -> silver
# (equivalently, stage by stage):
# python -m src.extract.nyc_taxi
# python -m src.load.bronze
# python -m src.load.silver

# --- Transform + Test (dbt = Gold) ---
export WAREHOUSE_PATH="$(pwd)/data/warehouse/nyc_taxi.duckdb"
cd dbt_project
../.venv/bin/dbt deps --profiles-dir .      # install dbt_utils
../.venv/bin/dbt seed --profiles-dir .      # load taxi zone reference
../.venv/bin/dbt run  --profiles-dir .      # build staging/intermediate/marts
../.venv/bin/dbt test --profiles-dir .      # run data quality tests
../.venv/bin/dbt docs generate --profiles-dir .  # (optional) generate docs site
cd ..

# --- Dashboard ---
streamlit run src/dashboard/app.py
```

### Useful Make targets

```bash
make help            # list all commands
make venv            # create .venv and install deps
make pipeline-sample # EL (offline sample)
make pipeline-remote # EL (real NYC TLC download)
make dbt-run         # build Gold models
make dbt-test        # run data quality tests
make dbt-docs        # generate dbt documentation
make dashboard       # launch Streamlit dashboard
make test            # run Python unit tests
```

---

## Running with Real NYC TLC Data

To ingest **real** NYC Yellow Taxi data (requires internet access):

1. Edit `.env` to pick the months you want (each monthly file is ~50-150 MB):

```env
PIPELINE_MODE=remote
NYC_TAXI_YEARS=2024
NYC_TAXI_MONTHS=01,02,03
```

2. Run the pipeline:

```bash
source .venv/bin/activate
python -m src.pipeline --mode remote
export WAREHOUSE_PATH="$(pwd)/data/warehouse/nyc_taxi.duckdb"
cd dbt_project && ../.venv/bin/dbt seed --profiles-dir . && ../.venv/bin/dbt run --profiles-dir . && ../.venv/bin/dbt test --profiles-dir .
```

The extractor applies **exponential-backoff retries** (via `tenacity`) and a configurable **politeness delay** between requests. Downloads are streamed to disk and written atomically (`.tmp` then rename) to avoid partial files.

---

## Dashboard

The Streamlit dashboard reads the **Gold** star schema from the DuckDB warehouse and presents business KPIs:

- Total trips, total revenue, average fare, average distance, average tip %, average duration
- Revenue by day (time series)
- Trips by payment type
- Top 10 pickup zones by trips (with borough)
- Average tip % by hour of day
- Latest trip sample table

Launch it after the pipeline has produced the warehouse:

```bash
source .venv/bin/activate
streamlit run src/dashboard/app.py
```

Then open the URL shown in the terminal (default `http://localhost:8501`). In VS Code, you can also use the built-in simple browser / port forwarding to view it.

---

## Data Quality & Testing

Data quality is enforced at two levels:

### 1. Pipeline-level (Silver build, Python)
- Type coercion (timestamps, numerics, nullable integers).
- Rule-based validation: non-negative fares/amounts/distances, valid vendor/payment/rate codes, positive passenger counts, pickup before dropoff, reasonable duration/distance bounds.
- **Quarantine**: invalid rows are written to `data/lake/quarantine/` (not silently dropped) for auditability.
- Deduplication on a natural trip key.

### 2. Model-level (dbt tests, Gold)
- **Schema tests** (`not_null`, `unique`, `accepted_values`, `relationships`) declared in YAML for staging and mart models.
- **Singular business-rule tests** (`dbt_project/tests/`):
  - `assert_non_negative_amounts.sql` — no negative money fields.
  - `assert_pickup_before_dropoff.sql` — no time inversions.
  - `assert_reasonable_trip_duration.sql` — durations within 0–24 hours.

Run all tests:

```bash
cd dbt_project
../.venv/bin/dbt test --profiles-dir .
```

The sample demo passes **46 data tests** end-to-end.

---

## Orchestration

### Prefect (runnable locally)

A Prefect flow that chains extract → bronze → silver → dbt seed/run/test:

```bash
source .venv/bin/activate
pip install prefect
python -m src.orchestration.prefect_flow --mode sample
```

### Apache Airflow (DAG definition)

A production-style DAG is provided at `src/orchestration/airflow_dag.py`. It models the same dependency graph with retries and daily scheduling:

`extract_raw >> load_bronze >> load_silver >> dbt_seed >> dbt_run >> dbt_test`

To use it, mount/copy the project into an Airflow environment and point the `lakehouse_project_dir` Airflow Variable to the project path. The DAG uses `BashOperator` for transparency; in production this maps naturally to Cosmos (dbt) or KubernetesPodOperator.

---

## Docker / MinIO (Object Storage) Demo

The `docker/docker-compose.yml` stack demonstrates the reference architecture locally:

- **minio** — S3-compatible object storage (console at `http://localhost:9001`, user/pass `minioadmin`).
- **pipeline** — one-shot container that runs EL + dbt build + dbt tests.
- **dashboard** — serves the Streamlit dashboard on `http://localhost:8501` after the pipeline succeeds.

```bash
docker compose -f docker/docker-compose.yml up --build
```

Then open:
- Dashboard: http://localhost:8501
- MinIO console: http://localhost:9001

> Note: the pipeline writes the lakehouse to a shared Docker volume (mounted as `/app/data`). MinIO is included to represent the object-storage tier of the architecture; pointing the lakehouse root at an S3 bucket (or MinIO via `s3fs`/`duckdb`'s httpfs) is the natural next step.

---

## Design Decisions & Trade-offs

- **DuckDB as the warehouse**: zero-infrastructure, SQL-compliant, runs anywhere (including CI). The dbt profile/SQL is portable to Postgres/BigQuery/Snowflake with minimal changes.
- **Parquet for all lake layers**: columnar, compressed, schema-aware, and engine-agnostic (readable by Spark, DuckDB, pandas, BigQuery external tables).
- **Idempotent batch loads**: each run rewrites the partition outputs for the processed source files, making reruns safe.
- **Quarantine over silent drops**: bad records are preserved for inspection, not discarded.
- **Sample mode**: makes the project fully runnable offline and in CI with deterministic results (important for recruiter/demo reproducibility).
- **dbt for Gold**: pushes transformations into SQL (declarative, testable, documented) — the industry-standard analytics engineering workflow.

## Limitations & Next Steps

- **Incremental loading / CDC**: current demo rebuilds target partitions; production would use dbt incremental models + watermarking.
- **True S3/MinIO read/write**: wire `duckdb` httpfs/s3 or `pyarrow.fs.S3FileSystem` to write/read directly from object storage.
- **Partition pruning at scale**: add Hive-partitioned writes per month and partition-aware dbt sources.
- **Observability**: add structured metrics (row counts, freshness, DQ pass rate) and alerting (Slack/email on Airflow/Prefect).
- **Metabase/Superset**: connect directly to the DuckDB/Postgres warehouse for richer BI (Streamlit is included as a lightweight, zero-setup option).
- **Infrastructure as Code**: Terraform modules for S3 + warehouse + orchestrator.

## Demo Guide

To see the project in action without installing anything, open the static report generated from a real pipeline run: [`docs/demo_report.html`](docs/demo_report.html). For the full execution transcript, see [`docs/demo.md`](docs/demo.md), and for the three ways to view the demo (static report, GitHub Actions CI, interactive dashboard), see [`docs/DEMO.md`](docs/DEMO.md).

## License

MIT — see [LICENSE](LICENSE).
