# Demonstration (End-to-End Run)

This document captures a real execution of the pipeline on Linux, showing the full Medallion flow (Raw -> Bronze -> Silver -> Gold) and data quality validation.

## 1) EL Pipeline (Extract + Bronze + Silver)

Command:

```bash
python -m src.pipeline --mode sample
```

Output (actual run):

```text
2026-12-22 19:37:33 | INFO | __main__ | === Modern Lakehouse Pipeline START (mode=sample) ===
2026-12-22 19:37:33 | INFO | __main__ | Lakehouse root: /home/work/modern-lakehouse-pipeline/data/lake
2026-12-22 19:37:33 | INFO | __main__ | Warehouse: /home/work/modern-lakehouse-pipeline/data/warehouse/nyc_taxi.duckdb
2026-12-22 19:37:33 | INFO | src.extract.nyc_taxi | Extraction mode: SAMPLE (bundled offline dataset)
2026-12-22 19:37:33 | INFO | src.extract.nyc_taxi | Copied sample yellow_tripdata_2024-01.parquet -> .../data/lake/raw/nyc_taxi/yellow_tripdata_2024-01.parquet (38919 bytes)
2026-12-22 19:37:33 | INFO | src.extract.nyc_taxi | Copied sample yellow_tripdata_2024-02.parquet -> .../data/lake/raw/nyc_taxi/yellow_tripdata_2024-02.parquet (38914 bytes)
2026-12-22 19:37:33 | INFO | src.extract.nyc_taxi | Copied sample yellow_tripdata_2024-03.parquet -> .../data/lake/raw/nyc_taxi/yellow_tripdata_2024-03.parquet (38905 bytes)
2026-12-22 19:37:33 | INFO | __main__ | Extracted 3 source file(s)
2026-12-22 19:37:33 | INFO | src.load.bronze | Bronze write: 605 rows -> .../bronze/nyc_taxi/year=2024/month=01/yellow_tripdata_2024-01.parquet
2026-12-22 19:37:33 | INFO | src.load.bronze | Bronze write: 605 rows -> .../bronze/nyc_taxi/year=2024/month=02/yellow_tripdata_2024-02.parquet
2026-12-22 19:37:33 | INFO | src.load.bronze | Bronze write: 605 rows -> .../bronze/nyc_taxi/year=2024/month=03/yellow_tripdata_2024-03.parquet
2026-12-22 19:37:33 | INFO | src.load.bronze | Bronze load complete. 3 file(s) written.
2026-12-22 19:37:33 | INFO | src.load.silver | Cleaned yellow_tripdata_2024-01.parquet: 605 -> 600 rows (rejected=5, deduped=0)
2026-12-22 19:37:33 | INFO | src.load.silver | Wrote 5 quarantined rows to .../quarantine/nyc_taxi/year=2024/month=01/yellow_tripdata_2024-01.parquet
2026-12-22 19:37:33 | INFO | src.load.silver | Cleaned yellow_tripdata_2024-02.parquet: 605 -> 600 rows (rejected=5, deduped=0)
2026-12-22 19:37:33 | INFO | src.load.silver | Wrote 5 quarantined rows to .../quarantine/nyc_taxi/year=2024/month=02/yellow_tripdata_2024-02.parquet
2026-12-22 19:37:33 | INFO | src.load.silver | Cleaned yellow_tripdata_2024-03.parquet: 605 -> 600 rows (rejected=5, deduped=0)
2026-12-22 19:37:33 | INFO | src.load.silver | Wrote 5 quarantined rows to .../quarantine/nyc_taxi/year=2024/month=03/yellow_tripdata_2024-03.parquet
2026-12-22 19:37:33 | INFO | src.load.silver | Silver load complete. 3 file(s) written.
2026-12-22 19:37:33 | INFO | __main__ | === Pipeline COMPLETE in 0.44s ===
```

**What this proves:** extraction, Bronze landing with lineage, Silver cleaning with validation + quarantine (15 bad rows quarantined across 3 files), and partitioned Parquet outputs.

## 2) Gold Build (dbt seed + run)

Commands:

```bash
export WAREHOUSE_PATH="$(pwd)/data/warehouse/nyc_taxi.duckdb"
cd dbt_project
../.venv/bin/dbt seed --profiles-dir .
../.venv/bin/dbt run  --profiles-dir .
```

Result (actual run):

```text
1 of 1 OK loaded seed file main_reference.taxi_zone_lookup ............. [INSERT 265 in 1.58s]
Done. PASS=1 WARN=0 ERROR=0 SKIP=0 NO-OP=0 REUSED=0 TOTAL=1

...
6 of 7 OK created sql table model main_marts.dim_date .................. [OK in 2.02s]
7 of 7 OK created sql table model main_marts.fct_trips ................. [OK in 2.07s]

Finished running 5 table models, 2 view models in 0 hours 0 minutes and 23.83 seconds (23.83s).
Completed successfully
Done. PASS=7 WARN=0 ERROR=0 SKIP=0 NO-OP=0 REUSED=0 TOTAL=7
```

**What this proves:** the Gold star schema (dimensions + fact) was built in DuckDB from the Silver layer using dbt.

## 3) Data Quality Tests (dbt test)

Command:

```bash
cd dbt_project
../.venv/bin/dbt test --profiles-dir .
```

Result (actual run):

```text
...
44 of 46 PASS unique_dim_payment_type_payment_type_id .................. [PASS in 1.03s]
45 of 46 PASS unique_dim_vendor_vendor_id .............................. [PASS in 0.90s]
46 of 46 PASS unique_fct_trips_trip_id ................................. [PASS in 1.06s]

Finished running 46 data tests in 0 hours 0 minutes and 28.77 seconds (28.77s).
Completed successfully
Done. PASS=46 WARN=0 ERROR=0 SKIP=0 NO-OP=0 REUSED=0 TOTAL=46
```

**What this proves:** uniqueness, not-null, accepted-values, referential-integrity, and custom business-rule tests all pass.

## 4) Warehouse Verification (Gold query)

Command:

```bash
.venv/bin/python - <<'PY'
import duckdb
con = duckdb.connect('data/warehouse/nyc_taxi.duckdb', read_only=True)
for t in ['main_marts.fct_trips','main_marts.dim_location','main_marts.dim_date','main_marts.dim_payment_type','main_marts.dim_vendor']:
    print(t, con.execute(f'select count(*) from {t}').fetchone()[0])
con.close()
PY
```

Output:

```text
main_marts.fct_trips 1800
main_marts.dim_location 265
main_marts.dim_date 84
main_marts.dim_payment_type 6
main_marts.dim_vendor 2
```

**What this proves:** the fact table and all dimensions are populated and queryable for BI consumption.

## 5) Python Unit Tests

Command:

```bash
.venv/bin/python -m pytest -q
```

Output:

```text
...                                                                      [100%]
3 passed in 22.59s
```

## 6) Dashboard

Command:

```bash
streamlit run src/dashboard/app.py
```

The dashboard reads the Gold marts from DuckDB and displays KPIs (total trips, revenue, avg fare, avg distance, avg tip %, avg duration), revenue by day, trips by payment type, top pickup zones, and average tip % by hour. Open the printed local URL (default `http://localhost:8501`) in VS Code's browser/port preview.

## 7) CI (GitHub Actions "in action")

The workflow at `.github/workflows/ci.yml` runs the full pipeline end-to-end on every push (install -> EL sample run -> dbt seed/run/test -> pytest -> dbt docs generate -> upload artifacts). Once the repository is pushed to GitHub, the Actions tab shows the pipeline executing live — which is the "see it in action" proof for a recruiter.
