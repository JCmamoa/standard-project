"""
Build the Gold layer (star schema) directly with DuckDB SQL as a portable fallback.

The primary/production transformation path is dbt (`dbt run`), which builds the same
models. This module exists so the pipeline can produce a fully queryable Gold layer
even in minimal environments (and is also used by the dashboard as a fallback).
"""
from __future__ import annotations

from pathlib import Path

import duckdb

from src.config import Settings, ensure_directories, get_settings
from src.utils.logging import get_logger

logger = get_logger(__name__)


def _sql_path(path: Path) -> str:
    # DuckDB expects forward slashes
    return str(path).replace("\\", "/")


def build_gold(settings: Settings | None = None) -> dict[str, int]:
    settings = settings or get_settings()
    ensure_directories(settings)

    silver_glob = _sql_path(settings.silver_dir / "**" / "*.parquet")
    zones_csv = _sql_path(settings.project_root / "dbt_project" / "seeds" / "taxi_zone_lookup.csv")
    gold_dir = settings.gold_dir
    gold_dir.mkdir(parents=True, exist_ok=True)

    con = duckdb.connect(str(settings.warehouse_path))
    try:
        con.execute("INSTALL parquet; LOAD parquet;")

        # Staging view over silver
        con.execute(f"""
            CREATE OR REPLACE VIEW stg_trips AS
            SELECT
                CAST(VendorID AS INTEGER) AS vendor_id,
                CAST(RatecodeID AS INTEGER) AS rate_code_id,
                CAST(PULocationID AS INTEGER) AS pickup_location_id,
                CAST(DOLocationID AS INTEGER) AS dropoff_location_id,
                CAST(payment_type AS INTEGER) AS payment_type_id,
                CAST(tpep_pickup_datetime AS TIMESTAMP) AS pickup_at,
                CAST(tpep_dropoff_datetime AS TIMESTAMP) AS dropoff_at,
                CAST(pickup_date AS DATE) AS pickup_date,
                CAST(pickup_hour AS INTEGER) AS pickup_hour,
                CAST(passenger_count AS INTEGER) AS passenger_count,
                CAST(trip_distance AS DOUBLE) AS trip_distance_miles,
                CAST(trip_duration_minutes AS DOUBLE) AS trip_duration_minutes,
                CAST(fare_amount AS DOUBLE) AS fare_amount,
                CAST(extra AS DOUBLE) AS extra_amount,
                CAST(mta_tax AS DOUBLE) AS mta_tax_amount,
                CAST(tip_amount AS DOUBLE) AS tip_amount,
                CAST(tolls_amount AS DOUBLE) AS tolls_amount,
                CAST(improvement_surcharge AS DOUBLE) AS improvement_surcharge_amount,
                CAST(congestion_surcharge AS DOUBLE) AS congestion_surcharge_amount,
                CAST(airport_fee AS DOUBLE) AS airport_fee_amount,
                CAST(total_amount AS DOUBLE) AS total_amount,
                UPPER(TRIM(CAST(store_and_fwd_flag AS VARCHAR))) AS store_and_fwd_flag,
                CAST(_source_file AS VARCHAR) AS source_file,
                CAST(_ingested_at_utc AS VARCHAR) AS ingested_at_utc
            FROM read_parquet('{silver_glob}', hive_partitioning=true)
            WHERE tpep_pickup_datetime IS NOT NULL
              AND tpep_dropoff_datetime IS NOT NULL
        """)

        con.execute("""
            CREATE OR REPLACE VIEW int_trips AS
            SELECT
                md5(concat_ws('||',
                    COALESCE(CAST(vendor_id AS VARCHAR), ''),
                    COALESCE(CAST(pickup_at AS VARCHAR), ''),
                    COALESCE(CAST(dropoff_at AS VARCHAR), ''),
                    COALESCE(CAST(pickup_location_id AS VARCHAR), ''),
                    COALESCE(CAST(dropoff_location_id AS VARCHAR), ''),
                    COALESCE(CAST(fare_amount AS VARCHAR), ''),
                    COALESCE(CAST(total_amount AS VARCHAR), '')
                )) AS trip_id,
                *,
                EXTRACT(year FROM pickup_at)::INTEGER AS pickup_year,
                EXTRACT(month FROM pickup_at)::INTEGER AS pickup_month,
                EXTRACT(dow FROM pickup_at)::INTEGER AS pickup_day_of_week,
                strftime(pickup_at, '%A') AS pickup_day_name,
                CASE WHEN trip_duration_minutes > 0
                     THEN trip_distance_miles / (trip_duration_minutes / 60.0)
                     ELSE NULL END AS avg_speed_mph,
                CASE WHEN total_amount > 0 THEN ROUND((tip_amount / total_amount) * 100, 2) ELSE 0 END AS tip_pct,
                CASE payment_type_id
                    WHEN 1 THEN 'Credit card' WHEN 2 THEN 'Cash' WHEN 3 THEN 'No charge'
                    WHEN 4 THEN 'Dispute' WHEN 5 THEN 'Unknown' WHEN 6 THEN 'Voided trip'
                    ELSE 'Other' END AS payment_type_name,
                CASE rate_code_id
                    WHEN 1 THEN 'Standard rate' WHEN 2 THEN 'JFK' WHEN 3 THEN 'Newark'
                    WHEN 4 THEN 'Nassau or Westchester' WHEN 5 THEN 'Negotiated fare'
                    WHEN 6 THEN 'Group ride' WHEN 99 THEN 'Unknown'
                    ELSE 'Other' END AS rate_code_name,
                CASE vendor_id
                    WHEN 1 THEN 'Creative Mobile Technologies'
                    WHEN 2 THEN 'Curb Mobility'
                    ELSE 'Unknown' END AS vendor_name
            FROM stg_trips
        """)

        # Dimensions
        con.execute("""
            CREATE OR REPLACE TABLE dim_date AS
            SELECT
                CAST(strftime(pickup_date, '%Y%m%d') AS INTEGER) AS date_key,
                pickup_date AS date_day,
                EXTRACT(year FROM pickup_date)::INTEGER AS year,
                EXTRACT(month FROM pickup_date)::INTEGER AS month,
                EXTRACT(day FROM pickup_date)::INTEGER AS day_of_month,
                EXTRACT(dow FROM pickup_date)::INTEGER AS day_of_week,
                strftime(pickup_date, '%A') AS day_name,
                strftime(pickup_date, '%B') AS month_name,
                CASE WHEN EXTRACT(dow FROM pickup_date) IN (0, 6) THEN true ELSE false END AS is_weekend
            FROM (SELECT DISTINCT pickup_date FROM int_trips WHERE pickup_date IS NOT NULL)
            ORDER BY date_day
        """)

        con.execute("""
            CREATE OR REPLACE TABLE dim_payment_type AS
            SELECT * FROM (VALUES
                (1, 'Credit card'), (2, 'Cash'), (3, 'No charge'),
                (4, 'Dispute'), (5, 'Unknown'), (6, 'Voided trip')
            ) AS t(payment_type_id, payment_type_name)
        """)

        con.execute("""
            CREATE OR REPLACE TABLE dim_vendor AS
            SELECT * FROM (VALUES
                (1, 'Creative Mobile Technologies'),
                (2, 'Curb Mobility')
            ) AS t(vendor_id, vendor_name)
        """)

        con.execute(f"""
            CREATE OR REPLACE TABLE dim_location AS
            SELECT
                CAST(LocationID AS INTEGER) AS location_id,
                CAST(Borough AS VARCHAR) AS borough,
                CAST(Zone AS VARCHAR) AS zone_name,
                CAST(service_zone AS VARCHAR) AS service_zone
            FROM read_csv_auto('{zones_csv}', header=true)
        """)

        con.execute("""
            CREATE OR REPLACE TABLE fct_trips AS
            SELECT
                trip_id,
                CAST(strftime(pickup_date, '%Y%m%d') AS INTEGER) AS pickup_date_key,
                vendor_id,
                payment_type_id,
                rate_code_id,
                pickup_location_id,
                dropoff_location_id,
                pickup_at,
                dropoff_at,
                pickup_year,
                pickup_month,
                pickup_day_of_week,
                pickup_day_name,
                pickup_hour,
                passenger_count,
                trip_distance_miles,
                trip_duration_minutes,
                avg_speed_mph,
                fare_amount,
                extra_amount,
                mta_tax_amount,
                tip_amount,
                tolls_amount,
                improvement_surcharge_amount,
                congestion_surcharge_amount,
                airport_fee_amount,
                total_amount,
                tip_pct,
                source_file,
                ingested_at_utc
            FROM int_trips
        """)

        # Export Gold tables as Parquet (lakehouse Gold layer) for portability
        for table in ["dim_date", "dim_payment_type", "dim_vendor", "dim_location", "fct_trips"]:
            out = _sql_path(gold_dir / f"{table}.parquet")
            con.execute(f"COPY {table} TO '{out}' (FORMAT PARQUET, COMPRESSION SNAPPY)")
            logger.info("Gold export: %s -> %s", table, out)

        counts = {}
        for table in ["dim_date", "dim_payment_type", "dim_vendor", "dim_location", "fct_trips"]:
            counts[table] = con.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
            logger.info("Gold table %s: %s rows", table, counts[table])

        return counts
    finally:
        con.close()


def main() -> None:
    counts = build_gold()
    for k, v in counts.items():
        print(f"{k}: {v}")


if __name__ == "__main__":
    main()
