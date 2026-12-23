{{ config(materialized='table') }}

with trips as (
    select * from {{ ref('int_trips_enriched') }}
)

select
    trip_id,

    -- dimension keys
    cast(strftime(pickup_date, '%Y%m%d') as integer) as pickup_date_key,
    vendor_id,
    payment_type_id,
    rate_code_id,
    pickup_location_id,
    dropoff_location_id,

    -- degenerate / descriptive
    pickup_at,
    dropoff_at,
    pickup_year,
    pickup_month,
    pickup_day_of_week,
    pickup_day_name,
    pickup_hour,

    -- measures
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

    -- metadata
    source_file,
    ingested_at_utc

from trips
