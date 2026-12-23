{{ config(materialized='view') }}

with source as (
    select *
    from read_parquet('../data/lake/silver/nyc_taxi/**/*.parquet', hive_partitioning = true)
),

renamed as (
    select
        -- identifiers / keys
        cast(VendorID as integer) as vendor_id,
        cast(RatecodeID as integer) as rate_code_id,
        cast(PULocationID as integer) as pickup_location_id,
        cast(DOLocationID as integer) as dropoff_location_id,
        cast(payment_type as integer) as payment_type_id,

        -- timestamps
        cast(tpep_pickup_datetime as timestamp) as pickup_at,
        cast(tpep_dropoff_datetime as timestamp) as dropoff_at,
        cast(pickup_date as date) as pickup_date,
        cast(pickup_hour as integer) as pickup_hour,

        -- trip measures
        cast(passenger_count as integer) as passenger_count,
        cast(trip_distance as double) as trip_distance_miles,
        cast(trip_duration_minutes as double) as trip_duration_minutes,

        -- money
        cast(fare_amount as double) as fare_amount,
        cast(extra as double) as extra_amount,
        cast(mta_tax as double) as mta_tax_amount,
        cast(tip_amount as double) as tip_amount,
        cast(tolls_amount as double) as tolls_amount,
        cast(improvement_surcharge as double) as improvement_surcharge_amount,
        cast(congestion_surcharge as double) as congestion_surcharge_amount,
        cast(airport_fee as double) as airport_fee_amount,
        cast(total_amount as double) as total_amount,

        -- flags / metadata
        upper(trim(cast(store_and_fwd_flag as varchar))) as store_and_fwd_flag,
        cast(_source_file as varchar) as source_file,
        cast(_ingested_at_utc as varchar) as ingested_at_utc,
        cast(_is_valid as boolean) as is_valid

    from source
    where tpep_pickup_datetime is not null
      and tpep_dropoff_datetime is not null
)

select * from renamed
