{{ config(materialized='view') }}

with trips as (
    select * from {{ ref('stg_nyc_taxi__trips') }}
),

enriched as (
    select
        {{ dbt_utils.generate_surrogate_key([
            'vendor_id',
            'pickup_at',
            'dropoff_at',
            'pickup_location_id',
            'dropoff_location_id',
            'fare_amount',
            'total_amount'
        ]) }} as trip_id,

        vendor_id,
        rate_code_id,
        pickup_location_id,
        dropoff_location_id,
        payment_type_id,

        pickup_at,
        dropoff_at,
        pickup_date,
        pickup_hour,
        extract('year' from pickup_at)::integer as pickup_year,
        extract('month' from pickup_at)::integer as pickup_month,
        extract('dow' from pickup_at)::integer as pickup_day_of_week,
        strftime(pickup_at, '%A') as pickup_day_name,

        passenger_count,
        trip_distance_miles,
        trip_duration_minutes,

        case
            when trip_duration_minutes > 0
            then trip_distance_miles / (trip_duration_minutes / 60.0)
            else null
        end as avg_speed_mph,

        fare_amount,
        extra_amount,
        mta_tax_amount,
        tip_amount,
        tolls_amount,
        improvement_surcharge_amount,
        congestion_surcharge_amount,
        airport_fee_amount,
        total_amount,

        case
            when total_amount > 0 then round((tip_amount / total_amount) * 100, 2)
            else 0
        end as tip_pct,

        case
            when payment_type_id = 1 then 'Credit card'
            when payment_type_id = 2 then 'Cash'
            when payment_type_id = 3 then 'No charge'
            when payment_type_id = 4 then 'Dispute'
            when payment_type_id = 5 then 'Unknown'
            when payment_type_id = 6 then 'Voided trip'
            else 'Other'
        end as payment_type_name,

        case
            when rate_code_id = 1 then 'Standard rate'
            when rate_code_id = 2 then 'JFK'
            when rate_code_id = 3 then 'Newark'
            when rate_code_id = 4 then 'Nassau or Westchester'
            when rate_code_id = 5 then 'Negotiated fare'
            when rate_code_id = 6 then 'Group ride'
            when rate_code_id = 99 then 'Unknown'
            else 'Other'
        end as rate_code_name,

        case
            when vendor_id = 1 then 'Creative Mobile Technologies'
            when vendor_id = 2 then 'Curb Mobility'
            else 'Unknown'
        end as vendor_name,

        store_and_fwd_flag,
        source_file,
        ingested_at_utc

    from trips
)

select * from enriched
