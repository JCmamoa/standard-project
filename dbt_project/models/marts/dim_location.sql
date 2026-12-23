{{ config(materialized='table') }}

-- Taxi zone lookup based on NYC TLC Taxi Zone Lookup table.
-- Source: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
select
    cast(LocationID as integer) as location_id,
    cast(Borough as varchar) as borough,
    cast(Zone as varchar) as zone_name,
    cast(service_zone as varchar) as service_zone
from {{ ref('taxi_zone_lookup') }}
