{{ config(materialized='table') }}

with dates as (
    select distinct pickup_date as date_day
    from {{ ref('int_trips_enriched') }}
    where pickup_date is not null
)

select
    cast(strftime(date_day, '%Y%m%d') as integer) as date_key,
    date_day,
    extract('year' from date_day)::integer as year,
    extract('month' from date_day)::integer as month,
    extract('day' from date_day)::integer as day_of_month,
    extract('dow' from date_day)::integer as day_of_week,
    strftime(date_day, '%A') as day_name,
    strftime(date_day, '%B') as month_name,
    case when extract('dow' from date_day) in (0, 6) then true else false end as is_weekend
from dates
order by date_day
