-- Fails if any negative monetary amounts are present in the fact table.
select
    trip_id,
    fare_amount,
    total_amount,
    tip_amount
from {{ ref('fct_trips') }}
where fare_amount < 0
   or total_amount < 0
   or tip_amount < 0
   or tolls_amount < 0
