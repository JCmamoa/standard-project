-- Fails if trip duration is outside a reasonable range (0 to 24 hours).
select
    trip_id,
    trip_duration_minutes
from {{ ref('fct_trips') }}
where trip_duration_minutes < 0
   or trip_duration_minutes > 1440
