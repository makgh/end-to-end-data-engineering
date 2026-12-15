-- No trip in the fact table may end before it starts or last longer than the configured max.
select trip_id, trip_duration_minutes
from {{ ref('fct_trips') }}
where trip_duration_minutes < 0
   or trip_duration_minutes > {{ var('max_trip_duration_hours') }} * 60
