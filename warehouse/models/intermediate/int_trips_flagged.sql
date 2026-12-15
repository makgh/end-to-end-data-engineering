-- Yellow and green trips in one shape, each row given:
--   trip_id           surrogate key over the columns that identify a trip (no natural id exists)
--   source_month      the YYYY-MM of the file the row came from
--   rejection_reason  why the row fails a cleaning rule, or null when it is valid
-- Nothing is removed here, so the data quality mart can count every rejection.
with unioned as (
    select * from {{ ref('stg_yellow_trips') }}
    union all by name
    select * from {{ ref('stg_green_trips') }}
),

keyed as (
    select
        {{ surrogate_key([
            'service_type', 'vendor_id', 'pickup_datetime', 'dropoff_datetime',
            'pickup_location_id', 'dropoff_location_id', 'trip_distance', 'total_amount'
        ]) }}                                                   as trip_id,
        regexp_extract(source_file, '(\d{4}-\d{2})', 1)          as source_month,
        *
    from unioned
)

select
    *,
    case
        when pickup_datetime is null or dropoff_datetime is null
            then 'missing_timestamp'
        when dropoff_datetime < pickup_datetime
            then 'dropoff_before_pickup'
        when date_diff('second', pickup_datetime, dropoff_datetime)
             > {{ var('max_trip_duration_hours') }} * 3600
            then 'duration_too_long'
        when strftime(pickup_datetime, '%Y-%m') <> source_month
            then 'pickup_outside_file_month'
        when pickup_location_id is null or dropoff_location_id is null
            then 'missing_location'
        when trip_distance < 0 or trip_distance > {{ var('max_trip_distance_miles') }}
            then 'invalid_distance'
        when fare_amount < 0 or total_amount < 0
            then 'negative_amount'
        else null
    end as rejection_reason
from keyed
