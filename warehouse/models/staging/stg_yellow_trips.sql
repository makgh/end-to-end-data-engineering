-- One row per raw yellow-taxi record, renamed and cast to the shared trip shape.
-- No rows are removed here; cleaning rules live in int_trips_cleaned.
select
    'yellow'                                   as service_type,
    cast(VendorID as integer)                  as vendor_id,
    cast(tpep_pickup_datetime as timestamp)    as pickup_datetime,
    cast(tpep_dropoff_datetime as timestamp)   as dropoff_datetime,
    cast(PULocationID as integer)              as pickup_location_id,
    cast(DOLocationID as integer)              as dropoff_location_id,
    cast(RatecodeID as integer)                as rate_code_id,
    cast(passenger_count as integer)           as passenger_count,
    cast(trip_distance as double)              as trip_distance,
    store_and_fwd_flag,
    1                                          as trip_type,  -- yellow cabs are street-hail only
    coalesce(cast(payment_type as integer), 5) as payment_type,
    cast(fare_amount as double)                as fare_amount,
    cast(extra as double)                      as extra,
    cast(mta_tax as double)                    as mta_tax,
    cast(tip_amount as double)                 as tip_amount,
    cast(tolls_amount as double)               as tolls_amount,
    cast(improvement_surcharge as double)      as improvement_surcharge,
    cast(congestion_surcharge as double)       as congestion_surcharge,
    cast(total_amount as double)               as total_amount,
    _source_file                               as source_file,
    _loaded_at                                 as loaded_at
from {{ source('raw', 'yellow_trips') }}
