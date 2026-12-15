{{
    config(
        materialized='incremental',
        unique_key='trip_id',
        incremental_strategy='delete+insert',
        on_schema_change='append_new_columns'
    )
}}
-- One row per valid, deduplicated taxi trip, enriched with zone and payment names.
--
-- Incremental: on a normal run only rows loaded since the newest loaded_at already in
-- this table (minus a small lookback) are processed. delete+insert on trip_id means a
-- reprocessed trip replaces its old row instead of duplicating it.
-- `dbt build --full-refresh` rebuilds the table from scratch.
with trips as (
    select * from {{ ref('int_trips_cleaned') }}
    {% if is_incremental() %}
    where loaded_at > (
        select coalesce(max(loaded_at), '1900-01-01'::timestamptz)
               - interval '{{ var("incremental_lookback_days") }} days'
        from {{ this }}
    )
    {% endif %}
),

zones as (
    select * from {{ ref('dim_zones') }}
),

payment_types as (
    select * from {{ ref('payment_type_lookup') }}
)

select
    t.trip_id,
    t.service_type,
    t.vendor_id,
    t.rate_code_id,
    t.trip_type,
    t.pickup_datetime,
    t.dropoff_datetime,
    cast(t.pickup_datetime as date)                                   as pickup_date,
    cast(date_trunc('month', t.pickup_datetime) as date)              as pickup_month,
    date_diff('second', t.pickup_datetime, t.dropoff_datetime) / 60.0 as trip_duration_minutes,
    t.pickup_location_id,
    pz.borough                                                        as pickup_borough,
    pz.zone                                                           as pickup_zone,
    t.dropoff_location_id,
    dz.borough                                                        as dropoff_borough,
    dz.zone                                                           as dropoff_zone,
    t.passenger_count,
    t.trip_distance,
    t.payment_type,
    coalesce(p.description, 'Unknown')                                as payment_type_description,
    t.fare_amount,
    t.extra,
    t.mta_tax,
    t.tip_amount,
    t.tolls_amount,
    t.improvement_surcharge,
    t.congestion_surcharge,
    t.total_amount,
    t.source_file,
    t.loaded_at
from trips t
left join zones pz on t.pickup_location_id = pz.location_id
left join zones dz on t.dropoff_location_id = dz.location_id
left join payment_types p on t.payment_type = p.payment_type
