-- Analytics output A: monthly demand and revenue by service and pickup zone.
-- Grain: one row per (pickup_month, service_type, pickup_location_id).
-- Tip percentage uses credit-card trips only: cash tips are not recorded by TLC.
select
    pickup_month,
    service_type,
    pickup_location_id,
    coalesce(pickup_borough, 'Unknown')                         as pickup_borough,
    coalesce(pickup_zone, 'Unknown')                            as pickup_zone,
    count(*)                                                    as trips,
    round(sum(total_amount), 2)                                 as total_revenue,
    round(sum(fare_amount), 2)                                  as fare_revenue,
    round(avg(fare_amount), 2)                                  as avg_fare,
    round(avg(trip_distance), 2)                                as avg_trip_distance_miles,
    round(avg(trip_duration_minutes), 1)                        as avg_trip_duration_minutes,
    round(
        sum(tip_amount) filter (where payment_type = 1)
        / nullif(sum(fare_amount) filter (where payment_type = 1), 0) * 100, 1
    )                                                           as credit_card_tip_pct
from {{ ref('fct_trips') }}
group by all
