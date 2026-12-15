-- Analytics output B: how weather moves taxi demand, fares and tips.
-- One row per (dimension, bucket), for rain and for temperature. Weekdays and weekends
-- are kept apart because the weekday effect on demand is bigger than most weather effects.
with days as (
    select * from {{ ref('mart_daily_demand_weather') }}
),

by_bucket as (
    select 'rain' as dimension, rain_bucket as bucket, is_weekend, * exclude (rain_bucket, temperature_bucket, is_weekend)
    from days
    union all
    select 'temperature', temperature_bucket, is_weekend, * exclude (rain_bucket, temperature_bucket, is_weekend)
    from days
),

baseline as (
    select is_weekend, avg(trips) as avg_trips_all_days
    from days
    group by is_weekend
)

select
    b.dimension,
    b.bucket,
    case when b.is_weekend then 'weekend' else 'weekday' end    as day_type,
    count(*)                                                    as days,
    round(avg(b.trips), 0)                                      as avg_trips_per_day,
    round((avg(b.trips) / any_value(bl.avg_trips_all_days) - 1) * 100, 1)
                                                                as trips_vs_baseline_pct,
    round(avg(b.avg_fare), 2)                                   as avg_fare,
    round(avg(b.avg_trip_distance_miles), 2)                    as avg_trip_distance_miles,
    round(avg(b.credit_card_tip_pct), 1)                        as avg_credit_card_tip_pct
from by_bucket b
join baseline bl using (is_weekend)
group by all
order by b.dimension, b.bucket, day_type
