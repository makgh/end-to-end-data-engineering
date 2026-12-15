-- Day-level trips joined to that day's weather. Feeds mart_weather_impact and the dashboard.
with daily_trips as (
    select
        pickup_date                                            as trip_date,
        count(*)                                               as trips,
        count(*) filter (where service_type = 'yellow')        as yellow_trips,
        count(*) filter (where service_type = 'green')         as green_trips,
        sum(total_amount)                                      as total_revenue,
        avg(fare_amount)                                       as avg_fare,
        avg(trip_distance)                                     as avg_trip_distance_miles,
        sum(tip_amount) filter (where payment_type = 1)        as card_tips,
        sum(fare_amount) filter (where payment_type = 1)       as card_fares
    from {{ ref('fct_trips') }}
    group by 1
),

weather as (
    select * from {{ ref('stg_weather_daily') }}
)

select
    d.trip_date,
    dayname(d.trip_date)                                       as day_of_week,
    isodow(d.trip_date) in (6, 7)                              as is_weekend,
    d.trips,
    d.yellow_trips,
    d.green_trips,
    round(d.total_revenue, 2)                                  as total_revenue,
    round(d.avg_fare, 2)                                       as avg_fare,
    round(d.avg_trip_distance_miles, 2)                        as avg_trip_distance_miles,
    round(d.card_tips / nullif(d.card_fares, 0) * 100, 1)      as credit_card_tip_pct,
    w.temp_mean_c,
    w.temp_max_c,
    w.precipitation_mm,
    w.snowfall_cm,
    w.rain_bucket,
    w.temperature_bucket
from daily_trips d
-- inner join: a day without weather (not yet in the archive) cannot be analysed for weather
join weather w on w.weather_date = d.trip_date
