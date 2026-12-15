-- Daily NYC weather with readable names and analysis buckets.
select
    location,
    date                                                  as weather_date,
    weather_code,
    temperature_2m_max                                    as temp_max_c,
    temperature_2m_min                                    as temp_min_c,
    temperature_2m_mean                                   as temp_mean_c,
    precipitation_sum                                     as precipitation_mm,
    rain_sum                                              as rain_mm,
    snowfall_sum                                          as snowfall_cm,
    wind_speed_10m_max                                    as wind_speed_max_kmh,
    {{ rain_bucket('precipitation_sum') }}                as rain_bucket,
    {{ temperature_bucket('temperature_2m_mean') }}       as temperature_bucket,
    _loaded_at                                            as loaded_at
from {{ source('raw', 'weather_daily') }}
