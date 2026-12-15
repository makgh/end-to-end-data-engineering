-- The mart must have exactly one row per month, service and pickup zone.
select pickup_month, service_type, pickup_location_id, count(*) as n
from {{ ref('mart_monthly_zone_revenue') }}
group by all
having count(*) > 1
