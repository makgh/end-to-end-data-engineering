-- Revenue mart must add up to the fact table: nothing dropped or double counted.
with mart as (select sum(trips) as trips from {{ ref('mart_monthly_zone_revenue') }}),
     fct  as (select count(*)   as trips from {{ ref('fct_trips') }})
select mart.trips as mart_trips, fct.trips as fct_trips
from mart, fct
where mart.trips <> fct.trips
