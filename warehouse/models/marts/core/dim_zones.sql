-- NYC taxi zones (TLC reference data, loaded as a dbt seed).
select
    locationid    as location_id,
    borough,
    zone,
    service_zone
from {{ ref('taxi_zone_lookup') }}
