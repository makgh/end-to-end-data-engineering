-- Data quality report per source file: how many raw rows came in, how many each
-- cleaning rule rejected, how many duplicates were removed, and how many survived.
with flagged as (
    select source_file, service_type, trip_id, rejection_reason
    from {{ ref('int_trips_flagged') }}
),

per_file as (
    select
        source_file,
        any_value(service_type)                                 as service_type,
        count(*)                                                as raw_rows,
        count(*) filter (where rejection_reason is not null)    as rejected_rows,
        count(*) filter (where rejection_reason is null)        as valid_rows,
        count(distinct trip_id) filter (where rejection_reason is null) as unique_valid_trips
    from flagged
    group by source_file
),

reasons as (
    select
        source_file,
        {% for reason in ['missing_timestamp', 'dropoff_before_pickup', 'duration_too_long',
                          'pickup_outside_file_month', 'missing_location', 'invalid_distance',
                          'negative_amount'] %}
        count(*) filter (where rejection_reason = '{{ reason }}') as rejected_{{ reason }}{{ "," if not loop.last }}
        {% endfor %}
    from flagged
    group by source_file
)

select
    p.source_file,
    p.service_type,
    p.raw_rows,
    p.rejected_rows,
    round(p.rejected_rows / p.raw_rows, 4)          as rejected_share,
    p.valid_rows - p.unique_valid_trips             as duplicate_rows_removed,
    p.unique_valid_trips                            as clean_rows,
    r.* exclude (source_file)
from per_file p
join reasons r using (source_file)
order by p.source_file
