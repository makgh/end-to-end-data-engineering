-- Valid, deduplicated trips. TLC files contain exact repeats of the same trip;
-- keep one row per trip_id, preferring the most recently loaded copy.
with valid as (
    select * exclude (rejection_reason)
    from {{ ref('int_trips_flagged') }}
    where rejection_reason is null
)

select * exclude (row_num)
from (
    select
        *,
        row_number() over (
            partition by trip_id
            order by loaded_at desc, source_file desc
        ) as row_num
    from valid
)
where row_num = 1
