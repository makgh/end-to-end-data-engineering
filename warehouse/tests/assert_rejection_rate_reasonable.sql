{{ config(severity='warn', warn_if='>0') }}
-- Warn when a source file loses more than 10% of its rows to cleaning rules:
-- that usually means a schema or source change, not just dirty data.
select source_file, rejected_share
from {{ ref('dq_trip_quality') }}
where rejected_share > 0.10
