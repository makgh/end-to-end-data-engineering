# Stage 2: dbt warehouse, cleaning, dedup, incremental, tests, marts (KR2, KR4)

## What dbt is, in Laravel terms

dbt turns `SELECT` statements into tables and views, in dependency order. Each `.sql`
file in `warehouse/models/` is one model; `{{ ref('other_model') }}` declares a dependency
(think Eloquent relationships, but between tables), and dbt builds the DAG from those refs.
`dbt build` runs seeds, models, unit tests and data tests in that order, and stops
downstream models when a test on an upstream model fails.

## Layers

```
raw (Python ingestion)        staging (views)          intermediate (views)        marts (tables)
raw.yellow_trips  ──────────> stg_yellow_trips ──┐
raw.green_trips   ──────────> stg_green_trips  ──┴──> int_trips_flagged ──> int_trips_cleaned ──> fct_trips (incremental)
                                                            │                                       ├─> mart_monthly_zone_revenue  (output A)
                                                            └──> dq_trip_quality                    └─> mart_daily_demand_weather ─> mart_weather_impact (output B)
raw.weather_daily ──────────> stg_weather_daily ─────────────────────────────────────────────────────────┘
seeds: taxi_zone_lookup, payment_type_lookup ──> dim_zones, fct_trips enrichment
```

| Layer | Job | Rule of thumb |
|---|---|---|
| staging | Rename, cast, one row per raw row | No business logic, no filtering |
| intermediate | Union services, surrogate key, cleaning rules, dedup | Where data gets trustworthy |
| marts | Facts, dimensions, analytics tables | What dashboards and people query |

## Cleaning rules (`int_trips_flagged`)

Each row gets a `rejection_reason` (first rule that fails) or null:
missing timestamp, dropoff before pickup, duration over 24 h, pickup outside the
file's month, missing location, distance negative or over 200 miles, negative amounts.
Rows are flagged, not silently deleted, so `dq_trip_quality` can report how many each rule removed.

## Deduplication (`int_trips_cleaned`)

TLC has no trip id. `trip_id` is an md5 over service, vendor, pickup/dropoff time,
locations, distance and total (`macros/surrogate_key.sql`, same idea as
`dbt_utils.generate_surrogate_key`). Then `row_number() over (partition by trip_id order by loaded_at desc)`
keeps one row per trip, the most recently loaded copy.

## Incremental processing (`fct_trips`)

- First run builds the whole table.
- Later runs select only rows with `loaded_at` newer than the table's `max(loaded_at)` minus a
  3-day lookback, then `delete+insert` on `trip_id`: reprocessed trips replace their old
  rows. Same idea as an upsert keyed on an idempotency key.
- `make dbt-full-refresh` rebuilds from scratch. Tests prove both paths give the same result.
- Caveat: if a reloaded month has *fewer* trips than before, the missing ones stay until a full refresh.

## Data quality

| Kind | Where | Examples |
|---|---|---|
| Generic tests | `_*.yml` | `unique`/`not_null` on `trip_id`, `accepted_values` on `service_type`, `relationships` to `dim_zones` (warn) |
| Custom generic test | `tests/generic/positive.sql` | trips per mart row > 0 |
| Singular tests | `tests/*.sql` | durations valid, mart grain unique, mart totals reconcile with `fct_trips`, rejection rate under 10% (warn) |
| Unit tests | `_intermediate.yml` | cleaning rules tag the right rows; dedup keeps the latest copy |
| Contracts | `_analytics.yml` | both analytics marts fail the build if a column name or type changes |
| Source freshness | `_sources.yml` | weather stale after 2 days warns, 5 days errors; taxi 45/90 days (TLC lag) |
| Report table | `marts.dq_trip_quality` | per file: raw, rejected by rule, duplicates removed, clean |

## Analytics outputs

- **A, `mart_monthly_zone_revenue`:** trips, revenue, average fare/distance/duration and
  credit-card tip % per month, service and pickup zone (with borough).
- **B, `mart_weather_impact`:** average trips per day, change vs baseline, fare, distance and tip %
  per rain bucket and per temperature bucket, split weekday/weekend (the weekday effect is
  bigger than most weather effects and would otherwise hide them).

Tip % uses credit-card trips only: TLC does not record cash tips, so including cash would understate tips.

## Run it

```bash
make ingest            # stage 1: raw data
make dbt-build         # build + test everything
make dbt-docs          # browse models and the lineage graph at localhost:8080
uv run pytest tests/test_dbt_warehouse.py   # offline: builds dbt on generated sample data
```
