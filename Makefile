.PHONY: setup test ingest ingest-taxi ingest-weather check status dbt-build dbt-full-refresh dbt-freshness dbt-docs clean

setup:          ## install Python and all dependencies into .venv
	uv sync

test:           ## run the unit tests (no network needed)
	uv run pytest

ingest:         ## ingest every source, then run raw data quality checks
	uv run python -m ingestion all

ingest-taxi:
	uv run python -m ingestion taxi

ingest-weather:
	uv run python -m ingestion weather

check:
	uv run python -m ingestion check

status:         ## show raw table sizes and the latest loads
	uv run python -m ingestion status

DBT_DIRS = --project-dir warehouse --profiles-dir warehouse

dbt-build:      ## seeds, models (incremental), unit tests and data tests, in DAG order
	uv run dbt build $(DBT_DIRS)

dbt-full-refresh: ## rebuild incremental models from scratch
	uv run dbt build --full-refresh $(DBT_DIRS)

dbt-freshness:  ## check how recently each raw source was loaded
	uv run dbt source freshness $(DBT_DIRS)

dbt-docs:       ## generate and serve the dbt docs site (lineage graph) on localhost:8080
	uv run dbt docs generate $(DBT_DIRS) && uv run dbt docs serve $(DBT_DIRS)

clean:          ## delete local raw files and the warehouse (they are rebuilt by `make ingest`)
	rm -rf data/ warehouse/target warehouse/logs
