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

DBT = uv run dbt --project-dir warehouse --profiles-dir warehouse

dbt-build:      ## seeds, models (incremental), unit tests and data tests, in DAG order
	$(DBT) build

dbt-full-refresh: ## rebuild incremental models from scratch
	$(DBT) build --full-refresh

dbt-freshness:  ## check how recently each raw source was loaded
	$(DBT) source freshness

dbt-docs:       ## generate and serve the dbt docs site (lineage graph) on localhost:8080
	$(DBT) docs generate && $(DBT) docs serve

clean:          ## delete local raw files and the warehouse (they are rebuilt by `make ingest`)
	rm -rf data/ warehouse/target warehouse/logs
