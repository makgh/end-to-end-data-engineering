.PHONY: docker-build docker-run docker-dashboard docker-shell docker-clean dashboard setup test ingest ingest-taxi ingest-weather check status run run-text backfill history dbt-build dbt-full-refresh dbt-freshness dbt-docs clean

setup:          ## install Python and all dependencies (incl. dashboard) into .venv
	uv sync --all-groups

test:           ## run all tests offline: unit, dbt integration, end-to-end, dashboard
	uv run --all-groups pytest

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

run:            ## the whole pipeline: ingest, raw checks, dbt build, freshness (JSON logs)
	uv run python -m pipeline run

run-text:       ## same, with human-readable logs
	uv run python -m pipeline run --text-logs

backfill:       ## reload months, e.g. make backfill MONTHS="2026-04 2026-05"
	uv run python -m pipeline run --backfill $(MONTHS)

history:        ## recent runs and step outcomes from ops.run_log
	uv run python -m pipeline history

DBT_DIRS = --project-dir warehouse --profiles-dir warehouse

dbt-build:      ## seeds, models (incremental), unit tests and data tests, in DAG order
	uv run dbt build $(DBT_DIRS)

dbt-full-refresh: ## rebuild incremental models from scratch
	uv run dbt build --full-refresh $(DBT_DIRS)

dbt-freshness:  ## check how recently each raw source was loaded
	uv run dbt source freshness $(DBT_DIRS)

dbt-docs:       ## generate and serve the dbt docs site (lineage graph) on localhost:8080
	uv run dbt docs generate $(DBT_DIRS) && uv run dbt docs serve $(DBT_DIRS)

dashboard:      ## open the Streamlit dashboard on localhost:8501
	uv run --group dashboard streamlit run dashboard/app.py

docker-build:   ## build the project image (everything inside, nothing to install but Docker)
	docker compose build

docker-run:     ## one full pipeline run inside a container
	docker compose run --rm pipeline

docker-dashboard: ## dashboard container on http://localhost:8501
	docker compose up dashboard

docker-shell:   ## a shell inside the image, e.g. to run dbt or python by hand
	docker compose run --rm pipeline bash

docker-clean:   ## stop containers and DELETE the warehouse volume
	docker compose down -v

clean:          ## delete local raw files and the warehouse (they are rebuilt by `make ingest`)
	rm -rf data/ warehouse/target warehouse/logs
