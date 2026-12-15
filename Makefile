.PHONY: setup test ingest ingest-taxi ingest-weather check status clean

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

clean:          ## delete local raw files and the warehouse (they are rebuilt by `make ingest`)
	rm -rf data/
