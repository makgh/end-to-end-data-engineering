# syntax=docker/dockerfile:1
# One image runs every part of the project: ingestion, dbt, the pipeline runner
# and the Streamlit dashboard. Two stages keep the final image small: the build
# stage has uv and resolves dependencies; the runtime stage only gets the result.

ARG PYTHON_VERSION=3.13

# ---- build stage: install locked dependencies into /app/.venv ------------------
FROM python:${PYTHON_VERSION}-slim AS build
RUN pip install --no-cache-dir uv==0.11.32

ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PYTHON_DOWNLOADS=never

WORKDIR /app
# Dependencies first, code later: Docker caches this layer, so editing code
# does not reinstall dbt and Streamlit on every build.
COPY pyproject.toml uv.lock ./
RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --locked --no-dev --group dashboard --no-install-project

# ---- runtime stage --------------------------------------------------------------
FROM python:${PYTHON_VERSION}-slim AS runtime

ENV PATH="/app/.venv/bin:$PATH" \
    PYTHONUNBUFFERED=1 \
    PIPELINE_DUCKDB_PATH=/app/data/warehouse.duckdb \
    PIPELINE_RAW_DIR=/app/data/raw \
    DBT_SEND_ANONYMOUS_USAGE_STATS=false \
    STREAMLIT_BROWSER_GATHER_USAGE_STATS=false

# Run as an unprivileged user, never root.
RUN useradd --create-home --uid 10001 app
WORKDIR /app
COPY --from=build --chown=app:app /app/.venv /app/.venv
COPY --chown=app:app config ./config
COPY --chown=app:app ingestion ./ingestion
COPY --chown=app:app pipeline ./pipeline
COPY --chown=app:app warehouse ./warehouse
COPY --chown=app:app dashboard ./dashboard
# data/ holds raw files and the DuckDB warehouse; mount a volume here to keep them.
RUN mkdir -p /app/data && chown app:app /app/data
USER app
VOLUME ["/app/data"]

EXPOSE 8501
# Default: one full pipeline run. Override the command for anything else, e.g.
#   docker run IMAGE python -m pipeline run --backfill 2026-04
CMD ["python", "-m", "pipeline", "run"]
