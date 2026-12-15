"""Streamlit dashboard over the warehouse marts.

    make dashboard        # or: uv run --group dashboard streamlit run dashboard/app.py

Reads the DuckDB file read-only (PIPELINE_DUCKDB_PATH, default data/warehouse.duckdb),
so it is safe to keep open while the pipeline is not running.
"""

from __future__ import annotations

import os
from pathlib import Path

import altair as alt
import duckdb
import pandas as pd
import streamlit as st

REPO_ROOT = Path(__file__).resolve().parent.parent
DB_PATH = Path(os.environ.get("PIPELINE_DUCKDB_PATH", REPO_ROOT / "data" / "warehouse.duckdb"))
if not DB_PATH.is_absolute():
    DB_PATH = REPO_ROOT / DB_PATH

SERVICE_COLORS = alt.Scale(domain=["yellow", "green"], range=["#E0A400", "#2E8B57"])

st.set_page_config(page_title="NYC taxi pipeline", layout="wide")


@st.cache_data(ttl=300)
def query(sql: str) -> pd.DataFrame:
    with duckdb.connect(str(DB_PATH), read_only=True) as con:
        return con.execute(sql).df()


def has_table(schema: str, table: str) -> bool:
    df = query(
        "select count(*) as n from information_schema.tables "
        f"where table_schema = '{schema}' and table_name = '{table}'"
    )
    return bool(df.n.iloc[0])


st.title("NYC taxi demand, revenue and weather")

if not DB_PATH.exists() or not has_table("marts", "fct_trips"):
    st.warning(f"No warehouse found at `{DB_PATH}`. Run `make run` (or download the "
               "`warehouse-duckdb` artifact from the pipeline workflow) first.")
    st.stop()

monthly = query("select * from marts.mart_monthly_zone_revenue")
daily = query("select * from marts.mart_daily_demand_weather order by trip_date")
impact = query("select * from marts.mart_weather_impact")

months = sorted(monthly.pickup_month.unique())
st.caption(
    f"{len(months)} month(s) of TLC trip records, {pd.Timestamp(months[0]):%b %Y} to "
    f"{pd.Timestamp(months[-1]):%b %Y}, joined to Open-Meteo daily weather for NYC."
)

# ---- KPIs --------------------------------------------------------------------------
card = query("""
    select sum(tip_amount) filter (where payment_type = 1)
           / nullif(sum(fare_amount) filter (where payment_type = 1), 0) * 100 as tip_pct
    from marts.fct_trips
""").tip_pct.iloc[0]
k1, k2, k3, k4 = st.columns(4)
k1.metric("Trips", f"{monthly.trips.sum():,.0f}")
k2.metric("Revenue", f"${monthly.total_revenue.sum():,.0f}")
k3.metric("Average fare", f"${(monthly.fare_revenue.sum() / monthly.trips.sum()):,.2f}")
k4.metric("Card tip rate", f"{card:.1f}%" if pd.notna(card) else "n/a",
          help="Tips as a share of fares, credit-card trips only: cash tips are not recorded.")

# ---- Output A: demand and revenue ------------------------------------------------------
st.header("A. Monthly demand and revenue by borough")
by_borough = (monthly.groupby(["pickup_month", "pickup_borough", "service_type"], as_index=False)
              [["trips", "total_revenue"]].sum())
left, right = st.columns(2)
with left:
    st.altair_chart(
        alt.Chart(by_borough).mark_bar().encode(
            x=alt.X("yearmonth(pickup_month):O", title="Month"),
            y=alt.Y("sum(total_revenue):Q", title="Revenue ($)"),
            color=alt.Color("pickup_borough:N", title="Pickup borough"),
            tooltip=["pickup_borough", "service_type",
                     alt.Tooltip("sum(total_revenue):Q", format="$,.0f"),
                     alt.Tooltip("sum(trips):Q", format=",")],
        ).properties(height=320, title="Revenue by pickup borough"),
        width="stretch",
    )
with right:
    daily_long = daily[["trip_date", "yellow_trips", "green_trips"]].melt(id_vars="trip_date", value_vars=["yellow_trips", "green_trips"],
                            var_name="service_type", value_name="trips")
    daily_long["service_type"] = daily_long.service_type.str.replace("_trips", "")
    st.altair_chart(
        alt.Chart(daily_long).mark_line().encode(
            x=alt.X("trip_date:T", title="Day"),
            y=alt.Y("trips:Q", title="Trips per day"),
            color=alt.Color("service_type:N", scale=SERVICE_COLORS, title="Service"),
            tooltip=["trip_date:T", "service_type", alt.Tooltip("trips:Q", format=",")],
        ).properties(height=320, title="Trips per day"),
        width="stretch",
    )

top = (monthly.groupby(["pickup_borough", "pickup_zone"], as_index=False)
       .agg(trips=("trips", "sum"), revenue=("total_revenue", "sum"))
       .sort_values("trips", ascending=False).head(10))
st.subheader("Top 10 pickup zones")
st.dataframe(top, hide_index=True, width="stretch",
             column_config={"trips": st.column_config.NumberColumn(format="%d"),
                            "revenue": st.column_config.NumberColumn(format="$%.0f")})

# ---- Output B: weather impact ----------------------------------------------------------
st.header("B. How weather moves demand and tips")
st.caption("Change in average trips per day against the average for the same day type "
           "(weekday or weekend). Buckets with few days are noisy.")
for dimension, label in [("rain", "Precipitation"), ("temperature", "Mean temperature")]:
    subset = impact[impact.dimension == dimension]
    c1, c2 = st.columns(2)
    with c1:
        st.altair_chart(
            alt.Chart(subset).mark_bar().encode(
                x=alt.X("bucket:N", title=label, sort=None),
                xOffset="day_type:N",
                y=alt.Y("trips_vs_baseline_pct:Q", title="Trips vs baseline (%)"),
                color=alt.Color("day_type:N", title="Day type"),
                tooltip=["bucket", "day_type", "days", "avg_trips_per_day", "trips_vs_baseline_pct"],
            ).properties(height=280, title=f"{label}: demand"),
            width="stretch",
        )
    with c2:
        st.altair_chart(
            alt.Chart(subset).mark_bar().encode(
                x=alt.X("bucket:N", title=label, sort=None),
                xOffset="day_type:N",
                y=alt.Y("avg_credit_card_tip_pct:Q", title="Card tip rate (%)",
                        scale=alt.Scale(zero=False)),
                color=alt.Color("day_type:N", title="Day type"),
                tooltip=["bucket", "day_type", "days", "avg_credit_card_tip_pct", "avg_fare"],
            ).properties(height=280, title=f"{label}: tips"),
            width="stretch",
        )

# ---- Pipeline health -------------------------------------------------------------------
st.header("Pipeline health")
h1, h2 = st.columns(2)
with h1:
    st.subheader("Data quality per source file")
    st.dataframe(query("""
        select source_file, raw_rows, rejected_rows, rejected_share,
               duplicate_rows_removed, clean_rows
        from marts.dq_trip_quality order by source_file
    """), hide_index=True, width="stretch")
with h2:
    st.subheader("Recent runs")
    if has_table("ops", "run_log"):
        st.dataframe(query("""
            select run_id, status, duration_s, error
            from ops.run_log where step = 'pipeline'
            order by run_id desc limit 10
        """), hide_index=True, width="stretch")
    else:
        st.info("No runs recorded yet: runs appear after `make run`.")
