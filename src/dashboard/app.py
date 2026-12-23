"""
Streamlit dashboard for the Modern Lakehouse Pipeline (Gold layer).

Reads from the DuckDB warehouse (Gold marts) produced by dbt / the gold loader.
Run:
  .venv/bin/streamlit run src/dashboard/app.py
"""
from __future__ import annotations

import os
from pathlib import Path

import duckdb
import pandas as pd
import plotly.express as px
import streamlit as st

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_WAREHOUSE = PROJECT_ROOT / "data" / "warehouse" / "nyc_taxi.duckdb"


def get_warehouse_path() -> Path:
    env = os.getenv("WAREHOUSE_PATH")
    if env:
        p = Path(env)
        return p if p.is_absolute() else (PROJECT_ROOT / p).resolve()
    return DEFAULT_WAREHOUSE


@st.cache_resource
def get_conn(db_path: str) -> duckdb.DuckDBPyConnection:
    return duckdb.connect(db_path, read_only=True)


def query(conn: duckdb.DuckDBPyConnection, sql: str) -> pd.DataFrame:
    return conn.execute(sql).df()


def table_exists(conn: duckdb.DuckDBPyConnection, name: str) -> bool:
    row = conn.execute(
        "SELECT COUNT(*) FROM information_schema.tables WHERE table_name = ?", [name]
    ).fetchone()
    return bool(row and row[0] > 0)


st.set_page_config(page_title="NYC Taxi Lakehouse", page_icon="🚕", layout="wide")
st.title("🚕 NYC Taxi — Modern Lakehouse Dashboard")
st.caption("Gold layer (Star Schema) | Source: NYC TLC Yellow Taxi Trips | Built with DuckDB + dbt")

db_path = get_warehouse_path()
if not db_path.exists():
    st.error(
        f"Warehouse not found at `{db_path}`. Run the pipeline first:\n\n"
        "`make pipeline-sample && make dbt-seed && make dbt-run`"
    )
    st.stop()

conn = get_conn(str(db_path))

# Support both dbt-built (main_marts schema) and fallback-gold (main schema) layouts
def resolve_table(conn: duckdb.DuckDBPyConnection, name: str) -> str:
    candidates = [f"main_marts.{name}", f"main.{name}", name]
    for c in candidates:
        parts = c.split(".")
        if len(parts) == 2:
            schema, tbl = parts
            row = conn.execute(
                "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=? AND table_name=?",
                [schema, tbl],
            ).fetchone()
        else:
            row = conn.execute(
                "SELECT COUNT(*) FROM information_schema.tables WHERE table_name=?",
                [parts[0]],
            ).fetchone()
        if row and row[0] > 0:
            return c
    return name


fct = resolve_table(conn, "fct_trips")
dim_date = resolve_table(conn, "dim_date")
dim_payment = resolve_table(conn, "dim_payment_type")
dim_vendor = resolve_table(conn, "dim_vendor")
dim_location = resolve_table(conn, "dim_location")

# --- KPI row ---
kpis = query(
    conn,
    f"""
    SELECT
        COUNT(*) AS total_trips,
        ROUND(SUM(total_amount), 2) AS total_revenue,
        ROUND(AVG(total_amount), 2) AS avg_fare,
        ROUND(AVG(trip_distance_miles), 2) AS avg_distance,
        ROUND(AVG(tip_pct), 2) AS avg_tip_pct,
        ROUND(AVG(trip_duration_minutes), 2) AS avg_duration_min
    FROM {fct}
    """,
)
c1, c2, c3, c4, c5, c6 = st.columns(6)
c1.metric("Total trips", f"{int(kpis['total_trips'][0]):,}")
c2.metric("Total revenue", f"${kpis['total_revenue'][0]:,.2f}")
c3.metric("Avg total / trip", f"${kpis['avg_fare'][0]:,.2f}")
c4.metric("Avg distance (mi)", f"{kpis['avg_distance'][0]:,.2f}")
c5.metric("Avg tip %", f"{kpis['avg_tip_pct'][0]:,.2f}%")
c6.metric("Avg duration (min)", f"{kpis['avg_duration_min'][0]:,.1f}")

st.divider()

# --- Charts ---
left, right = st.columns(2)

with left:
    st.subheader("Revenue by day")
    daily = query(
        conn,
        f"""
        SELECT d.date_day, SUM(f.total_amount) AS revenue, COUNT(*) AS trips
        FROM {fct} f
        JOIN {dim_date} d ON f.pickup_date_key = d.date_key
        GROUP BY d.date_day
        ORDER BY d.date_day
        """,
    )
    fig = px.line(daily, x="date_day", y="revenue", markers=True, labels={"date_day": "Date", "revenue": "Revenue ($)"})
    fig.update_layout(height=350, margin=dict(l=10, r=10, t=10, b=10))
    st.plotly_chart(fig, use_container_width=True)

with right:
    st.subheader("Trips by payment type")
    pay = query(
        conn,
        f"""
        SELECT p.payment_type_name, COUNT(*) AS trips, ROUND(SUM(f.total_amount),2) AS revenue
        FROM {fct} f
        JOIN {dim_payment} p ON f.payment_type_id = p.payment_type_id
        GROUP BY p.payment_type_name
        ORDER BY trips DESC
        """,
    )
    fig = px.bar(pay, x="payment_type_name", y="trips", color="payment_type_name",
                 labels={"payment_type_name": "Payment type", "trips": "Trips"})
    fig.update_layout(height=350, margin=dict(l=10, r=10, t=10, b=10), showlegend=False)
    st.plotly_chart(fig, use_container_width=True)

left2, right2 = st.columns(2)

with left2:
    st.subheader("Top 10 pickup zones by trips")
    zones = query(
        conn,
        f"""
        SELECT z.zone_name, z.borough, COUNT(*) AS trips, ROUND(SUM(f.total_amount),2) AS revenue
        FROM {fct} f
        JOIN {dim_location} z ON f.pickup_location_id = z.location_id
        GROUP BY z.zone_name, z.borough
        ORDER BY trips DESC
        LIMIT 10
        """,
    )
    fig = px.bar(zones, x="trips", y="zone_name", orientation="h", color="borough",
                 labels={"trips": "Trips", "zone_name": "Pickup zone"})
    fig.update_layout(height=400, margin=dict(l=10, r=10, t=10, b=10), yaxis={"categoryorder": "total ascending"})
    st.plotly_chart(fig, use_container_width=True)

with right2:
    st.subheader("Average tip % by hour of day")
    hourly = query(
        conn,
        f"""
        SELECT pickup_hour, ROUND(AVG(tip_pct), 2) AS avg_tip_pct, COUNT(*) AS trips
        FROM {fct}
        GROUP BY pickup_hour
        ORDER BY pickup_hour
        """,
    )
    fig = px.bar(hourly, x="pickup_hour", y="avg_tip_pct",
                 labels={"pickup_hour": "Hour of day", "avg_tip_pct": "Avg tip %"})
    fig.update_layout(height=400, margin=dict(l=10, r=10, t=10, b=10))
    st.plotly_chart(fig, use_container_width=True)

st.divider()

# --- Detail table ---
st.subheader("Trip sample (latest 100)")
sample = query(
    conn,
    f"""
    SELECT trip_id, pickup_at, dropoff_at, pickup_location_id, dropoff_location_id,
           passenger_count, trip_distance_miles, total_amount, tip_pct, payment_type_id
    FROM {fct}
    ORDER BY pickup_at DESC
    LIMIT 100
    """,
)
st.dataframe(sample, use_container_width=True, hide_index=True)

st.caption(f"Warehouse: `{db_path}` | Tables: {fct}, {dim_date}, {dim_payment}, {dim_vendor}, {dim_location}")
