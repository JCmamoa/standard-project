"""
Export a static HTML executive summary from the Gold layer (DuckDB).

This produces `docs/demo_report.html` so a recruiter browsing the GitHub repository
can see the actual KPIs and charts without installing anything.
"""
from __future__ import annotations

from pathlib import Path

import duckdb
import plotly.express as px

ROOT = Path(__file__).resolve().parents[1]
DB = ROOT / "data" / "warehouse" / "nyc_taxi.duckdb"
OUT = ROOT / "docs" / "demo_report.html"


def main() -> None:
    if not DB.exists():
        raise FileNotFoundError(f"Warehouse not found: {DB}. Run ./scripts/run_demo.sh sample first.")

    con = duckdb.connect(str(DB), read_only=True)
    fct = "main_marts.fct_trips"
    dim_date = "main_marts.dim_date"
    dim_payment = "main_marts.dim_payment_type"
    dim_location = "main_marts.dim_location"

    kpi = con.execute(f"""
        SELECT COUNT(*) AS total_trips,
               ROUND(SUM(total_amount), 2) AS total_revenue,
               ROUND(AVG(total_amount), 2) AS avg_fare,
               ROUND(AVG(trip_distance_miles), 2) AS avg_distance,
               ROUND(AVG(tip_pct), 2) AS avg_tip_pct,
               ROUND(AVG(trip_duration_minutes), 2) AS avg_duration_min
        FROM {fct}
    """).df()

    daily = con.execute(f"""
        SELECT d.date_day, SUM(f.total_amount) AS revenue, COUNT(*) AS trips
        FROM {fct} f JOIN {dim_date} d ON f.pickup_date_key = d.date_key
        GROUP BY d.date_day ORDER BY d.date_day
    """).df()

    payment = con.execute(f"""
        SELECT p.payment_type_name, COUNT(*) AS trips, ROUND(SUM(f.total_amount), 2) AS revenue
        FROM {fct} f JOIN {dim_payment} p ON f.payment_type_id = p.payment_type_id
        GROUP BY p.payment_type_name ORDER BY trips DESC
    """).df()

    zones = con.execute(f"""
        SELECT z.zone_name, z.borough, COUNT(*) AS trips, ROUND(SUM(f.total_amount), 2) AS revenue
        FROM {fct} f JOIN {dim_location} z ON f.pickup_location_id = z.location_id
        GROUP BY z.zone_name, z.borough ORDER BY trips DESC LIMIT 10
    """).df()

    hourly = con.execute(f"""
        SELECT pickup_hour, ROUND(AVG(tip_pct), 2) AS avg_tip_pct, COUNT(*) AS trips
        FROM {fct} GROUP BY pickup_hour ORDER BY pickup_hour
    """).df()
    con.close()

    fig_daily = px.line(daily, x="date_day", y="revenue", markers=True, title="Revenue by day")
    fig_payment = px.bar(payment, x="payment_type_name", y="trips", color="payment_type_name", title="Trips by payment type")
    fig_zones = px.bar(zones, x="trips", y="zone_name", orientation="h", color="borough", title="Top 10 pickup zones by trips").update_layout(yaxis={"categoryorder": "total ascending"})
    fig_hourly = px.bar(hourly, x="pickup_hour", y="avg_tip_pct", title="Average tip % by hour of day")

    k = kpi.iloc[0]
    html = f"""<!DOCTYPE html>
<html lang="en"><head><meta charset="utf-8">
<title>NYC Taxi Lakehouse - Demo Report</title>
<style>
body {{ font-family: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif; margin: 0; padding: 32px; background: #f7f8fa; color: #1f2937; }}
h1 {{ margin-bottom: 4px; }} .sub {{ color: #6b7280; margin-bottom: 24px; }}
.cards {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(170px, 1fr)); gap: 14px; margin-bottom: 28px; }}
.card {{ background: #fff; border-radius: 10px; padding: 18px; box-shadow: 0 1px 3px rgba(0,0,0,.08); }}
.card .label {{ font-size: 12px; text-transform: uppercase; letter-spacing: .06em; color: #6b7280; }}
.card .value {{ font-size: 26px; font-weight: 700; margin-top: 6px; }}
.grid {{ display: grid; grid-template-columns: 1fr 1fr; gap: 18px; }}
.panel {{ background: #fff; border-radius: 10px; padding: 12px; box-shadow: 0 1px 3px rgba(0,0,0,.08); }}
footer {{ margin-top: 28px; color: #6b7280; font-size: 13px; }}
@media (max-width: 900px) {{ .grid {{ grid-template-columns: 1fr; }} }}
</style></head><body>
<h1>Modern Lakehouse Pipeline - NYC Taxi Analytics</h1>
<div class="sub">Gold layer (Star Schema) generated from the sample dataset | DuckDB + dbt | Static export of the pipeline output</div>
<div class="cards">
  <div class="card"><div class="label">Total trips</div><div class="value">{int(k['total_trips']):,}</div></div>
  <div class="card"><div class="label">Total revenue</div><div class="value">${k['total_revenue']:,.2f}</div></div>
  <div class="card"><div class="label">Avg total / trip</div><div class="value">${k['avg_fare']:,.2f}</div></div>
  <div class="card"><div class="label">Avg distance (mi)</div><div class="value">{k['avg_distance']:,.2f}</div></div>
  <div class="card"><div class="label">Avg tip %</div><div class="value">{k['avg_tip_pct']:,.2f}%</div></div>
  <div class="card"><div class="label">Avg duration (min)</div><div class="value">{k['avg_duration_min']:,.1f}</div></div>
</div>
<div class="grid">
  <div class="panel">{fig_daily.to_html(full_html=False, include_plotlyjs='cdn')}</div>
  <div class="panel">{fig_payment.to_html(full_html=False, include_plotlyjs=False)}</div>
  <div class="panel">{fig_zones.to_html(full_html=False, include_plotlyjs=False)}</div>
  <div class="panel">{fig_hourly.to_html(full_html=False, include_plotlyjs=False)}</div>
</div>
<footer>Generated by <code>scripts/export_demo_report.py</code> from <code>{DB.relative_to(ROOT)}</code>. Interactive version: run <code>make dashboard</code>.</footer>
</body></html>"""

    OUT.parent.mkdir(parents=True, exist_ok=True)
    OUT.write_text(html, encoding="utf-8")
    print(f"Wrote {OUT}")


if __name__ == "__main__":
    main()
