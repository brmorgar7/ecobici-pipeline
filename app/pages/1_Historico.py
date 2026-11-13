"""Página histórica (P2): tendencia, patrón semanal y flujo por estación."""
import altair as alt
import duckdb
import pydeck as pdk
import streamlit as st
from pathlib import Path

DB_PATH = str(Path(__file__).resolve().parents[2] / "data" / "ecobici.duckdb")

st.set_page_config(page_title="Ecobici · Histórico", layout="wide")


@st.cache_data
def query(sql: str):
    con = duckdb.connect(DB_PATH, read_only=True)
    try:
        return con.sql(sql).df()
    finally:
        con.close()


st.title("Ecobici · Histórico 2023–2026")
st.caption("70M viajes procesados con Spark → Parquet → dbt-duckdb")

# ---------- 1. Tendencia diaria ----------
daily = query("""
    select * from history.hist_daily_trips
    where trip_date >= date '2023-01-01'
    order by trip_date
""")

peak = daily.loc[daily["trips"].idxmax()]
c1, c2, c3 = st.columns(3)
c1.metric("Viajes totales", f"{int(daily['trips'].sum()):,}")
c2.metric("Días con datos", f"{len(daily):,}")
c3.metric("Día récord", f"{int(peak['trips']):,}", help=f"{peak['trip_date']:%Y-%m-%d}")

st.subheader("Viajes por día")
base = alt.Chart(daily).encode(x=alt.X("trip_date:T", title=None))
raw = base.mark_line(opacity=0.25).encode(y=alt.Y("trips:Q", title="Viajes por día"))
avg = base.mark_line(strokeWidth=2.5).encode(y="trips_7d_avg:Q")
st.altair_chart((raw + avg).interactive(), width="stretch")
st.caption("Línea tenue: viajes diarios · Línea gruesa: promedio móvil de 7 días")

# ---------- 2. Patrón semanal ----------
st.subheader("¿Cuándo se usa Ecobici?")
years = query("""
    select distinct year from history.hist_hourly_profile
    where year >= 2023 order by year
""")["year"].tolist()
year = st.selectbox("Año", years, index=len(years) - 1)

hp = query(f"select * from history.hist_hourly_profile where year = {year}")
heat = alt.Chart(hp).mark_rect().encode(
    x=alt.X("hour:O", title="Hora del día"),
    y=alt.Y(
        "weekday_name:N",
        title=None,
        sort=alt.EncodingSortField(field="weekday_order", op="min"),
    ),
    color=alt.Color("avg_trips_per_day:Q", title="Viajes/día"),
    tooltip=["weekday_name", "hour", "avg_trips_per_day"],
)
st.altair_chart(heat, width="stretch")

# ---------- 3. Flujo por estación ----------
st.subheader("¿Qué estaciones se vacían y cuáles se llenan?")
months = query("""
    select distinct month_start from history.hist_station_monthly_flow
    order by month_start desc
""")["month_start"]
month = st.selectbox("Mes", months, format_func=lambda d: f"{d:%Y-%m}")

flow = query(f"""
    select * from history.hist_station_monthly_flow
    where month_start = date '{month:%Y-%m-%d}'
      and station_type = 'permanente'
""")
flow["color"] = flow["net_flow"].apply(lambda v: [210, 50, 50] if v < 0 else [40, 120, 210])
flow["radius"] = flow["net_flow"].abs() ** 0.5 * 6

layer = pdk.Layer(
    "ScatterplotLayer",
    data=flow,
    get_position=["lon", "lat"],
    get_fill_color="color",
    get_radius="radius",
    opacity=0.7,
    pickable=True,
)
view = pdk.ViewState(latitude=19.41, longitude=-99.17, zoom=12)
st.pydeck_chart(pdk.Deck(
    layers=[layer],
    initial_view_state=view,
    tooltip={"text": "{station_name}\nNeto: {net_flow}"},
))
st.caption("Rojo: se vacía (más salidas) · Azul: se llena (más llegadas) · Tamaño: magnitud")

st.dataframe(
    flow.nsmallest(10, "net_flow")[["station_name", "departures", "arrivals", "net_flow", "capacity"]],
    hide_index=True,
)