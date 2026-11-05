"""Dashboard (capa de consumo). Corre con: streamlit run app/streamlit_app.py"""
from pathlib import Path

import duckdb
import streamlit as st
import numpy as np   

DB = Path(__file__).resolve().parents[1] / "data" / "ecobici.duckdb"
st.set_page_config(page_title="Ecobici CDMX", layout="wide")
st.title("🚲 Ecobici CDMX")
horas = st.slider("Rango de horas", 0, 23, (7, 9))
st.subheader(f"¿Qué estaciones se vacían y cuáles se llenan? ({horas[0]}–{horas[1]} h, entre semana)")

con = duckdb.connect(str(DB), read_only=True)

kpis = con.sql("""
    select count(*) as viajes, round(median(duration_min), 1) as mediana_min,
           count(distinct start_station_id) as estaciones
    from gold.fct_trips
""").fetchone()
c1, c2, c3 = st.columns(3)
c1.metric("Viajes válidos", f"{kpis[0]:,}")
c2.metric("Duración mediana (min)", kpis[1])
c3.metric("Estaciones activas", kpis[2])

st.subheader("Viajes por hora del día")
st.bar_chart(con.sql("""
    select start_hour, count(*) as viajes from gold.fct_trips group by 1 order by 1
""").df(), x="start_hour", y="viajes")

st.subheader("¿Qué estaciones se vacían y cuáles se llenan? (7–9 am, entre semana)")

df_mapa = con.execute("""
    SELECT d.station_id, d.station_name, d.lat, d.lon,
           sum(a.net_flow) AS flujo
    FROM gold.agg_station_hourly a
    JOIN gold.dim_stations d ON a.station_id = d.station_id
    WHERE a.hour BETWEEN ? AND ?
      AND isodow(a.trip_date) <= 5
    GROUP BY 1, 2, 3, 4
    ORDER BY flujo
""", [horas[0], horas[1]]).df()

df_mapa["color"] = np.where(df_mapa["flujo"] < 0, "#d62728cc", "#2ca02ccc")
df_mapa["size"] = 30 + 5 * np.sqrt(df_mapa["flujo"].abs())

st.map(df_mapa, latitude="lat", longitude="lon", color="color", size="size")

