"""Dashboard (capa de consumo). Corre con: streamlit run app/streamlit_app.py"""
from pathlib import Path

import duckdb
import numpy as np
import streamlit as st

DB = Path(__file__).resolve().parents[1] / "data" / "ecobici.duckdb"

st.set_page_config(page_title="Ecobici CDMX", layout="wide")
st.title("🚲 Ecobici CDMX")

con = duckdb.connect(str(DB), read_only=True)

# ---------- KPIs ----------
kpis = con.execute("""
    select count(*) as viajes,
           round(median(duration_min), 1) as mediana_min,
           count(distinct start_station_id) as estaciones
    from gold.fct_trips
""").fetchone()

c1, c2, c3 = st.columns(3)
c1.metric("Viajes válidos", f"{kpis[0]:,}")
c2.metric("Duración mediana (min)", kpis[1])
c3.metric("Estaciones activas", kpis[2])

# ---------- Viajes por hora ----------
st.subheader("Viajes por hora del día")
st.bar_chart(
    con.execute("""
        select start_hour, count(*) as viajes
        from gold.fct_trips
        group by 1
        order by 1
    """).df(),
    x="start_hour",
    y="viajes",
)

# ---------- Mapa de flujo ----------
horas = st.slider("Rango de horas", 0, 23, (7, 9))
st.subheader(
    f"¿Qué estaciones se vacían y cuáles se llenan? "
    f"({horas[0]}–{horas[1]} h, entre semana)"
)

df_mapa = con.execute("""
    select d.station_id, d.station_name, d.lat, d.lon,
           sum(a.net_flow) as flujo
    from gold.agg_station_hourly a
    join gold.dim_stations d on a.station_id = d.station_id
    where a.hour between ? and ?
      and isodow(a.trip_date) <= 5
    group by 1, 2, 3, 4
    order by flujo
""", [horas[0], horas[1]]).df()

df_mapa["color"] = np.where(df_mapa["flujo"] < 0, "#d62728cc", "#2ca02ccc")
df_mapa["size"] = 30 + 5 * np.sqrt(df_mapa["flujo"].abs())

st.map(df_mapa, latitude="lat", longitude="lon", color="color", size="size")
st.caption("Rojo: se vacía · Verde: se llena · Tamaño: magnitud del flujo")

con.close()