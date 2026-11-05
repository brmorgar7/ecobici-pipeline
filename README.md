# Ecobici CDMX — pipeline end-to-end

CSV abiertos de Ecobici → DuckDB (medallion) → dbt → Streamlit + agente text-to-SQL.

```
data/raw/*.csv ──► bronze.trips_raw ──► silver.stg_trips ──► gold.fct_trips ──► Streamlit
  (manual)        ingest/load_bronze.py      dbt (tests)      gold.agg_station_hourly ──► agente LLM
```

## Arranque
1. `make setup` y activa el venv: `source .venv/bin/activate`
2. Descarga 1–2 meses de viajes desde https://ecobici.cdmx.gob.mx/datos-abiertos a `data/raw/`
3. `make all` → carga bronze y corre dbt build (modelos + tests)
4. `make app` → dashboard

## Decisiones de diseño
- **Bronze todo VARCHAR**: el origen cambia nombres de columna y formatos entre meses; se normalizan al cargar, sin interpretar tipos.
- **Carga idempotente** por archivo (`_source_file`): recargar un mes no duplica.
- **Silver marca, no borra**: `is_valid` (1 min–3 h) para poder auditar outliers.
- **Gold** solo con viajes válidos; `agg_station_hourly.net_flow < 0` ⇒ estación que se vacía.

## Pendientes (los construyes tú)
- [ ] Catálogo de estaciones (GBFS `station_information`) → `dim_stations` con lat/lon
- [ ] `agg_routes`: pares origen→destino más frecuentes
- [ ] Dashboard: ranking de estaciones que se vacían 7–10 am + mapa
- [ ] Agente text-to-SQL en `agent/sql_agent.py`
- [ ] Test custom: `ended_at >= started_at`
