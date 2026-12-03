# Línea base de P1 (antes de la fase 3)

- Capturada: 2026-12-02T23:35:48+00:00 (UTC)
- Commit: `6a9ef6f`
- Fuente: `data/ecobici.duckdb` (modificado 2026-12-02T23:21:35+00:00 UTC)
- Copia completa: `data/audit/p1_baseline.duckdb` (no va a git)

## Dashboard de inicio

| KPI | Valor |
|---|---|
| Viajes válidos | 1,498,181 |
| Duración mediana (min) | 11.8 |
| Estaciones activas | 676 |
| Rango de `started_at` | 2026-08-31 22:41:28 → 2026-09-30 23:56:06 |

## `silver.stg_trips` por la regla de P1 (1 min–3 h)

| is_valid | Viajes |
|---|---|
| true | 1,498,181 |
| false | 753 |
| null (fecha no parseable) | 0 |

## Filas por tabla

| Tabla | Filas |
|---|---|
| `silver.stg_trips` | 1,498,934 |
| `gold.fct_trips` | 1,498,181 |
| `gold.agg_station_hourly` | 353,255 |
| `gold.dim_stations` | 677 |
| `history.hist_daily_trips` | 1,401 |
| `history.hist_station_monthly_flow` | 28,776 |
| `history.hist_hourly_profile` | 574 |
