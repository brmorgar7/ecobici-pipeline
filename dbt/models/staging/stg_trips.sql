-- STAGING: el silver de Spark, con los nombres y tipos que usa dbt.
-- Aquí NO se aplican reglas: las de integridad ya las aplicó Spark (ecobici/rules.py).
-- Es una vista: no copia los 70M de viajes, los lee directo del Parquet.
{{ config(materialized='view') }}

select
    trip_id,
    bike_id,
    start_station_id,
    end_station_id,
    user_gender,
    user_age,
    started_at,
    ended_at,
    duration_min,
    cast(year as integer)  as year,
    cast(month as integer) as month,
    source_file,
    ingested_at
from {{ source('lake_silver', 'trips') }}