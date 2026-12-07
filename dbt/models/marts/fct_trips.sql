-- GOLD: un renglón por viaje (todos los meses), con dimensiones de tiempo listas para agregar.
-- Es una vista sobre stg_trips; los que se guardan como tablas son los agregados.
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
    year,
    month,
    cast(started_at as date)          as trip_date,
    hour(started_at)                  as start_hour,
    dayname(started_at)               as weekday,
    isodow(started_at) >= 6           as is_weekend,
    start_station_id = end_station_id as is_round_trip
from {{ ref('stg_trips') }}