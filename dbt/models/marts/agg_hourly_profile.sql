-- GOLD: viajes promedio por día de la semana y hora, por año.
-- Porta hourly_profile de jobs/gold_trips.py (Spark) con la MISMA lógica.
-- weekday sigue la convención de Spark (1 = domingo … 7 = sábado):
-- DuckDB usa 0 = domingo … 6 = sábado, por eso el + 1.
select
    year,
    dayofweek(started_at) + 1                          as weekday,
    start_hour                                         as hour,
    count(*)                                           as trips,
    count(distinct trip_date)                          as n_days,
    round(count(*) / count(distinct trip_date), 1)     as avg_trips_per_day
from {{ ref('fct_trips') }}
group by all