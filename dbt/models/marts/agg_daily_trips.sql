-- GOLD: viajes por día, con promedio móvil de 7 días.
-- Porta daily_trips de jobs/gold_trips.py (Spark) con la MISMA lógica,
-- para poder probar paridad antes de retirar el job de Spark.
with daily as (
    select
        trip_date,
        count(*)                                   as trips,
        round(avg(duration_min), 2)                as avg_duration_min,
        round(median(duration_min), 2)             as median_duration_min,
        count(distinct bike_id)                    as active_bikes,
        count(*) filter (where user_gender = 'F')  as trips_female
    from {{ ref('fct_trips') }}
    group by trip_date
)

select
    *,
    -- Promedio móvil: el día actual + los 6 anteriores
    round(avg(trips) over (order by trip_date rows between 6 preceding and current row), 1)
        as trips_7d_avg
from daily