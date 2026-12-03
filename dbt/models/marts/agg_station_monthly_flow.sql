-- GOLD: salidas, llegadas y flujo neto por estación y mes.
-- Porta station_monthly_flow de jobs/gold_trips.py (Spark) con la MISMA lógica.
-- Ojo: igual que en Spark, las llegadas se cuentan en el mes en que EMPEZÓ el viaje.
with departures as (
    select year, month, start_station_id as station_id, count(*) as departures
    from {{ ref('fct_trips') }}
    group by all
),

arrivals as (
    select year, month, end_station_id as station_id, count(*) as arrivals
    from {{ ref('fct_trips') }}
    group by all
)

select
    coalesce(d.year, a.year)                              as year,
    coalesce(d.month, a.month)                            as month,
    coalesce(d.station_id, a.station_id)                  as station_id,
    coalesce(d.departures, 0)                             as departures,
    coalesce(a.arrivals, 0)                               as arrivals,
    coalesce(a.arrivals, 0) - coalesce(d.departures, 0)   as net_flow
from departures d
full outer join arrivals a
    on  d.year = a.year
    and d.month = a.month
    and d.station_id = a.station_id