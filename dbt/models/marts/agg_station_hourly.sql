-- GOLD: salidas vs llegadas por estación y hora.
-- net_flow < 0 => la estación se vacía (candidata a rebalanceo).
with salidas as (
    select start_station_id as station_id, trip_date, start_hour as hour, count(*) as departures
    from {{ ref('fct_trips') }}
    group by all
),
llegadas as (
    select end_station_id as station_id, cast(ended_at as date) as trip_date,
           hour(ended_at) as hour, count(*) as arrivals
    from {{ ref('fct_trips') }}
    group by all
)
select
    coalesce(s.station_id, l.station_id) as station_id,
    coalesce(s.trip_date, l.trip_date)   as trip_date,
    coalesce(s.hour, l.hour)             as hour,
    coalesce(s.departures, 0)            as departures,
    coalesce(l.arrivals, 0)              as arrivals,
    coalesce(l.arrivals, 0) - coalesce(s.departures, 0) as net_flow
from salidas s
full outer join llegadas l
  on s.station_id = l.station_id and s.trip_date = l.trip_date and s.hour = l.hour
