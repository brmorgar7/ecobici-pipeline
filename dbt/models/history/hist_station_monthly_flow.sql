with flow as (
    select * from {{ source('lake_gold', 'station_monthly_flow') }}
),

stations as (
    select * from {{ ref('dim_stations') }}
)

select
    make_date(f.year, f.month, 1) as month_start,
    f.year,
    f.month,
    f.station_id,
    s.station_name,
    s.lat,
    s.lon,
    s.capacity,
    case
        when s.station_id is not null       then 'permanente'
        when f.station_id ilike 'temporal%' then 'temporal'
        else 'sistema'
    end as station_type,
    f.departures,
    f.arrivals,
    f.net_flow
from flow f
left join stations s
    on f.station_id = s.station_id