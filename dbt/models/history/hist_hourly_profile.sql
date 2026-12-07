select
    year,
    weekday,
    -- Convención de Spark: 1 = domingo … 7 = sábado → reordenamos a 1 = lunes … 7 = domingo
    (weekday + 5) % 7 + 1 as weekday_order,
    case weekday
        when 1 then 'Dom' when 2 then 'Lun' when 3 then 'Mar'
        when 4 then 'Mié' when 5 then 'Jue' when 6 then 'Vie'
        when 7 then 'Sáb'
    end as weekday_name,
    hour,
    trips,
    n_days,
    avg_trips_per_day
from {{ ref('agg_hourly_profile') }}