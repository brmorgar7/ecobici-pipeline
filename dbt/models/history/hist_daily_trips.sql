select
    trip_date,
    trips,
    trips_7d_avg,
    avg_duration_min,
    active_bikes,
    round(trips * 1.0 / active_bikes, 2)     as trips_per_bike,
    round(100.0 * trips_female / trips, 1)   as pct_female
from {{ source('lake_gold', 'daily_trips') }}