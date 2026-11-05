WITH src as (
    select * from {{ source('bronze', 'stations_raw') }}
)

select
    short_name as station_id,
    station_id as gbfs_station_id,
    trim(
        regexp_replace(
            regexp_replace(name, '^CE-[0-9-]+\s*', ''),
            '\s+', ' ', 'g'
        )
    )  as station_name,
    cast(lat as double) as lat,
    cast(lon as double) as lon,
    cast(capacity as integer) as capacity,
    _loaded_at
from src