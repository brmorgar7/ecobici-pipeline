-- Falla si alguna estación tiene coordenadas fuera de la Ciudad de México.
select station_id, station_name, lat, lon
from {{ ref('stg_stations') }}
where lat not between 19.2 and 19.6
   or lon not between -99.35 and -99.0