-- Falla si algún nombre conserva restos del prefijo CE-XXX.
-- Nota: hay calles que empiezan con número (ej. "5 de Mayo"), así que
-- no se valida "empieza con dígito", solo restos claros del prefijo.
select station_id, station_name
from {{ ref('stg_stations') }}
where station_name like '-%'
   or station_name like 'CE-%'