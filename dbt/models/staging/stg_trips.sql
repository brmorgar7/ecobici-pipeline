-- SILVER: tipos correctos, duplicados fuera y banderas de calidad.
-- Ojo: no borramos viajes raros, los marcamos (is_valid) para poder auditarlos.

with src as (
    select * from {{ source('bronze', 'trips_raw') }}
),

typed as (
    select
        nullif(trim(bici), '')                                   as bike_id,
        nullif(trim(estacion_retiro), '')                        as start_station_id,
        nullif(trim(estacion_arribo), '')                        as end_station_id,
        case
            when upper(trim(genero_usuario)) in ('M', 'F', 'O') then upper(trim(genero_usuario))
            when trim(genero_usuario) = '?' then 'U'
        end                                                      as user_gender,
        case
            when try_cast(edad_usuario as integer) between 16 and 90
            then try_cast(edad_usuario as integer)
        end                                                      as user_age,
        try_strptime(
            trim(fecha_retiro) || ' ' || trim(hora_retiro),
            ['%d/%m/%Y %H:%M:%S', '%Y-%m-%d %H:%M:%S', '%d/%m/%Y %H:%M']
        )                                                        as started_at,
        try_strptime(
            trim(fecha_arribo) || ' ' || trim(hora_arribo),
            ['%d/%m/%Y %H:%M:%S', '%Y-%m-%d %H:%M:%S', '%d/%m/%Y %H:%M']
        )                                                        as ended_at,
        _source_file
    from src
),

deduped as (
    select *
    from typed
    qualify row_number() over (
        partition by bike_id, start_station_id, started_at
        order by _source_file desc
    ) = 1
)

select
    md5(concat_ws('|', bike_id, start_station_id, started_at)) as trip_id,
    *,
    date_diff('second', started_at, ended_at) / 60.0            as duration_min,
    (
        started_at is not null
        and ended_at is not null
        and date_diff('second', started_at, ended_at) between 60 and 3 * 3600
    )                                                           as is_valid
from deduped
