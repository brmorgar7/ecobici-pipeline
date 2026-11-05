-- GOLD: dimension de estaciones que consumen dashboard y agente

select * from {{ ref('stg_stations') }}