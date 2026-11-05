# 🚲 Ecobici CDMX: pipeline de datos end-to-end

Pipeline que transforma los datos abiertos de Ecobici (el sistema de bicicletas
públicas de la Ciudad de México) en un modelo analítico confiable, y responde una
pregunta operativa real: **¿qué estaciones se quedan sin bicis y cuáles se saturan,
y a qué hora?**

![Mapa de flujo neto por estación](docs/mapa.png)

## Hallazgo principal

En las mañanas entre semana (7–9 h), el mayor desequilibrio del sistema está en
los **nodos de transporte masivo**, no en las zonas residenciales:

- **Se vacían:** el cúmulo de estaciones junto a **Buenavista** (Tren Suburbano,
  Metro, Metrobús) pierde ≈ 8,300 bicis netas en septiembre; la estación 271-272
  sola, −4,141. También Metro Balderas y Av. Cuauhtémoc.
- **Se llenan:** el **corredor Reforma** (Río de Plata: +1,872) y las zonas de
  oficinas de **Polanco y Nuevo Polanco**.

La gente llega en transporte masivo y usa Ecobici para el último kilómetro hasta
su oficina. En la tarde (17–20 h) ocurre lo contrario, las estaciones de las zonas de oficina se vacían y los nodos de transorte masivo recibe mas bicis.

Implicación operativa: el rebalanceo diario debe mover bicis de Reforma y Polanco
de regreso a Buenavista.

## Arquitectura

```
CSV mensuales ─► bronze.trips_raw ──► silver.stg_trips ────► gold.fct_trips ──────────┐
(datos abiertos)   load_bronze.py      tipado, dedupe,         viajes válidos          │
                                       is_valid                gold.agg_station_hourly ├─► Streamlit
                                                                                       │   (KPIs + mapa)
GBFS (API) ─────► bronze.stations_raw ► silver.stg_stations ─► gold.dim_stations ──────┘
                   load_stations.py     limpieza de nombres
```

| Capa | Qué hace | Herramienta |
|---|---|---|
| Bronze | Carga cruda, todo como texto, con linaje (`_source_file`, `_loaded_at`) | Python + DuckDB |
| Silver | Tipos, deduplicación, limpieza y banderas de calidad | dbt |
| Gold | Hechos, dimensiones y agregados listos para consumir | dbt |
| Consumo | Dashboard interactivo con mapa | Streamlit |

**Stack:** Python · DuckDB · dbt · Streamlit · Make

## Cómo correrlo

```bash
make setup && source .venv/bin/activate
# Descarga 1 o más meses de viajes de https://ecobici.cdmx.gob.mx/datos-abiertos a data/raw/
make all    # ingesta (viajes + estaciones) y dbt build (modelos + tests)
make app    # dashboard en http://localhost:8501
```

## Decisiones de diseño

- **Bronze todo VARCHAR.** El origen cambia nombres de columna entre meses
  (`Ciclo_EstacionArribo` vs `Ciclo_Estacion_Arribo`); se normalizan al cargar
  sin interpretar tipos, para que un formato inesperado no rompa la ingesta.
- **Dos estrategias de carga idempotente.** Los viajes se acumulan, así que se
  reemplazan solo las filas del archivo que se recarga. Las estaciones son una
  foto del presente, así que se reemplaza la tabla completa.
- **Silver marca, no borra.** Los viajes de menos de 1 min o más de 3 h quedan
  con `is_valid = false` para poder auditarlos; gold solo usa los válidos.
- **IDs como texto.** Los IDs de estación tienen ceros a la izquierda (`016`);
  convertirlos a número rompería el join.
- **Severidad por regla.** Coordenadas fuera de CDMX detienen el pipeline
  (`error`); una estación desconocida en los viajes solo avisa (`warn`).

## Calidad de datos

**17 tests en dbt, todos en verde:** unicidad, no nulos, valores aceptados,
integridad referencial y dos tests singulares de negocio.

| Hallazgo | Detalle | Cómo se resolvió |
|---|---|---|
| Viajes inválidos | Solo 0.05 % de los viajes duran menos de 1 min o más de 3 h, lo que sugiere que la fuente ya viene prefiltrada | Bandera `is_valid` en silver |
| Género faltante | 2.6 % de los viajes traen `?` como género | Convertido a `NULL` en silver |
| Estaciones dobles | 12 de 677 estaciones tienen dos números (`CE-271-272`); la limpieza inicial dejaba restos del prefijo | Regex corregido + test que detecta restos de prefijo |
| Falso positivo | El primer test marcaba calles que empiezan con número ("5 de Mayo") | Regla ajustada a restos del prefijo, no a dígitos |
| Cobertura del join | 100 % de los viajes salen y llegan a estaciones del catálogo GBFS | Test `relationships` en ambas columnas |

**Dato adicional:** 68 % de los viajes son de hombres y 28 % de mujeres, una
brecha de género consistente con lo que reportan estudios de movilidad urbana.


## Limitaciones

- **Flujo, no inventario.** `net_flow` mide cuántas bicis entran y salen, no
  cuántas hay. Para inventario real se necesita el estado de cada estación en
  el tiempo (feed `station_status`).
- **El rebalanceo no aparece en los datos.** Las camionetas de Ecobici no generan
  viajes, así que el flujo refleja la demanda de los usuarios, no lo que pasó
  físicamente en cada estación.
- **Un solo mes** de datos (septiembre 2026).

## Roadmap

Este repo es la fase 1 de una plataforma de datos construida por etapas:

- [x] **P1 — ETL local + medallion:** DuckDB, dbt, tests, dashboard con mapa
- [ ] **P2 — Spark:** histórico completo de Ecobici en Parquet particionado
- [ ] **P3 — Docker + orquestación:** pipeline programado con Airflow o Dagster
- [ ] **P4 — Cloud:** S3 + Terraform + CI/CD con GitHub Actions
- [ ] **P5 — Streaming:** disponibilidad en tiempo real con Kafka (feed GBFS)
- [ ] **P6 — ML:** predicción de demanda por estación, con MLflow
- [ ] **P7 — Agentes:** preguntas en lenguaje natural con LangGraph