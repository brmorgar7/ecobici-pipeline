# 🚲 Ecobici CDMX: pipeline de datos end-to-end

Pipeline que transforma los datos abiertos de Ecobici (el sistema de bicicletas
públicas de la Ciudad de México) en un modelo analítico confiable, y responde una
pregunta operativa real: **¿qué estaciones se quedan sin bicis y cuáles se saturan,
y a qué hora?**

Procesa el histórico completo **2023–2026: 70 millones de viajes** con Spark,
modela la capa analítica con dbt, se orquesta con Dagster y corre en Docker.

![Mapa de flujo neto por estación](docs/mapa.png)

## Hallazgo principal

En las mañanas entre semana (7–9 h), el mayor desequilibrio del sistema está en
los **nodos de transporte masivo**, no en las zonas residenciales:

- **Se vacían:** el cúmulo de estaciones junto a **Buenavista** (Tren Suburbano,
  Metro, Metrobús) pierde ≈ 8,300 bicis netas en septiembre 2026; la estación
  271-272 sola, −4,141. También Metro Balderas y Av. Cuauhtémoc.
- **Se llenan:** el **corredor Reforma** (Río de Plata: +1,872) y las zonas de
  oficinas de **Polanco y Nuevo Polanco**.

La gente llega en transporte masivo y usa Ecobici para el último kilómetro hasta
su oficina. En la tarde (17–20 h) ocurre lo contrario: las estaciones de las zonas
de oficina se vacían y los nodos de transporte masivo reciben más bicis.

Implicación operativa: el rebalanceo diario debe mover bicis de Reforma y Polanco
de regreso a Buenavista.

## Arquitectura

```
                         ┌───────────────────────── Dagster (orquestación) ─────────────────────────┐
                         │                                                                          │
VIAJES                   │                                                                          │
Portal datos abiertos ──►│ landing/csv ──► lake_bronze/trips ──► lake_silver/trips ──┐              │
(46 CSV, 4.4 GB)         │  (Python)        (Spark)              (Spark)            │              │
                         │                  todo texto           tipos, reglas,      ├─► dbt: gold ─┼─► Streamlit
                         │                                       cuarentena, dedupe  │   (DuckDB)   │   (dashboard)
ESTACIONES               │                                                           │              │
API GBFS ───────────────►│ bronze/stations_raw ──────────────────────────────────────┘              │
                         │  (Python)                                                                │
                         └──────────────────────────────────────────────────────────────────────────┘
                                       todo dentro de Docker (una imagen, dos servicios)
```

| Capa | Qué hace | Dueño |
|---|---|---|
| Landing | CSV mensuales descargados del portal, idempotente | Python (`ingest/`) |
| Bronze | Parquet particionado, todo como texto, con linaje (`source_file`, `ingested_at`) | Spark |
| Silver | Tipos, reglas de integridad (`ecobici/rules.py`), cuarentena, deduplicación, hora local | Spark |
| Gold | Hechos, dimensiones y agregados (diario, por hora, flujo por estación) | dbt + DuckDB |
| Consumo | Dashboard con tendencia histórica, heatmap y mapa de flujo | Streamlit |
| Orquestación | Grafo de assets de punta a punta, asset checks, schedule mensual | Dagster |

**Stack:** Python · PySpark · dbt · DuckDB · Dagster · Docker · Streamlit · uv · pytest

## Cómo correrlo

### Con Docker (recomendado)
```bash
docker compose up --build
```
- **Dagster** en http://localhost:3000: materializa el job `pipeline_mensual`
  (descarga → Spark → dbt). La primera vez procesa los 46 meses (varios minutos).
- **Dashboard** en http://localhost:8501.

Los datos viven en `data/` (volumen), fuera de la imagen.

### Local (Mac/Linux, Python 3.12 + Java 17)
```bash
make setup       # dependencias exactas de uv.lock
make pipeline    # descarga → Spark bronze/silver → estaciones → dbt
make dagster     # o: orquestado, UI en http://localhost:3000
make app         # dashboard en http://localhost:8501
make test        # 21 tests (reglas de silver con Spark + parsing de archivos)
```

## Decisiones de diseño

- **Una capa, un dueño.** Spark es dueño de bronze y silver (lo pesado y sucio:
  46 CSV con formatos cambiantes); dbt es dueño de gold (agregaciones en SQL con
  tests declarativos). Antes había dos silvers con reglas distintas; un bug
  corregido en uno seguía vivo en el otro.
- **Reglas como contrato.** Todas las reglas de silver viven en `ecobici/rules.py`,
  sin dependencias de Spark: las usan el job, los tests y los checks de Dagster.
- **Reglas decididas con datos.** Antes de fijar una regla se perfiló el histórico.
  Ejemplo: los viajes de menos de 1 min resultaron reales (estaciones vecinas a
  ~120 m), así que la regla quedó en `> 0 y ≤ 24 h`, no en `1 min – 3 h`.
- **Cuarentena, no borrado.** Lo que falla una regla va a `quarantine/` con su
  `dq_reason`; la reconciliación `bronze = silver + cuarentena + duplicados` cuadra
  exacta.
- **Hora local sin zona (`TIMESTAMP_NTZ`).** Spark guardaba instantes UTC y DuckDB
  los leía con 6 h de desfase. Ahora 12:10 en el CSV es 12:10 en cualquier motor
  (hay un test que lo garantiza).
- **Llave determinística.** `trip_id` = SHA-256 de 7 columnas crudas.
- **Migración con paridad.** Al mover gold de Spark a dbt, ambos corrieron en
  paralelo y se compararon llave por llave (3 tablas, cero diferencias) antes de
  borrar el job de Spark.
- **Configuración por entorno.** La ruta de los datos llega por la variable
  `ECOBICI_DATA_DIR`: el mismo código corre en la Mac y en Docker.
- **Dependencias fijadas.** `pyproject.toml` declara solo dependencias directas;
  `uv.lock` congela las ~150 versiones exactas (las mismas en local y en la imagen).

## Calidad de datos

- **21 tests de