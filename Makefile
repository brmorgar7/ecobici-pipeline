PY := .venv/bin/python

# Ruta ABSOLUTA de la carpeta data/. dbt (y después Dagster y Docker) la leen de aquí.
# $(CURDIR) es la carpeta donde corre make: la raíz del repo.
export ECOBICI_DATA_DIR := $(CURDIR)/data

# Los ejecutables del .venv primero en el PATH de los PROCESOS HIJOS: así Dagster encuentra dbt.
# Ojo: el make de macOS (3.81) no usa este PATH para buscar el primer comando de cada receta,
# por eso las recetas llevan la ruta completa (.venv/bin/...).
export PATH := $(CURDIR)/.venv/bin:$(PATH)

# Dónde guarda Dagster su historial (corridas, logs, materializaciones)
export DAGSTER_HOME := $(CURDIR)/.dagster

.PHONY: setup lock download-history spark-bronze spark-silver \
        stations gold pipeline dagster app test test-fast baseline

# ===== Setup =====
# --frozen: instala EXACTAMENTE lo que dice uv.lock
setup:
	uv sync --frozen

# Úsalo solo cuando cambies dependencias en pyproject.toml (y commitea uv.lock)
lock:
	uv lock

# ===== Viajes: Spark es dueño de bronze y silver =====
download-history:
	$(PY) ingest/download_history.py --since 2023

spark-bronze:
	$(PY) jobs/bronze_trips.py

spark-silver:
	$(PY) jobs/silver_trips.py

# ===== Estaciones: catálogo del GBFS (API en vivo) =====
stations:
	$(PY) ingest/load_stations.py

# ===== dbt es dueño de gold =====
gold:
	.venv/bin/dbt build --project-dir dbt --profiles-dir dbt

# ===== Punta a punta a mano (el orden lo garantiza esta lista) =====
pipeline: download-history spark-bronze spark-silver stations gold

# ===== Orquestación: Dagster (UI en http://localhost:3000) =====
dagster:
	mkdir -p .dagster
	.venv/bin/dagster dev -m ecobici.orchestration.definitions

# ===== Consumo =====
app:
	.venv/bin/streamlit run app/streamlit_app.py

# ===== Calidad =====
test:
	$(PY) -m pytest -v

test-fast:
	$(PY) -m pytest -v -m "not spark"

# Fase 3.3: foto de P1 (ya tomada; el script se niega a sobrescribirla)
baseline:
	$(PY) scripts/capture_p1_baseline.py