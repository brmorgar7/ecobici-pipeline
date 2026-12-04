PY := .venv/bin/python

# Ruta ABSOLUTA de la carpeta data/. dbt (y después Dagster y Docker) la leen de aquí.
# $(CURDIR) es la carpeta donde corre make: la raíz del repo.
export ECOBICI_DATA_DIR := $(CURDIR)/data

.PHONY: setup lock download-history spark-bronze spark-silver \
        stations gold pipeline app test test-fast baseline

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

# ===== Punta a punta (el orden lo garantiza esta lista; en la 3.8 lo hará Dagster) =====
pipeline: download-history spark-bronze spark-silver stations gold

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