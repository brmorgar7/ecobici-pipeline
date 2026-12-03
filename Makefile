PY := .venv/bin/python

.PHONY: setup lock bronze silver-gold all app \
        download-history spark-bronze spark-silver spark-gold \
        test test-fast baseline p2

# ===== Setup =====
# --frozen: instala EXACTAMENTE lo que dice uv.lock; si el lock no cuadra con
# pyproject.toml, falla en vez de resolver versiones nuevas por su cuenta.
setup:
	uv sync --frozen

# Úsalo solo cuando cambies dependencias en pyproject.toml (y commitea uv.lock)
lock:
	uv lock

# ===== P1: DuckDB + dbt (se retira en la fase 3.3) =====
bronze:
	$(PY) ingest/load_bronze.py
	$(PY) ingest/load_stations.py

silver-gold:
	.venv/bin/dbt build --project-dir dbt --profiles-dir dbt

all: bronze silver-gold

app:
	.venv/bin/streamlit run app/streamlit_app.py

# ===== P2: Spark =====
download-history:
	$(PY) ingest/download_history.py --since 2023

spark-bronze:
	$(PY) jobs/bronze_trips.py

spark-silver:
	$(PY) jobs/silver_trips.py

spark-gold:
	$(PY) jobs/gold_trips.py

# ===== Calidad =====
test:
	$(PY) -m pytest -v

# Sin los tests que levantan Spark (segundos en vez de ~20 s)
test-fast:
	$(PY) -m pytest -v -m "not spark"

# Requisito de entrada de la fase 3.3: congela los números de P1 una sola vez
baseline:
	$(PY) scripts/capture_p1_baseline.py

p2: download-history spark-bronze spark-silver spark-gold silver-gold