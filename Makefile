PY := .venv/bin/python

.PHONY: setup bronze silver-gold all app \
        download-history spark-bronze spark-silver spark-gold test p2

# ===== Setup =====
setup:
	uv venv --python 3.12
	uv pip install -r requirements.txt

# ===== P1: DuckDB + dbt =====
bronze:
	$(PY) ingest/load_bronze.py
	$(PY) ingest/load_stations.py

silver-gold:
	cd dbt && ../.venv/bin/dbt build --profiles-dir .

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

test:
	$(PY) -m pytest -v

p2: download-history spark-bronze spark-silver spark-gold silver-gold