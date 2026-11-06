.PHONY: setup bronze silver-gold all app agent

setup:
	python3 -m venv .venv && . .venv/bin/activate && pip install -r requirements.txt

bronze:
	python ingest/load_bronze.py
	python ingest/load_stations.py
	
silver-gold:
	cd dbt && dbt build --profiles-dir .

all: bronze silver-gold

app:
	streamlit run app/streamlit_app.py

# ===== P2: Spark =====
.PHONY: download-history spark-bronze test p2

download-history:
	python ingest/download_history.py --since 2023

spark-bronze:
	python jobs/bronze_trips.py

test:
	python -m pytest -v

p2: download-history spark-bronze