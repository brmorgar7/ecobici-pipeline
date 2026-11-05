.PHONY: setup bronze silver-gold all app agent

setup:
	python3 -m venv .venv && . .venv/bin/activate && pip install -r requirements.txt

bronze:
	pyhton ingest/load_stations.py
	python ingest/load_bronze.py

silver-gold:
	cd dbt && dbt build --profiles-dir .

all: bronze silver-gold

app:
	streamlit run app/streamlit_app.py

agent:
	python agent/sql_agent.py
