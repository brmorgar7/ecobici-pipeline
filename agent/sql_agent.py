"""
Capa AI: pregúntale a gold en español. Corre con: python agent/sql_agent.py

TODO(tú) — esto es tu lección de LangChain del día:
  1. Elige proveedor de LLM e instala su paquete (langchain-anthropic, langchain-openai...).
  2. Construye el agente con create_sql_agent apuntando SOLO al schema gold.
  3. Restringe a solo lectura (read_only=True) y limita las tablas expuestas.
  4. Prueba: "¿qué estación se vacía más entre 7 y 9 am entre semana?"
"""
from pathlib import Path

from langchain_community.utilities import SQLDatabase

DB = Path(__file__).resolve().parents[1] / "data" / "ecobici.duckdb"

db = SQLDatabase.from_uri(
    f"duckdb:///{DB}",
    schema="gold",
    include_tables=["fct_trips", "agg_station_hourly"],
    engine_args={"connect_args": {"read_only": True}},
)

if __name__ == "__main__":
    print("Tablas visibles para el agente:", db.get_usable_table_names())
    print(db.get_table_info())
    # llm = ...
    # agent = create_sql_agent(llm, db=db, agent_type="tool-calling", verbose=True)
    # agent.invoke({"input": "¿Cuál es la hora pico de viajes?"})
