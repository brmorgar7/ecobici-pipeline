"""Carga el catálogo de estaciones (GBFS) a bronze.stations_raw."""
from pathlib import Path
import duckdb

ROOT = Path(__file__).resolve().parents[1]
DB_PATH = ROOT / "data" / "ecobici.duckdb"
GBFS_URL = "https://gbfs.mex.lyftbikes.com/gbfs/es/station_information.json"

def main() -> None:
    with duckdb.connect(str(DB_PATH)) as con:
        con.execute("CREATE SCHEMA IF NOT EXISTS bronze")

        con.execute(
            """
            CREATE OR REPLACE TABLE bronze.stations_raw AS
            SELECT
                unnest(data.stations, recursive := true),
                now() AS _loaded_at
            FROM read_json_auto(?)
            """,
            [GBFS_URL],
        )

        n = con.execute("SELECT count(*) FROM bronze.stations_raw").fetchone()[0]
        print(f"✓ bronze.stations_raw → {n:,} estaciones")

if __name__ == "__main__":
    main() 