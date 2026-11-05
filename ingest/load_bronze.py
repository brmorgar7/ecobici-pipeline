"""
Capa BRONZE: carga los CSV crudos de Ecobici (data/raw/*.csv) a DuckDB.

- Todo se guarda como texto (VARCHAR): en bronze no se interpreta nada.
- Los nombres de columna cambian entre meses (p. ej. "Ciclo_EstacionArribo"
  vs "Ciclo_Estacion_Arribo"), así que se normalizan a un esquema canónico.
- Es idempotente: si vuelves a cargar un archivo, primero borra sus filas.

Uso:
    python ingest/load_bronze.py                 # carga todo data/raw/*.csv
    python ingest/load_bronze.py data/raw/2026-09.csv
"""
from __future__ import annotations

import re
import sys
import unicodedata
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parents[1]
RAW_DIR = ROOT / "data" / "raw"
DB_PATH = ROOT / "data" / "ecobici.duckdb"

# clave normalizada (sin acentos, minúsculas, solo alfanumérico) -> columna canónica
COLUMN_MAP = {
    "generousuario": "genero_usuario",
    "edadusuario": "edad_usuario",
    "bici": "bici",
    "cicloestacionretiro": "estacion_retiro",
    "fecharetiro": "fecha_retiro",
    "horaretiro": "hora_retiro",
    "cicloestacionarribo": "estacion_arribo",
    "fechaarribo": "fecha_arribo",
    "horaarribo": "hora_arribo",
}
CANONICAL = list(dict.fromkeys(COLUMN_MAP.values()))


def normalize(name: str) -> str:
    name = unicodedata.normalize("NFKD", name).encode("ascii", "ignore").decode()
    return re.sub(r"[^a-z0-9]", "", name.lower())


def ensure_table(con: duckdb.DuckDBPyConnection) -> None:
    con.execute("CREATE SCHEMA IF NOT EXISTS bronze")
    cols = ",\n  ".join(f"{c} VARCHAR" for c in CANONICAL)
    con.execute(
        f"""
        CREATE TABLE IF NOT EXISTS bronze.trips_raw (
          {cols},
          _source_file VARCHAR,
          _loaded_at TIMESTAMP
        )
        """
    )


def load_file(con: duckdb.DuckDBPyConnection, path: Path) -> int:
    rel = con.read_csv(str(path), all_varchar=True, header=True)
    mapping: dict[str, str] = {}
    unknown = []
    for col in rel.columns:
        key = normalize(col)
        if key in COLUMN_MAP:
            mapping[COLUMN_MAP[key]] = col
        else:
            unknown.append(col)

    missing = [c for c in CANONICAL if c not in mapping]
    if unknown:
        print(f"  ⚠ {path.name}: columnas no reconocidas (se ignoran): {unknown}")
    if missing:
        print(f"  ⚠ {path.name}: faltan columnas (quedan NULL): {missing}")

    select_cols = ", ".join(
        f'"{mapping[c]}" AS {c}' if c in mapping else f"NULL AS {c}" for c in CANONICAL
    )
    con.execute("DELETE FROM bronze.trips_raw WHERE _source_file = ?", [path.name])
    con.register("src", rel)
    con.execute(
        f"""
        INSERT INTO bronze.trips_raw
        SELECT {select_cols}, ? AS _source_file, now() AS _loaded_at
        FROM src
        """,
        [path.name],
    )
    con.unregister("src")
    return con.execute(
        "SELECT count(*) FROM bronze.trips_raw WHERE _source_file = ?", [path.name]
    ).fetchone()[0]


def main(args: list[str]) -> None:
    files = [Path(a) for a in args] or sorted(RAW_DIR.glob("*.csv"))
    if not files:
        sys.exit(f"No hay CSV en {RAW_DIR}. Descárgalos de https://ecobici.cdmx.gob.mx/datos-abiertos")

    DB_PATH.parent.mkdir(parents=True, exist_ok=True)
    with duckdb.connect(str(DB_PATH)) as con:
        ensure_table(con)
        for f in files:
            n = load_file(con, f)
            print(f"✓ {f.name}: {n:,} filas")
        total = con.execute("SELECT count(*) FROM bronze.trips_raw").fetchone()[0]
        print(f"\nbronze.trips_raw → {total:,} filas en total ({DB_PATH.name})")


if __name__ == "__main__":
    main(sys.argv[1:])
