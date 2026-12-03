"""Congela la línea base de P1 ANTES de cualquier cambio de la fase 3.

Copia a data/audit/p1_baseline.duckdb (un archivo que dbt nunca toca):
  - las tablas de P1 (silver.stg_trips, gold.*) y del histórico (history.*)
  - lo que el dashboard MOSTRABA: KPIs, viajes por hora y el mapa por defecto
  - metadatos: cuándo, desde qué commit y desde qué archivo se capturó

Además escribe docs/audit/p1_baseline.md (pequeño, va a git) con los números clave.

La línea base es inmutable: si el archivo ya existe, el script se niega a
sobrescribirlo. Usa --force solo si sabes exactamente por qué.

Uso:
    .venv/bin/python scripts/capture_p1_baseline.py
"""
import argparse
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parents[1]
SOURCE_DB = ROOT / "data" / "ecobici.duckdb"
BASELINE_DB = ROOT / "data" / "audit" / "p1_baseline.duckdb"
SUMMARY_MD = ROOT / "docs" / "audit" / "p1_baseline.md"

# Tablas que se copian tal cual: (esquema, tabla)
TABLES = [
    ("silver", "stg_trips"),
    ("gold", "fct_trips"),
    ("gold", "agg_station_hourly"),
    ("gold", "dim_stations"),
    ("history", "hist_daily_trips"),
    ("history", "hist_station_monthly_flow"),
    ("history", "hist_hourly_profile"),
]

# Lo que el dashboard de inicio calculaba, con las MISMAS queries de app/streamlit_app.py
DASHBOARD = {
    "kpis": """
        select count(*) as viajes,
               round(median(duration_min), 1) as mediana_min,
               count(distinct start_station_id) as estaciones
        from p1.gold.fct_trips
    """,
    "viajes_por_hora": """
        select start_hour, count(*) as viajes
        from p1.gold.fct_trips
        group by 1
        order by 1
    """,
    "mapa_7_9_laborable": """
        select d.station_id, d.station_name, d.lat, d.lon,
               sum(a.net_flow) as flujo
        from p1.gold.agg_station_hourly a
        join p1.gold.dim_stations d on a.station_id = d.station_id
        where a.hour between 7 and 9
          and isodow(a.trip_date) <= 5
        group by 1, 2, 3, 4
        order by flujo
    """,
}


def git_commit() -> str:
    try:
        out = subprocess.run(
            ["git", "rev-parse", "--short", "HEAD"],
            cwd=ROOT, capture_output=True, text=True, check=True,
        )
        return out.stdout.strip()
    except (subprocess.CalledProcessError, FileNotFoundError):
        return "desconocido"


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--force", action="store_true", help="sobrescribe una línea base existente")
    args = parser.parse_args()

    if not SOURCE_DB.exists():
        sys.exit(f"No existe {SOURCE_DB}. Corre primero el pipeline de P1.")
    if BASELINE_DB.exists() and not args.force:
        sys.exit(f"{BASELINE_DB} ya existe. La línea base no se sobrescribe (usa --force si es a propósito).")

    BASELINE_DB.parent.mkdir(parents=True, exist_ok=True)
    BASELINE_DB.unlink(missing_ok=True)

    con = duckdb.connect(str(BASELINE_DB))
    con.execute(f"attach '{SOURCE_DB}' as p1 (read_only)")

    # 1. Tablas completas
    counts: dict[str, int] = {}
    for schema, table in TABLES:
        con.execute(f"create schema if not exists {schema}")
        con.execute(f"create table {schema}.{table} as select * from p1.{schema}.{table}")
        counts[f"{schema}.{table}"] = con.execute(f"select count(*) from {schema}.{table}").fetchone()[0]

    # 2. Lo que el dashboard mostraba
    con.execute("create schema if not exists dashboard")
    for name, sql in DASHBOARD.items():
        con.execute(f"create table dashboard.{name} as {sql}")

    # 3. Metadatos de la captura
    captured_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
    source_mtime = datetime.fromtimestamp(SOURCE_DB.stat().st_mtime, timezone.utc).isoformat(timespec="seconds")
    commit = git_commit()
    con.execute(
        "create table meta as select ? as captured_at, ? as git_commit, ? as source_db, ? as source_mtime",
        [captured_at, commit, str(SOURCE_DB.relative_to(ROOT)), source_mtime],
    )

    viajes, mediana, estaciones = con.execute("select * from dashboard.kpis").fetchone()
    rango = con.execute("select min(started_at), max(started_at) from gold.fct_trips").fetchone()
    stg = con.execute("""
        select count(*) filter (where is_valid),
               count(*) filter (where not is_valid),
               count(*) filter (where is_valid is null)
        from silver.stg_trips
    """).fetchone()
    con.execute("detach p1")
    con.close()

    # 4. Resumen legible para git
    lines = [
        "# Línea base de P1 (antes de la fase 3)",
        "",
        f"- Capturada: {captured_at} (UTC)",
        f"- Commit: `{commit}`",
        f"- Fuente: `data/ecobici.duckdb` (modificado {source_mtime} UTC)",
        "- Copia completa: `data/audit/p1_baseline.duckdb` (no va a git)",
        "",
        "## Dashboard de inicio",
        "",
        "| KPI | Valor |",
        "|---|---|",
        f"| Viajes válidos | {viajes:,} |",
        f"| Duración mediana (min) | {mediana} |",
        f"| Estaciones activas | {estaciones:,} |",
        f"| Rango de `started_at` | {rango[0]} → {rango[1]} |",
        "",
        "## `silver.stg_trips` por la regla de P1 (1 min–3 h)",
        "",
        "| is_valid | Viajes |",
        "|---|---|",
        f"| true | {stg[0]:,} |",
        f"| false | {stg[1]:,} |",
        f"| null (fecha no parseable) | {stg[2]:,} |",
        "",
        "## Filas por tabla",
        "",
        "| Tabla | Filas |",
        "|---|---|",
        *[f"| `{name}` | {n:,} |" for name, n in counts.items()],
        "",
    ]
    SUMMARY_MD.parent.mkdir(parents=True, exist_ok=True)
    SUMMARY_MD.write_text("\n".join(lines), encoding="utf-8")

    print("\n".join(lines))
    print(f"✓ Línea base en {BASELINE_DB.relative_to(ROOT)}")
    print(f"✓ Resumen en {SUMMARY_MD.relative_to(ROOT)}")


if __name__ == "__main__":
    main()