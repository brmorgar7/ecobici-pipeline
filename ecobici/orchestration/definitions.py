"""Definiciones de Dagster: todo el pipeline de Ecobici como un solo grafo de assets.

    landing/csv ─→ lake_bronze/trips ─→ lake_silver/trips ─┐
      (Python)         (Spark)              (Spark)         ├─→ modelos de dbt (gold)
                                     bronze/stations_raw ───┘
                                          (Python)

Las llaves de lake_silver/trips y bronze/stations_raw son las mismas que dbt les da
a sus sources (_sources.yml), así Dagster sabe que dbt depende de ellas.

Uso:
    make dagster      (abre la UI en http://localhost:3000)
"""
import os
import subprocess
import sys
from pathlib import Path

import dagster as dg
import duckdb
from dagster_dbt import DbtCliResource, DbtProject, dbt_assets

from ecobici import rules as R

ROOT = Path(__file__).resolve().parents[2]

# dagster-dbt siempre corre dbt desde dbt/, por eso la ruta de los datos va absoluta
os.environ.setdefault("ECOBICI_DATA_DIR", str(ROOT / "data"))

dbt_project = DbtProject(project_dir=ROOT / "dbt", profiles_dir=ROOT / "dbt")
dbt_project.prepare_if_dev()  # en `dagster dev`, regenera el manifest de dbt al arrancar


def run_script(context: dg.AssetExecutionContext, script: str, *args: str) -> None:
    """Corre un script del repo desde la raíz, igual que `make`. Si falla, el asset falla."""
    command = [sys.executable, script, *args]
    context.log.info(f"Ejecutando: {' '.join(command[1:])}")
    subprocess.run(command, cwd=ROOT, check=True)


# ---------- Ingesta ----------

@dg.asset(key=["landing", "csv"], group_name="ingesta", description="CSV mensuales del portal de datos abiertos")
def landing_csv(context: dg.AssetExecutionContext) -> None:
    run_script(context, "ingest/download_history.py", "--since", "2023")


@dg.asset(key=["bronze", "stations_raw"], group_name="ingesta", description="Catálogo de estaciones del GBFS")
def stations_raw(context: dg.AssetExecutionContext) -> None:
    run_script(context, "ingest/load_stations.py")


# ---------- Spark: bronze y silver ----------

@dg.asset(key=["lake_bronze", "trips"], deps=[landing_csv], group_name="spark",
          description="Viajes crudos en Parquet, todo como texto")
def bronze_trips(context: dg.AssetExecutionContext) -> None:
    run_script(context, "jobs/bronze_trips.py")


@dg.asset(key=["lake_silver", "trips"], deps=[bronze_trips], group_name="spark",
          description="Viajes tipados, validados (ecobici/rules.py) y deduplicados")
def silver_trips(context: dg.AssetExecutionContext) -> None:
    run_script(context, "jobs/silver_trips.py")


# ---------- Calidad: checks sobre los assets ----------

def reconcile_silver(data_dir: Path) -> dict:
    """Cuenta bronze, silver y cuarentena leyendo los Parquet con DuckDB (segundos, sin Spark)."""
    con = duckdb.connect()

    def count(pattern: str) -> int:
        return con.execute(f"select count(*) from read_parquet('{data_dir / pattern}')").fetchone()[0]

    n_bronze = count("lake/bronze/trips/*/*/*.parquet")
    n_silver = count("lake/silver/trips/*/*/*.parquet")
    n_quarantine = count("lake/quarantine/trips/*.parquet")
    con.close()
    return {
        "bronze": n_bronze,
        "silver": n_silver,
        "cuarentena": n_quarantine,
        "duplicados": n_bronze - n_silver - n_quarantine,
        "pct_cuarentena": round(100 * n_quarantine / n_bronze, 4),
    }


@dg.asset_check(asset=silver_trips, description=(
    "Reconciliación bronze = silver + cuarentena + duplicados, "
    f"con la cuarentena por debajo de {R.MAX_QUARANTINE_PCT} % (ecobici/rules.py)"
))
def silver_reconciliation() -> dg.AssetCheckResult:
    r = reconcile_silver(Path(os.environ["ECOBICI_DATA_DIR"]))
    passed = (
        r["silver"] > 0
        and r["duplicados"] >= 0
        and r["pct_cuarentena"] <= R.MAX_QUARANTINE_PCT
    )
    return dg.AssetCheckResult(passed=passed, metadata=r)


# ---------- dbt: gold ----------

@dbt_assets(manifest=dbt_project.manifest_path)
def ecobici_dbt(context: dg.AssetExecutionContext, dbt: DbtCliResource):
    yield from dbt.cli(["build"], context=context).stream()



# ---------- Automatización: job y schedule ----------

# Un job es una selección de assets que se corren juntos. Aquí: todo el pipeline.
pipeline_mensual = dg.define_asset_job(
    name="pipeline_mensual",
    selection=dg.AssetSelection.all(),
    description="Pipeline completo: CSV → Spark (bronze, silver) → dbt (gold)",
)

# El portal publica el CSV de un mes ya entrado el siguiente (el de octubre 2026 ya
# estaba el 14 de noviembre). Corremos el día 15 a las 3:00 a. m. (hora de la CDMX).
schedule_mensual = dg.ScheduleDefinition(
    job=pipeline_mensual,
    cron_schedule="0 3 15 * *",
    execution_timezone="America/Mexico_City",
)


defs = dg.Definitions(
    assets=[landing_csv, stations_raw, bronze_trips, silver_trips, ecobici_dbt],
    asset_checks=[silver_reconciliation],
    jobs=[pipeline_mensual],
    schedules=[schedule_mensual],
    resources={
        "dbt": DbtCliResource(project_dir=dbt_project),
    },
)