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
from dagster_dbt import DbtCliResource, DbtProject, dbt_assets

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


# ---------- dbt: gold ----------

@dbt_assets(manifest=dbt_project.manifest_path)
def ecobici_dbt(context: dg.AssetExecutionContext, dbt: DbtCliResource):
    yield from dbt.cli(["build"], context=context).stream()


defs = dg.Definitions(
    assets=[landing_csv, stations_raw, bronze_trips, silver_trips, ecobici_dbt],
    resources={
        "dbt": DbtCliResource(project_dir=dbt_project),
    },
)