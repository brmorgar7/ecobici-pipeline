"""Fase 4.4: compara el silver LOCAL contra el silver en S3.

Cuenta viajes y meses en las dos ubicaciones con DuckDB. Si coinciden,
la copia a S3 está completa y DuckDB sabe autenticarse con AWS.

Uso (desde la raíz del repo):
    .venv/bin/python scripts/check_s3_lake.py s3://ecobici-lake-XXXXXXXXXXXX

Credenciales: el perfil `ecobici-process` de ~/.aws/config (puente a `aws login`).
"""
import os
import sys
import time

import duckdb

PROFILE = os.environ.get("ECOBICI_AWS_PROFILE", "ecobici-process")
REGION = os.environ.get("AWS_REGION", "us-east-2")
DATA_DIR = os.environ.get("ECOBICI_DATA_DIR", "data")

# Mismo patrón que dbt/models/staging/_sources.yml: silver/trips/year=YYYY/month=M/*.parquet
SILVER_GLOB = "{base}/silver/trips/*/*/*.parquet"


def count_trips(con: duckdb.DuckDBPyConnection, base: str) -> tuple[int, int, float]:
    """Regresa (viajes, meses, segundos) del silver que vive en `base`."""
    path = SILVER_GLOB.format(base=base)
    start = time.perf_counter()
    trips, months = con.execute(
        f"""
        SELECT count(*), count(DISTINCT (year, month))
        FROM read_parquet('{path}', hive_partitioning = true)
        """
    ).fetchone()
    return trips, months, time.perf_counter() - start


def main() -> None:
    if len(sys.argv) != 2 or not sys.argv[1].startswith("s3://"):
        sys.exit("Uso: scripts/check_s3_lake.py s3://<bucket>")
    s3_base = sys.argv[1].rstrip("/")
    local_base = os.path.join(DATA_DIR, "lake")

    con = duckdb.connect()
    # Secret de S3: DuckDB le pide credenciales al perfil `process`, que a su vez
    # se las pide a la CLI (`aws configure export-credentials`). Nada de llaves en el código.
    con.execute(
        f"""
        CREATE OR REPLACE SECRET lake (
            TYPE s3,
            PROVIDER credential_chain,
            CHAIN 'process',
            PROFILE '{PROFILE}',
            REGION '{REGION}'
        )
        """
    )

    local = count_trips(con, local_base)
    print(f"local : {local[0]:>12,} viajes · {local[1]} meses · {local[2]:.1f} s")

    s3 = count_trips(con, s3_base)
    print(f"s3    : {s3[0]:>12,} viajes · {s3[1]} meses · {s3[2]:.1f} s")

    if local[:2] == s3[:2]:
        print("OK: S3 tiene exactamente lo mismo que tu disco")
    else:
        sys.exit("DIFERENCIA: revisa el `aws s3 sync` (¿faltan meses o archivos?)")


if __name__ == "__main__":
    main()