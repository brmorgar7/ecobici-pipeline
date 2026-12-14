"""Fase 4.4 (parte 3): Spark leyendo y escribiendo en S3 con el conector s3a.

Demo ACOTADA (no toca los jobs del pipeline):
  1. lee UN mes del silver que está en S3,
  2. cuenta viajes por día,
  3. escribe ese resultado (unos KB) de vuelta en S3, en demo/daily_trips/,
  4. lo vuelve a leer desde S3 para comprobar que la suma cuadra.

Uso (desde la raíz del repo):
    .venv/bin/python scripts/s3a_demo.py s3a://ecobici-lake-XXXXXXXXXXXX 2026 11

Credenciales: perfil `ecobici-process` de ~/.aws/config (puente a `aws login`).
"""
import os
import sys
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from ecobici import rules as R

# El conector S3A vive en hadoop-aws. Su versión DEBE ser igual a la de Hadoop
# que trae PySpark 4.3.0 (pyspark/jars/hadoop-client-api-3.5.0.jar).
# Spark lo descarga de Maven Central la primera vez, junto con el AWS SDK v2 (bundle).
HADOOP_AWS = "org.apache.hadoop:hadoop-aws:3.5.0"

# El AWS SDK v2 dentro de Spark lee el perfil de esta variable de entorno.
AWS_PROFILE = os.environ.get("ECOBICI_AWS_PROFILE", "ecobici-process")
REGION = os.environ.get("AWS_REGION", "us-east-2")


def build_spark() -> SparkSession:
    # Se define ANTES de arrancar Spark: la JVM hereda las variables de entorno de Python
    os.environ["AWS_PROFILE"] = AWS_PROFILE
    return (
        SparkSession.builder
        .master("local[*]")
        .appName("ecobici-s3a-demo")
        .config("spark.jars.packages", HADOOP_AWS)
        # Credenciales: el proveedor de PERFILES del AWS SDK v2 → lee ~/.aws/config,
        # ve credential_process en [profile ecobici-process] y le pide las credenciales a la CLI
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "software.amazon.awssdk.auth.credentials.ProfileCredentialsProvider",
        )
        .config("spark.hadoop.fs.s3a.endpoint.region", REGION)
        .config("spark.sql.session.timeZone", R.TIMEZONE)
        .getOrCreate()
    )


def main() -> None:
    if len(sys.argv) != 4 or not sys.argv[1].startswith("s3a://"):
        sys.exit("Uso: scripts/s3a_demo.py s3a://<bucket> <año> <mes>")
    base = sys.argv[1].rstrip("/")
    year, month = int(sys.argv[2]), int(sys.argv[3])

    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    # ---- 1. Leer: el filtro por year/month hace partition pruning ----
    start = time.perf_counter()
    trips = (
        spark.read.parquet(f"{base}/silver/trips")
        .where((F.col("year") == year) & (F.col("month") == month))
    )

    # ---- 2. Transformar: viajes por día ----
    daily = (
        trips.groupBy(F.to_date("started_at").alias("trip_date"))
        .agg(F.count("*").alias("viajes"))
        .orderBy("trip_date")
    )

    # ---- 3. Escribir en S3: un solo archivo (coalesce), es un resultado chiquito ----
    out = f"{base}/demo/daily_trips/year={year}/month={month}"
    daily.coalesce(1).write.mode("overwrite").parquet(out)
    print(f"escrito en {out} · {time.perf_counter() - start:.1f} s")

    # ---- 4. Comprobar: leer lo que escribimos, desde S3 ----
    check = spark.read.parquet(out)
    days, total = check.agg(F.count("*"), F.sum("viajes")).first()
    print(f"leído de S3: {days} días · {total:,} viajes")
    check.orderBy("trip_date").show(5)

    spark.stop()


if __name__ == "__main__":
    main()