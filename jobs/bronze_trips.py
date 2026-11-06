"""Bronze: CSV crudos de data/landing → Parquet particionado, todo como string."""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

LANDING = "data/landing"
BRONZE = "data/lake/bronze/trips"

# Nombres canónicos, en el MISMO orden que las columnas del CSV
CANONICAL = [
    "user_gender",
    "user_age",
    "bike_id",
    "start_station_id",
    "start_date",
    "start_time",
    "end_station_id",
    "end_date",
    "end_time",
]

# Todo como string: bronze no interpreta tipos
SCHEMA = StructType([StructField(c, StringType(), True) for c in CANONICAL])


def build_spark() -> SparkSession:
    return (
        SparkSession.builder
        .master("local[*]")
        .appName("ecobici-bronze-trips")
        .config("spark.driver.memory", "4g")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .getOrCreate()
    )


def main() -> None:
    spark = build_spark()

    raw = (
        spark.read
        .option("header", True)          # la primera línea es header → se salta
        .option("enforceSchema", True)   # ignora los nombres del header y usa SCHEMA por posición
        .option("basePath", LANDING)     # para descubrir year= y month= como columnas
        .schema(SCHEMA)
        .csv(f"{LANDING}/year=*/month=*/*.csv")
    )

    # Limpia espacios y \r al inicio y al final de cada columna
    cleaned = raw.select(
        *[F.regexp_replace(F.col(c), r"^\s+|\s+$", "").alias(c) for c in CANONICAL],
        "year",
        "month",
        F.col("_metadata.file_path").alias("source_file"),
        F.current_timestamp().alias("ingested_at"),
    )

    (
        cleaned.write
        .mode("overwrite")
        .partitionBy("year", "month")
        .parquet(BRONZE)
    )

    # Verificación: leer de vuelta el Parquet y contar filas por partición
    bronze = spark.read.parquet(BRONZE)
    print(f"Total filas en bronze: {bronze.count():,}")
    bronze.groupBy("year", "month").count().orderBy("year", "month").show(60)

    input("Spark UI en http://localhost:4040 — Enter para cerrar...")
    spark.stop()


if __name__ == "__main__":
    main()