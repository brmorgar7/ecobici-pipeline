"""Silver: bronze (todo string) → viajes tipados, validados y deduplicados."""
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

BRONZE = "data/lake/bronze/trips"
SILVER = "data/lake/silver/trips"
QUARANTINE = "data/lake/quarantine/trips"

TS_FORMAT = "dd/MM/yyyy HH:mm:ss"
MAX_DURATION_MIN = 24 * 60
VALID_GENDERS = ["M", "F", "O"]
UNKNOWN_GENDER_RAW = "?"
MIN_AGE, MAX_AGE = 16, 90

# Columnas que identifican un viaje (en su forma cruda) para construir la llave
KEY_COLS = [
    "bike_id",
    "start_station_id",
    "start_date",
    "start_time",
    "end_station_id",
    "end_date",
    "end_time",
]


def build_spark() -> SparkSession:
    return (
        SparkSession.builder
        .master("local[*]")
        .appName("ecobici-silver-trips")
        .config("spark.driver.memory", "4g")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.session.timeZone", "America/Mexico_City")
        .getOrCreate()
    )


def parse_ts(date_col: str, time_col: str) -> Column:
    """Une fecha + hora y la parsea. Si el formato no coincide, regresa null en vez de tronar."""
    return F.try_to_timestamp(
        F.concat_ws(" ", F.col(date_col), F.col(time_col)),
        F.lit(TS_FORMAT),
    )


def make_trip_id() -> Column:
    """Llave determinística: hash SHA-256 de las columnas crudas del viaje."""
    parts = [F.coalesce(F.col(c), F.lit("")) for c in KEY_COLS]
    return F.sha2(F.concat_ws("|", *parts), 256)


def transform(bronze: DataFrame) -> DataFrame:
    gender = F.upper(F.col("user_gender"))
    age = F.col("user_age").try_cast("double").try_cast("int")
    duration = (F.unix_timestamp("ended_at") - F.unix_timestamp("started_at")) / 60

    return (
        bronze
        .withColumn("trip_id", make_trip_id())
        .withColumn("started_at", parse_ts("start_date", "start_time"))
        .withColumn("ended_at", parse_ts("end_date", "end_time"))
        .withColumn("duration_min", duration)
        .withColumn("user_age", F.when(age.between(MIN_AGE, MAX_AGE), age))
        .withColumn(
            "user_gender",
            F.when(gender.isin(VALID_GENDERS), gender)
            .when(gender == UNKNOWN_GENDER_RAW, F.lit("U")),
        )
        .withColumn(
            "dq_reason",
            F.when(F.col("started_at").isNull() | F.col("ended_at").isNull(), "fecha_invalida")
            .when(F.col("start_station_id").isNull() | F.col("end_station_id").isNull(), "estacion_nula")
            .when(F.col("duration_min") <= 0, "duracion_no_positiva")
            .when(F.col("duration_min") > MAX_DURATION_MIN, "duracion_mayor_24h"),
        )
    )


def main() -> None:
    spark = build_spark()

    bronze = spark.read.parquet(BRONZE)
    trips = transform(bronze)

    # 1. Separar: lo inválido va a cuarentena, no se borra
    quarantine = trips.filter(F.col("dq_reason").isNotNull())
    valid = trips.filter(F.col("dq_reason").isNull())

    # 2. Deduplicar por la llave
    deduped = valid.dropDuplicates(["trip_id"])

    # 3. Esquema final de silver, particionado por la fecha REAL del viaje
    silver = deduped.select(
        "trip_id",
        "user_gender",
        "user_age",
        "bike_id",
        "start_station_id",
        "end_station_id",
        "started_at",
        "ended_at",
        "duration_min",
        "source_file",
        "ingested_at",
        F.year("started_at").alias("year"),
        F.month("started_at").alias("month"),
    )

    silver.write.mode("overwrite").partitionBy("year", "month").parquet(SILVER)
    quarantine.write.mode("overwrite").parquet(QUARANTINE)

    # 4. Reconciliación: bronze = silver + cuarentena + duplicados
    s = spark.read.parquet(SILVER)
    q = spark.read.parquet(QUARANTINE)
    n_bronze, n_silver, n_quar = bronze.count(), s.count(), q.count()
    n_dupes = n_bronze - n_silver - n_quar

    print(f"\nBronze:      {n_bronze:>12,}")
    print(f"Silver:      {n_silver:>12,}")
    print(f"Cuarentena:  {n_quar:>12,}")
    print(f"Duplicados:  {n_dupes:>12,}\n")

    q.groupBy("dq_reason").count().orderBy(F.desc("count")).show(truncate=False)
    s.groupBy("year", "month").count().orderBy("year", "month").show(60)

    spark.stop()


if __name__ == "__main__":
    main()