"""Silver: bronze (todo string) → viajes tipados, validados y deduplicados.

Las reglas NO viven aquí: vienen de ecobici/rules.py (contrato de datos).
"""
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from ecobici import rules as R

BRONZE = "data/lake/bronze/trips"
SILVER = "data/lake/silver/trips"
QUARANTINE = "data/lake/quarantine/trips"

SILVER_COLUMNS = [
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
]


def build_spark() -> SparkSession:
    return (
        SparkSession.builder
        .master("local[*]")
        .appName("ecobici-silver-trips")
        .config("spark.driver.memory", "4g")
        .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
        .config("spark.sql.session.timeZone", R.TIMEZONE)
        .getOrCreate()
    )


def parse_ts(date_col: str, time_col: str) -> Column:
    """Une fecha + hora y la parsea. Si el formato no coincide, regresa null en vez de tronar."""
    return F.try_to_timestamp(
        F.concat_ws(" ", F.col(date_col), F.col(time_col)),
        F.lit(R.TS_FORMAT),
    )


def make_trip_id() -> Column:
    """Llave determinística: hash SHA-256 de las columnas crudas del viaje."""
    parts = [F.coalesce(F.col(c), F.lit("")) for c in R.KEY_COLS]
    return F.sha2(F.concat_ws(R.KEY_SEPARATOR, *parts), 256)


def transform(bronze: DataFrame) -> DataFrame:
    """Tipa, normaliza y etiqueta cada viaje con su dq_reason. No filtra: solo agrega columnas."""
    gender = F.upper(F.col("user_gender"))
    age = F.col("user_age").try_cast("double").try_cast("int")
    duration = (F.unix_timestamp("ended_at") - F.unix_timestamp("started_at")) / 60

    return (
        bronze
        .withColumn("trip_id", make_trip_id())
        .withColumn("started_at", parse_ts("start_date", "start_time"))
        .withColumn("ended_at", parse_ts("end_date", "end_time"))
        .withColumn("duration_min", duration)
        .withColumn("user_age", F.when(age.between(R.MIN_AGE, R.MAX_AGE), age))
        .withColumn(
            "user_gender",
            F.when(gender.isin(R.VALID_GENDERS), gender)
            .when(gender == R.UNKNOWN_GENDER_RAW, F.lit(R.UNKNOWN_GENDER)),
        )
        .withColumn(
            "dq_reason",
            F.when(F.col("started_at").isNull() | F.col("ended_at").isNull(), R.DQ_FECHA_INVALIDA)
            .when(F.col("start_station_id").isNull() | F.col("end_station_id").isNull(), R.DQ_ESTACION_NULA)
            .when(F.col("duration_min") <= 0, R.DQ_DURACION_NO_POSITIVA)
            .when(F.col("duration_min") > R.MAX_DURATION_MIN, R.DQ_DURACION_MAYOR_24H),
        )
    )


def to_local_time(df: DataFrame) -> DataFrame:
    """Convierte started_at / ended_at a TIMESTAMP_NTZ (hora local "de pared", sin zona).

    Así cualquier lector (Spark, DuckDB, pandas) ve la misma hora que el CSV original.
    El cast LTZ → NTZ usa spark.sql.session.timeZone, por eso es obligatorio fijarla.
    """
    return (
        df
        .withColumn("started_at", F.col("started_at").cast("timestamp_ntz"))
        .withColumn("ended_at", F.col("ended_at").cast("timestamp_ntz"))
    )


def to_silver_schema(valid: DataFrame) -> DataFrame:
    """Esquema final de silver, con hora local y columnas de partición."""
    return (
        to_local_time(valid)
        .select(
            *SILVER_COLUMNS,
            F.year("started_at").alias("year"),
            F.month("started_at").alias("month"),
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

    # 3. Escribir silver, particionado por la fecha REAL (local) de inicio del viaje
    silver = to_silver_schema(deduped)
    silver.write.mode("overwrite").partitionBy("year", "month").parquet(SILVER)
    to_local_time(quarantine).write.mode("overwrite").parquet(QUARANTINE)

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