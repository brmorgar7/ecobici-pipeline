"""Gold: silver → tablas agregadas listas para el dashboard."""
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

SILVER = "data/lake/silver/trips"
GOLD = "data/lake/gold"


def build_spark() -> SparkSession:
    return (
        SparkSession.builder
        .master("local[*]")
        .appName("ecobici-gold")
        .config("spark.driver.memory", "4g")
        .config("spark.sql.session.timeZone", "America/Mexico_City")
        .getOrCreate()
    )


def daily_trips(silver: DataFrame) -> DataFrame:
    daily = (
        silver
        .withColumn("trip_date", F.to_date("started_at"))
        .groupBy("trip_date")
        .agg(
            F.count("*").alias("trips"),
            F.round(F.avg("duration_min"), 2).alias("avg_duration_min"),
            F.countDistinct("bike_id").alias("active_bikes"),
            F.sum(F.when(F.col("user_gender") == "F", 1).otherwise(0)).alias("trips_female"),
        )
    )
    # Promedio móvil: el día actual + los 6 anteriores
    w7 = Window.orderBy("trip_date").rowsBetween(-6, 0)
    return daily.withColumn("trips_7d_avg", F.round(F.avg("trips").over(w7), 1))


def station_monthly_flow(silver: DataFrame) -> DataFrame:
    departures = (
        silver
        .groupBy("year", "month", F.col("start_station_id").alias("station_id"))
        .agg(F.count("*").alias("departures"))
    )
    arrivals = (
        silver
        .groupBy("year", "month", F.col("end_station_id").alias("station_id"))
        .agg(F.count("*").alias("arrivals"))
    )
    return (
        departures
        .join(arrivals, on=["year", "month", "station_id"], how="full_outer")
        .fillna(0, subset=["departures", "arrivals"])
        .withColumn("net_flow", F.col("arrivals") - F.col("departures"))
    )


def hourly_profile(silver: DataFrame) -> DataFrame:
    with_cols = (
        silver
        .withColumn("trip_date", F.to_date("started_at"))
        .withColumn("weekday", F.dayofweek("started_at"))
        .withColumn("hour", F.hour("started_at"))
    )
    return (
        with_cols
        .groupBy("year", "weekday", "hour")
        .agg(
            F.count("*").alias("trips"),
            F.countDistinct("trip_date").alias("n_days"),
        )
        .withColumn("avg_trips_per_day", F.round(F.col("trips") / F.col("n_days"), 1))
    )


def main() -> None:
    spark = build_spark()
    silver = spark.read.parquet(SILVER)

    daily = daily_trips(silver)
    daily.coalesce(1).write.mode("overwrite").parquet(f"{GOLD}/daily_trips")

    flow = station_monthly_flow(silver)
    flow.write.mode("overwrite").partitionBy("year").parquet(f"{GOLD}/station_monthly_flow")

    profile = hourly_profile(silver)
    profile.coalesce(1).write.mode("overwrite").parquet(f"{GOLD}/hourly_profile")

    # Verificación rápida
    d = spark.read.parquet(f"{GOLD}/daily_trips")
    print(f"daily_trips: {d.count():,} días")
    d.orderBy(F.desc("trips")).show(5)

    f = spark.read.parquet(f"{GOLD}/station_monthly_flow")
    print("Estaciones que más se vacían en 2026-09:")
    f.filter("year = 2026 AND month = 9").orderBy("net_flow").show(5)

    spark.stop()


if __name__ == "__main__":
    main()