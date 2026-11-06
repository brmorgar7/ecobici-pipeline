from pyspark.sql import SparkSession
from pyspark.sql import functions as F
spark = (
    SparkSession.builder
    .master("local[*]")
    .appName("ecobici-smoke")
    .getOrCreate()
)

print(f"Spark version: {spark.version}")

df = spark.range(1_000_000)

df = df.withColumn("bucket", F.col("id") % 10)
(
    df.groupBy("bucket")
    .count()
    .orderBy("bucket")
    .show()
)
input("Spark UI en http://localhost:4040 — Enter para cerrar...")

# 6. Cerrar la sesión y liberar la JVM
spark.stop()