import time
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType
from common_spark import get_spark

spark = get_spark("Part3-SparkSQL")

trip_schema = StructType([
    StructField("trip_id", StringType(), True),
    StructField("user_id", StringType(), True),
    StructField("vehicle_id", StringType(), True),
    StructField("vehicle_type", StringType(), True),
    StructField("start_station", StringType(), True),
    StructField("end_station", StringType(), True),
    StructField("city", StringType(), True),
    StructField("status", StringType(), True),
    StructField("duration_s", IntegerType(), True),
    StructField("distance_km", DoubleType(), True),
    StructField("battery_pct", IntegerType(), True),
    StructField("price_mad", DoubleType(), True),
    StructField("event_time", StringType(), True),
])

station_schema = StructType([
    StructField("station_id", StringType(), True),
    StructField("name", StringType(), True),
    StructField("city", StringType(), True),
    StructField("neighborhood", StringType(), True),
    StructField("zone_type", StringType(), True),
    StructField("capacity", IntegerType(), True),
    StructField("latitude", DoubleType(), True),
    StructField("longitude", DoubleType(), True),
])

df_trips = spark.read.schema(trip_schema).json("s3a://lake/bronze/history/trips_history.jsonl")
df_stations = spark.read.schema(station_schema).json("s3a://lake/bronze/ref/stations.json")

df_ended = df_trips.filter(F.col("status") == "ENDED")

print("=" * 60)
print("PARTIE 3 : SPARK SQL & DATAFRAMES")
print("1. CA par ville (API DataFrame) :")
df_ended.groupBy("city").agg(F.round(F.sum("price_mad"), 2).alias("ca_total")).show()

print("2. CA par ville (Spark SQL) :")
df_ended.createOrReplaceTempView("trips_ended")
spark.sql("SELECT city, ROUND(SUM(price_mad), 2) AS ca_total FROM trips_ended GROUP BY city").show()

print("3. Jointure avec stations (par ville et type de zone) :")
df_joined = df_ended.join(
    df_stations.select("station_id", "zone_type", "neighborhood"),
    df_ended.start_station == df_stations.station_id,
    "left"
)
df_joined.groupBy("city", "zone_type").agg(
    F.count("*").alias("nb_trajets"),
    F.round(F.sum("price_mad"), 2).alias("ca_total")
).orderBy("city", F.desc("ca_total")).show(20)

print("4. Plan d'execution explain(True) :")
df_joined.explain(True)

@F.udf(StringType())
def trip_band_udf(d):
    if d is None: return None
    if d < 600: return "court"
    elif d <= 1800: return "moyen"
    return "long"

t0 = time.time()
df_joined.withColumn("trip_band", trip_band_udf("duration_s")).count()
t_udf = time.time() - t0

t1 = time.time()
df_silver = df_joined.withColumn(
    "trip_band",
    F.when(F.col("duration_s") < 600, "court")
     .when(F.col("duration_s") <= 1800, "moyen")
     .otherwise("long")
)
df_silver.count()
t_native = time.time() - t1

print(f"5. Comparaison performance -> Temps UDF: {t_udf:.2f}s vs when/otherwise: {t_native:.2f}s")

df_silver.write.mode("overwrite").partitionBy("city").parquet("s3a://lake/silver/trips_history/")
print("6. Ecriture Parquet Silver terminee : s3a://lake/silver/trips_history/")
print("=" * 60)
spark.stop()
