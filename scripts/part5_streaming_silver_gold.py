from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType
from common_spark import get_spark

spark = get_spark("Part5-Pipeline-Prod", with_delta=True)
spark.sparkContext.setLogLevel("WARN")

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

df_stations = spark.read.json("s3a://lake/bronze/ref/stations.json").select("station_id", "neighborhood", "zone_type")

stream_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "trips")
    .option("startingOffsets", "latest")
    .load()
    .selectExpr("CAST(value AS STRING) as json_str")
    .select(F.from_json("json_str", trip_schema).alias("data"))
    .select("data.*", F.to_timestamp("data.event_time").alias("event_ts"))
    .withWatermark("event_ts", "10 minutes")
    .dropDuplicates(["trip_id", "status"])
    .join(df_stations, F.col("start_station") == df_stations.station_id, "left")
    .withColumn("date", F.to_date("event_ts"))
    .withColumn(
        "trip_band",
        F.when(F.col("duration_s") < 600, "court")
         .when(F.col("duration_s") <= 1800, "moyen")
         .otherwise("long")
    )
)

# 1. Sink Silver Parquet partitionne par city et date
q_silver = (
    stream_df.writeStream
    .format("parquet")
    .option("path", "s3a://lake/silver/trips_clean/")
    .option("checkpointLocation", "s3a://lake/checkpoints/silver_trips/")
    .partitionBy("city", "date")
    .outputMode("append")
    .start()
)

# 2. Fenetre Tumbling 10 min -> Gold Delta Lake
kpi_tumbling = (
    stream_df.filter(F.col("status") == "ENDED")
    .groupBy(F.window("event_ts", "10 minutes"), "city")
    .agg(
        F.count("*").alias("nb_trips"),
        F.round(F.sum("price_mad"), 2).alias("ca_mad"),
        F.round(F.avg("duration_s"), 2).alias("avg_duration_s")
    )
)

q_gold_tumbling = (
    kpi_tumbling.writeStream
    .format("delta")
    .option("path", "s3a://lake/gold/kpi_city_10min/")
    .option("checkpointLocation", "s3a://lake/checkpoints/gold_kpi_tumbling/")
    .outputMode("append")
    .start()
)

# 3. Fenetre Sliding 10 min glissant toutes les 5 min : taux pannes & annulations
kpi_sliding = (
    stream_df
    .groupBy(F.window("event_ts", "10 minutes", "5 minutes"), "city")
    .agg(
        F.count("*").alias("total_events"),
        F.sum(F.when(F.col("status") == "FAULT_REPORTED", 1).otherwise(0)).alias("faults"),
        F.sum(F.when(F.col("status") == "CANCELLED", 1).otherwise(0)).alias("cancels")
    )
    .withColumn("fault_rate", F.round(F.col("faults") / F.col("total_events"), 4))
    .withColumn("cancel_rate", F.round(F.col("cancels") / F.col("total_events"), 4))
)

q_gold_sliding = (
    kpi_sliding.writeStream
    .format("parquet")
    .option("path", "s3a://lake/gold/kpi_city_sliding/")
    .option("checkpointLocation", "s3a://lake/checkpoints/gold_kpi_sliding/")
    .outputMode("append")
    .start()
)

# 4. Fenetre Session (inactivite 5 min) par user_id
kpi_session = (
    stream_df
    .groupBy(F.session_window("event_ts", "5 minutes").alias("session_win"), "user_id")
    .agg(
        F.count("*").alias("trips_in_session")
    )
    .withColumn("session_duration_s", F.unix_timestamp("session_win.end") - F.unix_timestamp("session_win.start"))
)

q_gold_session = (
    kpi_session.writeStream
    .format("parquet")
    .option("path", "s3a://lake/gold/kpi_user_session/")
    .option("checkpointLocation", "s3a://lake/checkpoints/gold_kpi_session/")
    .outputMode("append")
    .start()
)

spark.streams.awaitAnyTermination()
