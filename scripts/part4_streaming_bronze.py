from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType
from common_spark import get_spark

spark = get_spark("Part4-Streaming-Bronze")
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

raw_stream = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "kafka:9092")
    .option("subscribe", "trips")
    .option("startingOffsets", "latest")
    .option("failOnDataLoss", "false")
    .load()
)

parsed_stream = (
    raw_stream
    .selectExpr("CAST(value AS STRING) as json_str")
    .select(F.from_json("json_str", trip_schema).alias("data"))
    .select("data.*")
    .withColumn("event_ts", F.to_timestamp("event_time"))
)

# 1. Sink Bronze JSON (nouveau checkpoint pour éviter les offsets obsolètes)
q_bronze = (
    raw_stream.selectExpr("CAST(value AS STRING) as value")
    .writeStream
    .format("json")
    .option("path", "s3a://lake/bronze/trips_raw/")
    .option("checkpointLocation", "s3a://lake/checkpoints/bronze_trips_v2/")
    .outputMode("append")
    .start()
)

# 2. Aggregation avec watermark 10 min en console
agg_stream = (
    parsed_stream
    .withWatermark("event_ts", "10 minutes")
    .groupBy(F.window("event_ts", "10 minutes"), "city", "status")
    .count()
)

q_console = (
    agg_stream.writeStream
    .format("console")
    .outputMode("complete")
    .option("truncate", "false")
    .start()
)

spark.streams.awaitAnyTermination()