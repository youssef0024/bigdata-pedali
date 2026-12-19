import json
from common_spark import get_spark

spark = get_spark("Part2-RDD-Batch")
sc = spark.sparkContext

rdd_raw = sc.textFile("s3a://lake/bronze/history/trips_history.jsonl")
rdd_parsed = rdd_raw.map(json.loads)
rdd_ended = rdd_parsed.filter(lambda x: x.get("status") == "ENDED").cache()

print("=" * 60)
print("PARTIE 2 : TRAITEMENT BATCH RDD")

# 1. CA par ville
ca_city = (
    rdd_ended
    .map(lambda x: (x["city"], float(x["price_mad"] or 0.0)))
    .reduceByKey(lambda a, b: a + b)
)
print("\n1. Chiffre d'affaires total par ville (MAD) :")
for city, ca in sorted(ca_city.collect()):
    print(f"   - {city}: {ca:,.2f} MAD")

# 2. Duree moyenne par ville et type de vehicule (un seul passage)
dur_rdd = (
    rdd_ended
    .map(lambda x: ((x["city"], x["vehicle_type"]), (float(x["duration_s"] or 0.0), 1)))
    .reduceByKey(lambda a, b: (a[0] + b[0], a[1] + b[1]))
    .mapValues(lambda v: round(v[0] / v[1], 2))
)
print("\n2. Duree moyenne par ville et type de vehicule (s) :")
for (city, vtype), avg_d in sorted(dur_rdd.collect()):
    print(f"   - {city} | {vtype}: {avg_d} s")

# 3. Top 5 stations de depart
top5_stations = (
    rdd_ended
    .map(lambda x: (x["start_station"], 1))
    .reduceByKey(lambda a, b: a + b)
    .takeOrdered(5, key=lambda x: -x[1])
)
print("\n3. Top 5 stations de depart :")
for st, cnt in top5_stations:
    print(f"   - {st}: {cnt} trajets")

print("\n4. Lineage RDD (toDebugString) :")
print(ca_city.toDebugString().decode("utf-8"))
print("=" * 60)
spark.stop()
