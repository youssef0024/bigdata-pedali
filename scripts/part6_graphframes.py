import os
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import networkx as nx
from pyspark.sql import SparkSession, functions as F
from graphframes import GraphFrame

def build_spark(app_name: str = "Part6-GraphFrames") -> SparkSession:
    endpoint = os.getenv("S3_ENDPOINT", "http://s3:8333")
    access_key = os.getenv("AWS_ACCESS_KEY_ID", "any")
    secret_key = os.getenv("AWS_SECRET_ACCESS_KEY", "any")

    spark = (
        SparkSession.builder
        .appName(app_name)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.hadoop.fs.s3a.endpoint", endpoint)
        .config("spark.hadoop.fs.s3a.access.key", access_key)
        .config("spark.hadoop.fs.s3a.secret.key", secret_key)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .getOrCreate()
    )
    spark.sparkContext.setCheckpointDir("/tmp/graphframes-checkpoints")
    return spark

spark = build_spark("Part6-GraphFrames")

df_stations = spark.read.json("s3a://lake/bronze/ref/stations.json")
df_trips = spark.read.parquet("s3a://lake/silver/trips_history/")

# Normalisation defensive des noms de colonnes si besoin
if "distance km" in df_trips.columns and "distance_km" not in df_trips.columns:
    df_trips = df_trips.withColumnRenamed("distance km", "distance_km")

# Periode : matin (6-10), soir (17-20), journee (sinon)
df_trips_period = (
    df_trips
    .withColumn("hour", F.hour(F.to_timestamp("event_time")))
    .withColumn(
        "period",
        F.when((F.col("hour") >= 6) & (F.col("hour") <= 10), "matin")
         .when((F.col("hour") >= 17) & (F.col("hour") <= 20), "soir")
         .otherwise("journee")
    )
)

vertices = (
    df_stations.select(
        F.col("station_id").alias("id"),
        "city", "zone_type", "capacity", "latitude", "longitude"
    )
    .dropna(subset=["id", "city"])
    .dropDuplicates(["id"])
    .cache()
)

# Boucles (depart == arrivee) traitees a part
loops_same = df_trips_period.filter(
    F.col("end_station").isNotNull() & (F.col("start_station") == F.col("end_station"))
)
print(f"Nombre de trajets en boucle (start == end) : {loops_same.count()}")

loops_summary = (
    loops_same
    .groupBy(F.col("start_station").alias("station_id"), "city", "period")
    .agg(
        F.count("*").alias("loop_count"),
        F.round(F.avg("duration_s"), 2).alias("avg_duration"),
        F.round(F.avg("distance_km"), 2).alias("avg_distance")
    )
)

edges_raw = (
    df_trips_period
    .filter(
        F.col("start_station").isNotNull()
        & F.col("end_station").isNotNull()
        & (F.col("start_station") != F.col("end_station"))
    )
    .groupBy(
        F.col("start_station").alias("src"),
        F.col("end_station").alias("dst"),
        "city",
        "period"
    )
    .agg(
        F.count("*").alias("trip_count"),
        F.round(F.avg("duration_s"), 2).alias("avg_duration"),
        F.round(F.avg("distance_km"), 2).alias("avg_distance")
    )
)

valid_ids = vertices.select("id")
edges = (
    edges_raw
    .join(valid_ids, edges_raw.src == valid_ids.id, "inner").drop("id")
    .join(valid_ids, edges_raw.dst == valid_ids.id, "inner").drop("id")
    .cache()
)

print("Controle sommets par ville :")
vertices.groupBy("city").count().orderBy("city").show(truncate=False)

print("Controle aretes par ville :")
edges.groupBy("city").count().orderBy("city").show(truncate=False)

edges_total = (
    edges.groupBy("src", "dst", "city")
    .agg(
        F.sum("trip_count").alias("trip_count"),
        F.round(F.avg("avg_duration"), 2).alias("avg_duration"),
        F.round(F.avg("avg_distance"), 2).alias("avg_distance")
    )
    .cache()
)

g = GraphFrame(vertices, edges_total)

print("1. Motifs Allers-Retours (a <-> b) :")
round_trips = (
    g.find("(a)-[e1]->(b); (b)-[e2]->(a)")
    .filter("a.id < b.id")
)
round_trips.select(
    F.col("a.id").alias("station_a"),
    F.col("b.id").alias("station_b"),
    F.col("a.city").alias("city"),
    F.col("e1.trip_count").alias("ab_trips"),
    F.col("e2.trip_count").alias("ba_trips")
).orderBy(F.desc("ab_trips")).show(10, truncate=False)

print("2. Motifs Boucles de 3 stations (a -> b -> c -> a) :")
loops_3 = (
    g.find("(a)-[e1]->(b); (b)-[e2]->(c); (c)-[e3]->(a)")
    .filter("a.id != b.id AND b.id != c.id AND a.id != c.id")
)
loops_3.select(
    F.col("a.id").alias("a"),
    F.col("b.id").alias("b"),
    F.col("c.id").alias("c"),
    F.col("a.city").alias("city")
).show(10, truncate=False)

print("3. Corridors tres frequentes :")
corridors = edges_total.orderBy(F.desc("trip_count"))
corridors.show(10, truncate=False)

# Degres ponderes & solde net par periode (sans crossJoin risqué sur NULL)
periods = edges.select("period").dropna().distinct()
in_deg = (
    edges.groupBy("dst", "period")
    .agg(F.sum("trip_count").alias("arrivals"))
    .withColumnRenamed("dst", "id")
)
out_deg = (
    edges.groupBy("src", "period")
    .agg(F.sum("trip_count").alias("departures"))
    .withColumnRenamed("src", "id")
)

balance = (
    vertices.crossJoin(periods)
    .join(in_deg, ["id", "period"], "left")
    .join(out_deg, ["id", "period"], "left")
    .fillna(0, subset=["arrivals", "departures"])
    .withColumn("net_balance", F.col("arrivals") - F.col("departures"))
    .withColumn(
        "ratio_cap",
        F.when(F.col("capacity") > 0, F.round(F.col("net_balance") / F.col("capacity"), 2)).otherwise(F.lit(0.0))
    )
    .withColumn(
        "rebalance_action",
        F.when(F.col("ratio_cap") <= -0.5, "REAPPROVISIONNER (Source qui se vide)")
         .when(F.col("ratio_cap") >= 0.5, "DELESTER (Puits qui sature)")
         .otherwise("EQUILIBRE")
    )
    .cache()
)

print("4. Stations en desequilibre (recommandations reequilibrage) :")
balance.filter(F.col("rebalance_action") != "EQUILIBRE").orderBy("ratio_cap").select(
    "id", "city", "zone_type", "period", "capacity", "arrivals", "departures",
    "net_balance", "ratio_cap", "rebalance_action"
).show(20, truncate=False)

# Exports Parquet Gold (partitionnes par ville et type de resultat)
balance.write.mode("overwrite").partitionBy("city").parquet("s3a://lake/gold/graph_analysis/result_type=balance/")
corridors.write.mode("overwrite").partitionBy("city").parquet("s3a://lake/gold/graph_analysis/result_type=corridors/")
loops_summary.write.mode("overwrite").partitionBy("city").parquet("s3a://lake/gold/graph_analysis/result_type=loops_same/")

# PageRank + Visualisation Casablanca (echelle normalisee)
pr = g.pageRank(resetProbability=0.15, maxIter=10)
pr_export = pr.vertices.select("id", "city", "zone_type", "capacity", "pagerank")
pr_export.write.mode("overwrite").partitionBy("city").parquet("s3a://lake/gold/graph_analysis/result_type=pagerank/")

cas_v = pr_export.filter(F.col("city") == "Casablanca").join(
    vertices.select("id", "latitude", "longitude"), on="id", how="left"
).toPandas()
cas_e = edges_total.filter((F.col("city") == "Casablanca") & (F.col("trip_count") >= 5)).toPandas()

G_nx = nx.DiGraph()
for _, row in cas_v.iterrows():
    if row["longitude"] is not None and row["latitude"] is not None:
        G_nx.add_node(row["id"], pos=(row["longitude"], row["latitude"]), pr=float(row["pagerank"] or 0.0))

for _, row in cas_e.iterrows():
    if row["src"] in G_nx and row["dst"] in G_nx:
        G_nx.add_edge(row["src"], row["dst"], weight=float(row["trip_count"] or 1.0))

os.makedirs("/home/jovyan/work/outputs", exist_ok=True)
plt.figure(figsize=(12, 9))
pos = nx.get_node_attributes(G_nx, "pos")

pr_vals = [G_nx.nodes[n]["pr"] for n in G_nx.nodes()]
max_pr = max(pr_vals) if pr_vals else 1.0
sizes = [80 + (v / max_pr) * 900 for v in pr_vals] if max_pr > 0 else [120 for _ in pr_vals]

w_vals = [G_nx.edges[e]["weight"] for e in G_nx.edges()]
max_w = max(w_vals) if w_vals else 1.0
widths = [0.6 + (w / max_w) * 4.5 for w in w_vals] if max_w > 0 else [1.0 for _ in w_vals]

nx.draw_networkx_nodes(G_nx, pos, node_size=sizes, node_color="#1f77b4", alpha=0.82)
nx.draw_networkx_edges(G_nx, pos, width=widths, edge_color="#666666", alpha=0.55, arrows=True, arrowsize=10)
plt.title("Reseau Pedali - Casablanca (Taille = PageRank, Epaisseur = Trajets)")
plt.xlabel("Longitude")
plt.ylabel("Latitude")
plt.tight_layout()
plt.savefig("/home/jovyan/work/outputs/reseau_casablanca.png", dpi=150)
print("Visualisation sauvegardee dans /home/jovyan/work/outputs/reseau_casablanca.png")

spark.stop()