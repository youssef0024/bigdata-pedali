from common_spark import get_spark

spark = get_spark("Part1-ClusterCheck")
sc = spark.sparkContext

print("=" * 60)
print("PARTIE 1 : VERIFICATION DU CLUSTER SPARK")
print("Spark Version :", spark.version)
print("Master        :", sc.master)
print("AppName       :", sc.appName)
print("Cores dispos  :", sc.defaultParallelism)
print("=" * 60)

spark.stop()
