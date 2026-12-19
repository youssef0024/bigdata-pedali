import boto3
from common_spark import get_spark

print("=" * 60)
print("CONTENU DU BUCKET S3 (BRONZE / SILVER / GOLD)")
s3 = boto3.client("s3", endpoint_url="http://s3:8333", aws_access_key_id="any", aws_secret_access_key="any")
resp = s3.list_objects_v2(Bucket="lake")
for obj in resp.get("Contents", [])[:40]:
    print(f" - {obj['Key']} ({obj['Size']} bytes)")

spark = get_spark("Part5-DeltaHistory", with_delta=True)
print("\n" + "=" * 60)
print("DESCRIBE HISTORY SUR LA TABLE DELTA GOLD (kpi_city_10min) :")
spark.sql("DESCRIBE HISTORY delta.`s3a://lake/gold/kpi_city_10min/`").show(truncate=False)

print("APERCU DES DONNEES GOLD DELTA :")
spark.read.format("delta").load("s3a://lake/gold/kpi_city_10min/").show(10, truncate=False)
spark.stop()
