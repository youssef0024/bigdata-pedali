import os
import subprocess
import time
import boto3
from botocore.exceptions import ClientError

work_dir = "/home/jovyan/work"
os.makedirs(f"{work_dir}/data", exist_ok=True)
os.makedirs(f"{work_dir}/outputs", exist_ok=True)

if not os.path.exists(f"{work_dir}/data/stations.json"):
    subprocess.run(["python", f"{work_dir}/data/generate_stations.py"], check=True)

if not os.path.exists(f"{work_dir}/data/trips_history.jsonl"):
    subprocess.run(["python", f"{work_dir}/producer/producer.py", "--mode", "file", "--n", "50000"], check=True)

s3 = boto3.client(
    "s3",
    endpoint_url="http://s3:8333",
    aws_access_key_id="any",
    aws_secret_access_key="any",
)

for _ in range(15):
    try:
        s3.create_bucket(Bucket="lake")
        break
    except ClientError as e:
        if e.response["Error"]["Code"] in ("BucketAlreadyOwnedByYou", "BucketAlreadyExists"):
            break
        time.sleep(2)
    except Exception:
        time.sleep(2)

s3.upload_file(f"{work_dir}/data/stations.json", "lake", "bronze/ref/stations.json")
s3.upload_file(f"{work_dir}/data/trips_history.jsonl", "lake", "bronze/history/trips_history.jsonl")
print("Bootstrap S3 & Data complete: lake/bronze/ref/stations.json & lake/bronze/history/trips_history.jsonl")
