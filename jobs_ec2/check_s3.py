import sys
# Try boto3 first (useful if executed in Airflow)
try:
    import boto3
    s3 = boto3.client("s3", region_name="us-east-1")
    resp = s3.list_objects_v2(Bucket="renewable-energy-data-lake", Prefix="bronze/")
    print("--- BOTO3 S3 CONTENTS ---")
    for obj in resp.get("Contents", []):
        print(obj["Key"])
except ImportError:
    pass

# Try with S3FS as fallback
try:
    import s3fs
    fs = s3fs.S3FileSystem()
    files = fs.glob("s3://renewable-energy-data-lake/bronze/**/*.parquet")
    print("--- S3FS PARQUET FILES ---")
    for f in files:
        print(f)
except ImportError:
    pass
