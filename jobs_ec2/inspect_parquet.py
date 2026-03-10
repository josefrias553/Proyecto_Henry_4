import pyarrow.parquet as pq
import boto3
import io

s3 = boto3.client("s3", region_name="us-east-1")
key = "bronze/historical_json/city_name=Patagonia/part-00000-5b5e973e-8a34-48d4-9131-1a42116b6c01.c000.snappy.parquet"
data = s3.get_object(Bucket="renewable-energy-data-lake", Key=key)
buf = io.BytesIO(data["Body"].read())
pf = pq.ParquetFile(buf)
print("Arrow Schema:")
print(pf.schema_arrow)
print(f"\nNum rows: {pf.metadata.num_rows}")
print(f"\nNum columns: {pf.metadata.num_columns}")

# Print first 3 rows
table = pf.read()
df = table.to_pandas()
print(f"\nColumns: {list(df.columns)}")
print(f"\nDtypes:\n{df.dtypes}")
print(f"\nFirst 2 rows:")
print(df.head(2).to_string())
