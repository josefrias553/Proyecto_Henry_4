import boto3
try:
    glue = boto3.client("glue", region_name="us-east-1")
    dbs = glue.get_databases()
    print("Databases in Glue (us-east-1):")
    for db in dbs.get("DatabaseList", []):
        print("-", db["Name"])
except Exception as e:
    print("Error:", e)
