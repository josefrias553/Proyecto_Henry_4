import boto3
try:
    glue = boto3.client("glue", region_name="us-east-1")
    for db in ["weather_bronze", "weather_silver", "weather_gold"]:
        print(f"Tables in {db}:")
        try:
            tables = glue.get_tables(DatabaseName=db).get("TableList", [])
            if not tables:
                print("  (Empty)")
            for t in tables:
                print("  -", t["Name"])
        except Exception as e:
            print("  Error:", e)
except Exception as e:
    print("Fatal Error:", e)
