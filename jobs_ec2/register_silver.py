import awswrangler as wr
try:
    wr.s3.store_parquet_metadata(
        path="s3://renewable-energy-data-lake/silver/cleaned_weather_data/",
        database="weather_silver",
        table="cleaned_weather_data",
        dataset=True,
        mode="append"
    )
    print("Table cleaned_weather_data successfully registered in Glue.")
except Exception as e:
    print("Error:", e)
