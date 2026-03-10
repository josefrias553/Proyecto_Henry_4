import awswrangler as wr
import sys

print("Registrando tabla Gold en Glue evitando borrado de particiones...")
try:
    wr.s3.store_parquet_metadata(
        path="s3://renewable-energy-data-lake/gold/analytics_energy_metrics/",
        database="weather_gold",
        table="analytics_energy_metrics",
        dataset=True,
        mode="append" # Modo append previene borrado de tabla/particiones previas
    )
    print("Tabla registrada con éxito!")
    
    tables = wr.catalog.tables(database="weather_gold")
    print("\nTablas en weather_gold:")
    print(tables[["Table", "Description"]].to_string())
except Exception as e:
    print(f"Error: {e}")
    sys.exit(1)
