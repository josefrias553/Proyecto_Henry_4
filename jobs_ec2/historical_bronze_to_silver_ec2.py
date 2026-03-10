"""
Job: Transformación Historical Bronze → Silver (EC2 Version)

Lee datos históricos desde la capa Bronze del Data Lake en S3,
aplana las estructuras anidadas, normaliza unidades (°C → K),
y escribe datos limpios en la capa Silver.

El schema de salida es idéntico al del pipeline de forecast
para permitir análisis combinados.

Origen:  s3://renewable-energy-data-lake/bronze/historical_json/
Destino: s3://renewable-energy-data-lake/silver/cleaned_weather_data/

Ejecución:
    spark-submit jobs_ec2/historical_bronze_to_silver_ec2.py
"""

import sys
import logging
from datetime import datetime

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    StructType, StructField, LongType, DoubleType, 
    StringType, IntegerType, TimestampType, ArrayType,
    MapType, BooleanType
)
from delta.tables import DeltaTable

# ─── Logging ────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger("historical_bronze_to_silver_ec2")


# ─── Rutas S3 ──────────────────────────────────────────────
S3_BUCKET = "renewable-energy-data-lake"
S3_BRONZE_HISTORICAL = f"s3a://{S3_BUCKET}/bronze/historical_json/"
S3_SILVER = f"s3a://{S3_BUCKET}/silver/cleaned_weather_data/"

# ─── Tablas Glue ───────────────────────────────────────────
GLUE_BRONZE_TABLE = "weather_bronze.historical_weather"
GLUE_SILVER_TABLE = "weather_silver.cleaned_weather_data"


# ─── Constante para conversión °C → Kelvin ─────────────────
CELSIUS_TO_KELVIN = 273.15


# ─── Schemas para parsear JSON strings de Bronze ───────────
MAIN_SCHEMA = StructType([
    StructField("temp", DoubleType()),
    StructField("temp_min", DoubleType()),
    StructField("temp_max", DoubleType()),
    StructField("feels_like", DoubleType()),
    StructField("pressure", IntegerType()),
    StructField("humidity", IntegerType()),
    StructField("dew_point", DoubleType()),
])
CLOUDS_SCHEMA = StructType([StructField("all", IntegerType())])
WIND_SCHEMA = StructType([
    StructField("speed", DoubleType()),
    StructField("deg", IntegerType()),
    StructField("gust", DoubleType()),
])
RAIN_SCHEMA = StructType([StructField("1h", DoubleType())])
SNOW_SCHEMA = StructType([StructField("1h", DoubleType())])
WEATHER_SCHEMA = ArrayType(StructType([
    StructField("id", IntegerType()),
    StructField("main", StringType()),
    StructField("description", StringType()),
    StructField("icon", StringType()),
]))


def create_spark() -> SparkSession:
    """
    Crea SparkSession con soporte S3A para ejecución en EC2.
    Usa IAM Role (Instance Profile) para autenticación — sin access keys.
    """
    spark = (
        SparkSession.builder
        .appName("HistoricalBronzeToSilver_EC2")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "com.amazonaws.auth.InstanceProfileCredentialsProvider")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.databricks.delta.retentionDurationCheck.enabled", "false")
        .config("spark.sql.parquet.datetimeRebaseModeInRead", "LEGACY")
        .config("spark.sql.parquet.int96RebaseModeInRead", "LEGACY")
        .config("spark.sql.parquet.enableVectorizedReader", "false")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.shuffle.partitions", "8")
        .enableHiveSupport()
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def process_historical_data():
    """
    Job principal: aplana datos históricos de Bronze a Silver.

    1. Lee Parquet desde Bronze (historical_json) en S3
    2. Parsea columnas JSON string → struct
    3. Aplana estructuras nested (main, wind, clouds, weather, rain, snow)
    4. Convierte temperaturas de °C a Kelvin (compatibilidad con forecast)
    5. Genera columnas temporales derivadas
    6. Agrega columna data_source = "historical"
    7. Escribe en Silver con schema compatible al forecast
    """
    start_time = datetime.now()
    log.info("=" * 60)
    log.info("INICIO — Historical Bronze → Silver [EC2]")
    log.info(f"Hora de inicio: {start_time}")
    log.info("=" * 60)

    spark = None
    try:
        # ── 1. Crear SparkSession ────────────────────────────────
        spark = create_spark()
        log.info(f"SparkSession creada — Spark v{spark.version}")

        # ── 2. Leer datos desde Bronze con Schema Explícito ───────────────
        log.info(f"Leyendo datos de Bronze: {S3_BRONZE_HISTORICAL}")
        # Schema explícito que coincide con lo escrito por upload_historical_weather_job.py
        # Nota: ingestion_timestamp se omite porque tiene TIMESTAMP(NANOS) incompatible
        #       city_name es columna de partición (Hive-style), Spark la agrega automáticamente
        raw_schema = StructType([
            StructField("dt", LongType(), True),
            StructField("dt_iso", StringType(), True),
            StructField("timezone", IntegerType(), True),
            StructField("main", StringType(), True),
            StructField("clouds", StringType(), True),
            StructField("weather", StringType(), True),
            StructField("wind", StringType(), True),
            StructField("lat", DoubleType(), True),
            StructField("lon", DoubleType(), True),
            StructField("rain", StringType(), True),
            StructField("snow", StringType(), True),
            StructField("uv_index", DoubleType(), True),
            StructField("source", StringType(), True),
        ])

        df_raw = (
            spark.read
            .schema(raw_schema)
            .option("basePath", S3_BRONZE_HISTORICAL)
            .parquet(S3_BRONZE_HISTORICAL)
        )

        input_count = df_raw.count()
        log.info(f"Registros leídos desde Bronze: {input_count:,}")

        if input_count == 0:
            log.error("No se encontraron datos en Bronze histórico. Abortando.")
            sys.exit(1)

        log.info("Schema de Bronze:")
        df_raw.printSchema()

        # Nota: La tabla Bronze ya fue registrada por upload_historical_weather_job.py

        # ── 3. Parsear columnas JSON string → struct ─────────────
        log.info("Parseando columnas JSON de Bronze...")

        df_parsed = (
            df_raw
            .withColumn("main_parsed", F.from_json(F.col("main"), MAIN_SCHEMA))
            .withColumn("clouds_parsed", F.from_json(F.col("clouds"), CLOUDS_SCHEMA))
            .withColumn("wind_parsed", F.from_json(F.col("wind"), WIND_SCHEMA))
            .withColumn("rain_parsed", F.from_json(F.col("rain"), RAIN_SCHEMA))
            .withColumn("snow_parsed", F.from_json(F.col("snow"), SNOW_SCHEMA))
            .withColumn("weather_parsed", F.from_json(F.col("weather"), WEATHER_SCHEMA))
        )

        # ── 4. Flatten de estructuras ────────────────────────────
        log.info("Aplicando flatten de estructuras...")

        df_flat = df_parsed.select(
            # Timestamp
            F.col("dt").cast("long").alias("dt_epoch"),
            F.from_unixtime(F.col("dt")).cast("timestamp").alias("timestamp_utc"),

            # Ubicación
            F.col("lat").cast(DoubleType()).alias("latitude"),
            F.col("lon").cast(DoubleType()).alias("longitude"),
            F.lit(None).cast("string").alias("timezone_name"),
            F.col("timezone").cast(IntegerType()).alias("timezone_offset"),

            # Main — convertir °C a Kelvin
            (F.col("main_parsed.temp").cast(DoubleType()) + F.lit(CELSIUS_TO_KELVIN)).alias("temperature"),
            (F.col("main_parsed.feels_like").cast(DoubleType()) + F.lit(CELSIUS_TO_KELVIN)).alias("feels_like"),
            F.col("main_parsed.pressure").cast(IntegerType()).alias("pressure"),
            F.col("main_parsed.humidity").cast(IntegerType()).alias("humidity"),
            (F.col("main_parsed.dew_point").cast(DoubleType()) + F.lit(CELSIUS_TO_KELVIN)).alias("dew_point"),

            # Nubes
            F.col("clouds_parsed.all").cast(IntegerType()).alias("clouds_coverage"),

            # Visibilidad (no disponible en históricos)
            F.lit(None).cast(IntegerType()).alias("visibility"),

            # Viento
            F.col("wind_parsed.speed").cast(DoubleType()).alias("wind_speed"),
            F.col("wind_parsed.deg").cast(IntegerType()).alias("wind_direction"),
            F.col("wind_parsed.gust").cast(DoubleType()).alias("wind_gust"),

            # UV Index
            F.col("uv_index").cast(DoubleType()).alias("uv_index"),

            # Probabilidad de precipitación (no disponible en históricos)
            F.lit(None).cast(DoubleType()).alias("precipitation_probability"),

            # Lluvia y nieve
            F.coalesce(F.col("rain_parsed.1h"), F.lit(0.0)).alias("rain_1h"),
            F.coalesce(F.col("snow_parsed.1h"), F.lit(0.0)).alias("snow_1h"),

            # Weather condition
            F.col("weather_parsed").getItem(0).getField("id").cast(IntegerType()).alias("weather_condition_id"),
            F.col("weather_parsed").getItem(0).getField("main").alias("weather_main"),
            F.col("weather_parsed").getItem(0).getField("description").alias("weather_description"),
            F.col("weather_parsed").getItem(0).getField("icon").alias("weather_icon"),

            # City name
            F.col("city_name"),
        )

        # ── 5. Agregar columnas temporales derivadas ─────────────
        log.info("Agregando columnas temporales derivadas...")

        df_enriched = df_flat.withColumns({
            "date":        F.to_date("timestamp_utc"),
            "hour":        F.hour("timestamp_utc"),
            "day_of_week": F.dayofweek("timestamp_utc"),
            "month":       F.month("timestamp_utc"),
            "year":        F.year("timestamp_utc"),
            "is_daytime":  F.when(
                F.col("weather_icon").rlike("d$"), True
            ).otherwise(False),
        })

        # ── 6. Agregar columna de fuente de datos ────────────────
        df_enriched = df_enriched.withColumn("data_source", F.lit("historical"))

        # ── 7. Limpieza ──────────────────────────────────────────
        df_clean = df_enriched.filter(F.col("timestamp_utc").isNotNull())

        total_records = df_clean.count()
        log.info(f"Total registros procesados: {total_records:,}")

        # Validación de integridad
        dropped = input_count - total_records
        if dropped > 0:
            log.warning(f"Se descartaron {dropped} registros con timestamp nulo.")

        log.info("Schema final:")
        df_clean.printSchema()
        df_clean.show(5, truncate=False)

        # Verificar rango de fechas
        df_clean.select(
            F.min("timestamp_utc").alias("min_date"),
            F.max("timestamp_utc").alias("max_date"),
        ).show(truncate=False)

        df_clean.groupBy("city_name").agg(
            F.count("*").alias("records"),
            F.min("date").alias("from_date"),
            F.max("date").alias("to_date"),
        ).show(truncate=False)

        # ── 8. Delta Lake MERGE (Upsert) Resolviendo Idempotencia ───
        log.info("Aplicando Delta Lake MERGE (Upsert)...")
        df_deduped = df_clean.dropDuplicates(["city_name", "dt_epoch"])

        if DeltaTable.isDeltaTable(spark, S3_SILVER):
            log.info(f"Tabla Delta detectada en {S3_SILVER}. Haciendo MERGE...")
            delta_target = DeltaTable.forPath(spark, S3_SILVER)
            
            (
                delta_target.alias("target")
                .merge(
                    df_deduped.alias("source"),
                    "target.city_name = source.city_name AND target.dt_epoch = source.dt_epoch"
                )
                .whenMatchedUpdateAll()
                .whenNotMatchedInsertAll()
                .execute()
            )
            log.info("MERGE completado exitosamente.")
        else:
            log.info("Carga inicial detectada. Guardando tabla Delta...")
            (
                df_deduped.repartition("city_name")
                .write
                .format("delta")
                .mode("overwrite")
                .partitionBy("city_name", "year", "month")
                .save(S3_SILVER)
            )

        # ── 9. Registrar Metadatos en AWS Glue ──
        try:
            spark.sql(f"CREATE SCHEMA IF NOT EXISTS weather_silver")
            spark.sql(f"""
                CREATE TABLE IF NOT EXISTS {GLUE_SILVER_TABLE}
                USING DELTA
                LOCATION '{S3_SILVER}'
            """)
            log.info(f"Tabla Delta registrada/verificada en AWS Glue: {GLUE_SILVER_TABLE}")
        except Exception as e:
            log.warning(f"Aviso de AWS Glue: {e}")

        # ── Resumen final ────────────────────────────────────────
        end_time = datetime.now()
        duration = end_time - start_time
        log.info("=" * 60)
        log.info("FIN — Historical Bronze → Silver completado exitosamente")
        log.info(f"    Registros procesados: {total_records:,}")
        log.info(f"    Ruta S3: {S3_SILVER}")
        log.info(f"    Tablas Glue: {GLUE_BRONZE_TABLE}, {GLUE_SILVER_TABLE}")
        log.info(f"    Duración: {duration}")
        log.info("=" * 60)

    except Exception as e:
        log.error(f"Error durante la ejecución del job: {e}", exc_info=True)
        sys.exit(1)

    finally:
        if spark:
            spark.stop()
            log.info("SparkSession cerrada.")


if __name__ == "__main__":
    process_historical_data()
