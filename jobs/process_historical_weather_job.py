"""
Job 2 (Históricos): Transformación Bronze → Silver

Lee datos históricos desde la capa Bronze del Data Lake,
aplana las estructuras anidadas, normaliza unidades (°C → K),
y escribe datos limpios en la capa Silver.

El schema de salida es idéntico al del pipeline de forecast
para permitir análisis combinados.

Origen:  s3://renewable-energy-data-lake/bronze/historical_json/
Destino: s3://renewable-energy-data-lake/silver/cleaned_weather_data/

Uso:
    python jobs/process_historical_weather_job.py
"""

import os
import sys

# ── Agregar raíz del proyecto al PYTHONPATH ──────────────────
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

import pyspark
import pyarrow as pa
import pyarrow.parquet as pq
import s3fs
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    StructType, StructField, ArrayType,
    StringType, DoubleType, IntegerType,
)

from src.config.settings import settings
from src.utils.logger import get_logger


log = get_logger("process_historical_weather_job")


# ── Glue table ───────────────────────────────────────────────
GLUE_SILVER_TABLE = "weather_silver.cleaned_weather_data"


# ── Auto-configurar entorno Spark ────────────────────────────
os.environ.setdefault("SPARK_HOME", os.path.dirname(pyspark.__file__))
os.environ.setdefault("HADOOP_HOME", os.environ["SPARK_HOME"])
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

# Constante para conversión °C → Kelvin
CELSIUS_TO_KELVIN = 273.15

# ── Schemas para parsear JSON strings de Bronze ──────────────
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


def get_s3_filesystem() -> s3fs.S3FileSystem:
    """Crea un filesystem S3 autenticado."""
    return s3fs.S3FileSystem(
        key=settings.aws_access_key_id,
        secret=settings.aws_secret_access_key,
        client_kwargs={"region_name": settings.aws_default_region},
    )


def create_spark() -> SparkSession:
    """Crea SparkSession local con soporte S3A y AWS Glue Catalog."""
    spark = (
        SparkSession.builder
        .appName("ProcessHistoricalWeatherJob")
        .master("local[*]")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.access.key", settings.aws_access_key_id)
        .config("spark.hadoop.fs.s3a.secret.key", settings.aws_secret_access_key)
        .config("spark.hadoop.fs.s3a.endpoint",
                f"s3.{settings.aws_default_region}.amazonaws.com")
        .config("spark.hadoop.hive.metastore.client.factory.class",
                "com.amazonaws.glue.catalog.metastore.AWSGlueDataCatalogHiveClientFactory")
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

    1. Lee Parquet desde Bronze (historical_json)
    2. Parsea columnas JSON string → struct
    3. Aplana estructuras nested (main, wind, clouds, weather, rain, snow)
    4. Convierte temperaturas de °C a Kelvin (compatibilidad con forecast)
    5. Genera columnas temporales derivadas
    6. Agrega columna data_source = "historical"
    7. Escribe en Silver con schema compatible al forecast
    """
    log.info("=" * 60)
    log.info("INICIO — Process Historical Weather Job (Bronze → Silver)")
    log.info("=" * 60)

    # ── 1. Crear SparkSession y S3 fs ────────────────────────
    spark = create_spark()
    fs = get_s3_filesystem()
    log.info(f"SparkSession creada — Spark v{spark.version}")

    # ── 2. Leer datos desde Bronze ───────────────────────────
    bronze_path = f"{settings.s3_bucket}/bronze/historical_json/"
    log.info(f"Leyendo datos de Bronze: s3://{bronze_path}")

    table = pq.ParquetDataset(bronze_path, filesystem=fs).read()
    pdf = table.to_pandas()
    log.info(f"Registros leídos desde Bronze: {len(pdf):,}")

    df_raw = spark.createDataFrame(pdf)
    log.info("Schema de Bronze:")
    df_raw.printSchema()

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

    # ── 4. Flatten de estructuras ─────────────────────────────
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

    # ── 4. Agregar columnas temporales derivadas ─────────────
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

    # ── 5. Agregar columna de fuente de datos ────────────────
    df_enriched = df_enriched.withColumn("data_source", F.lit("historical"))

    # ── 6. Limpieza ──────────────────────────────────────────
    df_clean = df_enriched.filter(F.col("timestamp_utc").isNotNull())

    total_records = df_clean.count()
    log.info(f"Total registros procesados: {total_records:,}")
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

    # ── 7. Deduplicación incremental ─────────────────────────
    log.info("Aplicando deduplicación incremental...")
    df_deduped = df_clean.dropDuplicates(["city_name", "dt_epoch"])

    try:
        df_existing = spark.table(GLUE_SILVER_TABLE).select("city_name", "dt_epoch")
        df_new = df_deduped.join(df_existing, ["city_name", "dt_epoch"], "left_anti")
        new_count = df_new.count()
        log.info(f"Registros nuevos (después de deduplicación): {new_count:,}")
    except Exception:
        df_new = df_deduped
        new_count = df_new.count()
        log.info(f"Tabla no existe en Glue — carga inicial ({new_count:,} registros)")

    if new_count == 0:
        log.info("No hay registros nuevos para insertar. Finalizando.")
    else:
        # ── 8. Escribir en Silver y registrar en Glue ───────────
        silver_s3a = f"{settings.s3_base_path}/silver/cleaned_weather_data/"
        log.info(f"Escribiendo en Silver: {silver_s3a}")
        log.info(f"Registrando tabla en Glue: {GLUE_SILVER_TABLE}")

        (
            df_new
            .repartition("city_name")
            .write
            .mode("append")
            .format("parquet")
            .partitionBy("city_name", "year", "month")
            .option("path", silver_s3a)
            .saveAsTable(GLUE_SILVER_TABLE)
        )

        log.info(f"Tabla registrada en Glue: {GLUE_SILVER_TABLE}")

    log.info("=" * 60)
    log.info("FIN — Process Historical Weather Job completado exitosamente")
    log.info(f"    Registros procesados: {total_records:,}")
    log.info(f"    Tabla Glue: {GLUE_SILVER_TABLE}")
    log.info("=" * 60)

    spark.stop()


if __name__ == "__main__":
    process_historical_data()
