"""
Job: Flatten Weather Data — Bronze → Silver (EC2 Version)

Lee datos parquet generados por Airbyte desde la capa Bronze en S3,
parsea las columnas JSON serializadas de la API OpenWeather One Call,
explota el array 'hourly' a registros individuales, y escribe datos
limpios en la capa Silver del Data Lake.

Estructura Bronze (Airbyte → One Call API 3.0):
    Cada fila = 1 ciudad con columnas string: hourly, current, daily, etc.
    El campo 'hourly' contiene un JSON array de 48 pronósticos horarios.

Origen:  s3://renewable-energy-data-lake/bronze/openweather_api/weather_bronze/
Destino: s3://renewable-energy-data-lake/silver/cleaned_weather_data/

Ejecución:
    spark-submit jobs_ec2/bronze_to_silver_ec2.py
"""

import sys
import logging
from datetime import datetime

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    StructType, StructField, ArrayType,
    StringType, DoubleType, IntegerType, LongType,
)
from delta.tables import DeltaTable

# ─── Logging ────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger("bronze_to_silver_ec2")


# ─── Rutas S3 ──────────────────────────────────────────────
S3_BUCKET = "renewable-energy-data-lake"
S3_BRONZE_WEATHER = f"s3a://{S3_BUCKET}/bronze/openweather_api/weather_bronze/"
S3_SILVER = f"s3a://{S3_BUCKET}/silver/cleaned_weather_data/"

# ─── Tablas Glue ───────────────────────────────────────────
GLUE_SILVER_TABLE = "weather_silver.cleaned_weather_data"


# ─── Schema del array hourly de OpenWeather One Call API ────
WEATHER_ITEM_SCHEMA = StructType([
    StructField("id", IntegerType()),
    StructField("main", StringType()),
    StructField("description", StringType()),
    StructField("icon", StringType()),
])

HOURLY_SCHEMA = ArrayType(StructType([
    StructField("dt", LongType()),
    StructField("temp", DoubleType()),
    StructField("feels_like", DoubleType()),
    StructField("pressure", IntegerType()),
    StructField("humidity", IntegerType()),
    StructField("dew_point", DoubleType()),
    StructField("uvi", DoubleType()),
    StructField("clouds", IntegerType()),
    StructField("visibility", IntegerType()),
    StructField("wind_speed", DoubleType()),
    StructField("wind_deg", IntegerType()),
    StructField("wind_gust", DoubleType()),
    StructField("weather", ArrayType(WEATHER_ITEM_SCHEMA)),
    StructField("pop", DoubleType()),
    StructField("rain", StructType([StructField("1h", DoubleType())])),
    StructField("snow", StructType([StructField("1h", DoubleType())])),
]))


def create_spark() -> SparkSession:
    """
    Crea SparkSession con soporte S3A para ejecución en EC2.
    Usa IAM Role (Instance Profile) para autenticación — sin access keys.
    """
    spark = (
        SparkSession.builder
        .appName("BronzeToSilver_EC2")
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
        .enableHiveSupport()
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def flatten_weather_data():
    """
    Job principal: aplana datos meteorológicos de Bronze a Silver.

    Pasos:
    1. Lee parquet desde Bronze en S3 (2 filas: 1 por ciudad)
    2. Parsea la columna 'hourly' (JSON string → array de structs)
    3. Explota el array a registros individuales (48 por ciudad)
    4. Aplana los campos nested (weather[0])
    5. Agrega columnas temporales derivadas
    6. Escribe en Silver como Parquet particionado
    """
    start_time = datetime.now()
    log.info("=" * 60)
    log.info("INICIO — Bronze → Silver (Flatten Weather Data) [EC2]")
    log.info(f"Hora de inicio: {start_time}")
    log.info("=" * 60)

    spark = None
    try:
        # ── 1. Crear SparkSession ────────────────────────────────
        spark = create_spark()
        log.info(f"SparkSession creada — Spark v{spark.version}")

        # ── 2. Leer datos desde Bronze ───────────────────────────
        log.info(f"Leyendo datos de Bronze: {S3_BRONZE_WEATHER}")
        df_raw = spark.read.option("recursiveFileLookup", "true").parquet(S3_BRONZE_WEATHER)

        input_count = df_raw.count()
        log.info(f"Filas en Bronze (ciudades): {input_count:,}")
        log.info(f"Columnas: {df_raw.columns}")

        if input_count == 0:
            log.error("No se encontraron datos en Bronze. Abortando.")
            sys.exit(1)

        log.info("Schema original:")
        df_raw.printSchema()

        # ── 3. Parsear JSON del campo 'hourly' ──────────────────
        log.info("Parseando columna 'hourly' (JSON string → array de structs)...")

        df_parsed = df_raw.withColumn(
            "hourly_parsed",
            F.from_json(F.col("hourly"), HOURLY_SCHEMA)
        )

        # ── 4. Explotar array hourly a registros individuales ────
        log.info("Explotando array 'hourly' a registros individuales...")

        df_exploded = (
            df_parsed
            .select(
                F.col("lat").cast(DoubleType()).alias("latitude"),
                F.col("lon").cast(DoubleType()).alias("longitude"),
                F.col("timezone").alias("timezone_name"),
                F.col("timezone_offset").cast(IntegerType()).alias("timezone_offset"),
                F.explode("hourly_parsed").alias("h"),
            )
        )

        total_exploded = df_exploded.count()
        log.info(f"Registros después de explode: {total_exploded:,}")

        # ── 5. Flatten de cada registro horario ──────────────────
        log.info("Aplicando flatten de estructuras...")

        df_flat = df_exploded.select(
            # Timestamp
            F.col("h.dt").alias("dt_epoch"),
            F.from_unixtime(F.col("h.dt")).cast("timestamp").alias("timestamp_utc"),

            # Ubicación
            F.col("latitude"),
            F.col("longitude"),
            F.col("timezone_name"),
            F.col("timezone_offset"),

            # Datos meteorológicos principales
            F.col("h.temp").alias("temperature"),
            F.col("h.feels_like").alias("feels_like"),
            F.col("h.pressure").alias("pressure"),
            F.col("h.humidity").alias("humidity"),
            F.col("h.dew_point").alias("dew_point"),

            # Nubes y visibilidad
            F.col("h.clouds").alias("clouds_coverage"),
            F.col("h.visibility").alias("visibility"),

            # Viento
            F.col("h.wind_speed").alias("wind_speed"),
            F.col("h.wind_deg").alias("wind_direction"),
            F.col("h.wind_gust").alias("wind_gust"),

            # Índice UV
            F.col("h.uvi").alias("uv_index"),

            # Probabilidad de precipitación
            F.col("h.pop").alias("precipitation_probability"),

            # Lluvia y nieve
            F.coalesce(F.col("h.rain.1h"), F.lit(0.0)).alias("rain_1h"),
            F.coalesce(F.col("h.snow.1h"), F.lit(0.0)).alias("snow_1h"),

            # Condición climática (weather[0])
            F.col("h.weather").getItem(0).getField("id").alias("weather_condition_id"),
            F.col("h.weather").getItem(0).getField("main").alias("weather_main"),
            F.col("h.weather").getItem(0).getField("description").alias("weather_description"),
            F.col("h.weather").getItem(0).getField("icon").alias("weather_icon"),
        )

        # ── 6. Derivar nombre de ciudad desde coordenadas ────────
        log.info("Derivando city_name desde coordenadas...")

        df_flat = df_flat.withColumn(
            "city_name",
            F.when(F.col("latitude") < 0, "Patagonia")
             .when(F.col("latitude") > 10, "Riohacha")
             .otherwise("Unknown")
        )

        # ── 7. Agregar columnas temporales derivadas ─────────────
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

        # ── 8. Limpieza final ───────────────────────────────────
        log.info("Eliminando registros con timestamp nulo...")
        df_clean = df_enriched.filter(F.col("timestamp_utc").isNotNull())

        total_records = df_clean.count()
        log.info(f"Total registros procesados: {total_records:,}")

        # Validación de datos
        if total_records == 0:
            log.error("Cero registros después de limpieza. Abortando.")
            sys.exit(1)

        log.info(f"Validación: {input_count} ciudades → {total_records} registros horarios")
        log.info("Schema final:")
        df_clean.printSchema()
        df_clean.show(5, truncate=False)

        # ── 9. Delta Lake MERGE (Upsert) Resolviendo Idempotencia ───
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
                df_deduped.write
                .format("delta")
                .mode("overwrite")
                .partitionBy("city_name", "year", "month")
                .save(S3_SILVER)
            )

        # ── 10. Registrar Metadatos en AWS Glue ──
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
        log.info("FIN — Bronze → Silver completado exitosamente")
        log.info(f"    Registros procesados: {total_records:,}")
        log.info(f"    Ruta S3: {S3_SILVER}")
        log.info(f"    Tabla Glue: {GLUE_SILVER_TABLE}")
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
    flatten_weather_data()
