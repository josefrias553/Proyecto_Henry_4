"""
Job 1 (Históricos): Ingestión de datos históricos a Bronze

Lee archivos JSON históricos locales (Patagonia y Riohacha),
agrega metadata de ingestión y los escribe como Parquet en la
capa Bronze del Data Lake.

Origen:  data/historicos/Patagonia_historico.json
         data/historicos/Riohacha_historico.json
Destino: s3://renewable-energy-data-lake/bronze/historical_json/

Uso:
    python jobs/upload_historical_weather_job.py
"""

import os
import sys

# ── Agregar raíz del proyecto al PYTHONPATH ──────────────────
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

import pyspark
import pyarrow as pa
import pyarrow.parquet as pq
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import (
    StructType, StructField, ArrayType,
    StringType, DoubleType, IntegerType, LongType,
)

import logging

logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)-8s | %(message)s")
log = logging.getLogger("upload_historical_weather_job")

S3_BASE_PATH = "s3a://renewable-energy-data-lake"


# ── Glue table ───────────────────────────────────────────────
GLUE_BRONZE_TABLE = "weather_bronze.historical_weather"


# ── Auto-configurar entorno Spark ────────────────────────────
os.environ.setdefault("SPARK_HOME", os.path.dirname(pyspark.__file__))
os.environ.setdefault("HADOOP_HOME", os.environ["SPARK_HOME"])
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable


# ── Schema de cada registro histórico ────────────────────────
WEATHER_ITEM = StructType([
    StructField("id", IntegerType()),
    StructField("main", StringType()),
    StructField("description", StringType()),
    StructField("icon", StringType()),
])

HISTORICAL_SCHEMA = StructType([
    StructField("dt", LongType()),
    StructField("dt_iso", StringType()),
    StructField("timezone", IntegerType()),
    StructField("main", StructType([
        StructField("temp", DoubleType()),
        StructField("temp_min", DoubleType()),
        StructField("temp_max", DoubleType()),
        StructField("feels_like", DoubleType()),
        StructField("pressure", IntegerType()),
        StructField("humidity", IntegerType()),
        StructField("dew_point", DoubleType()),
    ])),
    StructField("clouds", StructType([
        StructField("all", IntegerType()),
    ])),
    StructField("weather", ArrayType(WEATHER_ITEM)),
    StructField("wind", StructType([
        StructField("speed", DoubleType()),
        StructField("deg", IntegerType()),
        StructField("gust", DoubleType()),
    ])),
    StructField("city_name", StringType()),
    StructField("lat", DoubleType()),
    StructField("lon", DoubleType()),
    StructField("rain", StructType([
        StructField("1h", DoubleType()),
    ])),
    StructField("snow", StructType([
        StructField("1h", DoubleType()),
    ])),
    StructField("uv_index", DoubleType()),
])


def create_spark() -> SparkSession:
    """Crea SparkSession local con soporte S3A."""
    spark = (
        SparkSession.builder
        .appName("UploadHistoricalWeatherJob")
        .master("local[*]")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "com.amazonaws.auth.InstanceProfileCredentialsProvider")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def upload_historical_data():
    """
    Job principal: ingesta datos históricos locales a Bronze en S3.

    1. Lee JSON locales con schema tipado
    2. Agrega metadata de ingestión (source, ingestion_timestamp)
    3. Reparticiona por city_name
    4. Escribe Parquet en Bronze particionado por city_name
    """
    log.info("=" * 60)
    log.info("INICIO — Upload Historical Weather Job (Local → Bronze)")
    log.info("=" * 60)

    # ── 1. Crear SparkSession y S3 fs ────────────────────────
    spark = create_spark()
    log.info(f"SparkSession creada — Spark v{spark.version}")

    # ── 2. Definir archivos a procesar ───────────────────────
    project_root = os.path.join(os.path.dirname(__file__), "..")
    files = [
        os.path.join(project_root, "data", "historicos", "Patagonia_historico.json"),
        os.path.join(project_root, "data", "historicos", "Riohacha_historico.json"),
    ]

    dfs = []
    for filepath in files:
        abs_path = os.path.abspath(filepath)
        log.info(f"Leyendo: {abs_path}")

        if not os.path.exists(abs_path):
            log.error(f"Archivo no encontrado: {abs_path}")
            continue

        # Leer JSON con schema tipado (multiLine porque es un array)
        df = spark.read.schema(HISTORICAL_SCHEMA).option("multiLine", True).json(abs_path)
        record_count = df.count()
        log.info(f"    Registros leídos: {record_count:,}")
        dfs.append(df)

    if not dfs:
        log.error("No se encontraron archivos para procesar.")
        spark.stop()
        return

    # ── 3. Unir todos los DataFrames ─────────────────────────
    df_all = dfs[0]
    for df in dfs[1:]:
        df_all = df_all.unionByName(df, allowMissingColumns=True)

    # ── 4. Agregar metadata de ingestión ─────────────────────
    log.info("Agregando metadata de ingestión...")

    df_enriched = df_all.withColumns({
        "source":              F.lit("historical_json"),
        "ingestion_timestamp": F.current_timestamp(),
    })

    total = df_enriched.count()
    log.info(f"Total registros combinados: {total:,}")

    # Verificar ciudades
    df_enriched.groupBy("city_name").count().show()

    # ── 5. Reparticionar por ciudad ──────────────────────────
    log.info("Reparticionando por city_name...")
    df_repartitioned = df_enriched.repartition("city_name")

    # ── 6. Deduplicación ──────────────────────────────────────
    log.info("Aplicando deduplicación...")
    df_deduped = df_repartitioned.dropDuplicates(["city_name", "dt"])
    dedup_count = df_deduped.count()
    log.info(f"Registros después de deduplicación: {dedup_count:,}")

    # ── 7. Escribir en Bronze y registrar en Glue ────────────
    bronze_s3a = f"{S3_BASE_PATH}/bronze/historical_json/"
    log.info(f"Escribiendo en Bronze: {bronze_s3a}")
    log.info(f"Registrando tabla en Glue: {GLUE_BRONZE_TABLE}")

    # Serializar columnas struct/array a JSON para compatibilidad
    struct_cols = ["main", "clouds", "weather", "wind", "rain", "snow"]
    for col_name in struct_cols:
        if col_name in df_deduped.columns:
            df_deduped = df_deduped.withColumn(
                col_name, F.to_json(F.col(col_name))
            )

    (
        df_deduped
        .write
        .mode("overwrite")
        .format("parquet")
        .partitionBy("city_name")
        .save(bronze_s3a)
    )

    import awswrangler as wr
    s3_path = bronze_s3a.replace("s3a://", "s3://")
    try:
        wr.catalog.delete_table_if_exists(database="weather_bronze", table="historical_weather")
    except Exception:
        pass
    columns_types, partitions_types = wr.s3.store_parquet_metadata(
        path=s3_path,
        database="weather_bronze",
        table="historical_weather",
        dataset=True
    )

    log.info(f"Tabla registrada en Glue: {GLUE_BRONZE_TABLE}")

    log.info("=" * 60)
    log.info("FIN — Upload Historical Weather Job completado exitosamente")
    log.info(f"    Total registros: {total:,}")
    log.info(f"    Tabla Glue: {GLUE_BRONZE_TABLE}")
    log.info("=" * 60)

    spark.stop()


if __name__ == "__main__":
    upload_historical_data()
