"""
Job 3: Feature Engineering para Energía Renovable — Silver → Gold

Lee datos limpios de la capa Silver y genera métricas analíticas
para evaluación de potencial energético renovable (solar y eólico).

Utiliza s3fs/pyarrow para I/O con S3 y PySpark para transformaciones.

Origen:  s3://renewable-energy-data-lake/silver/cleaned_weather_data/
Destino: s3://renewable-energy-data-lake/gold/analytics_energy_metrics/

Métricas generadas:
    - solar_potential_index:     Índice de potencial solar
    - wind_power_estimation:     Estimación de potencia eólica (W/m²)
    - temperature_category:      Clasificación de temperatura
    - cloud_impact_factor:       Factor de impacto de nubosidad
    - renewable_potential_score: Puntaje compuesto de potencial renovable

Uso:
    python jobs/energy_feature_engineering_job.py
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

from src.config.settings import settings
from src.utils.logger import get_logger


log = get_logger("energy_feature_engineering_job")


# ── Glue table ───────────────────────────────────────────────
GLUE_GOLD_TABLE = "weather_gold.analytics_energy_metrics"


# ── Auto-configurar entorno Spark ────────────────────────────
os.environ.setdefault("SPARK_HOME", os.path.dirname(pyspark.__file__))
os.environ.setdefault("HADOOP_HOME", os.environ["SPARK_HOME"])
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable


# ─── Constantes físicas ─────────────────────────────────────
AIR_DENSITY = 1.225           # kg/m³ (densidad del aire al nivel del mar)
SWEPT_AREA = 1.0              # m² (área de referencia unitaria)
BETZ_LIMIT = 0.593            # Límite de Betz (eficiencia máxima teórica)
SOLAR_CONSTANT = 1361.0       # W/m² (constante solar)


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
        .appName("EnergyFeatureEngineeringJob")
        .master("local[*]")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.access.key", settings.aws_access_key_id)
        .config("spark.hadoop.fs.s3a.secret.key", settings.aws_secret_access_key)
        .config("spark.hadoop.fs.s3a.endpoint",
                f"s3.{settings.aws_default_region}.amazonaws.com")
        .config("spark.hadoop.hive.metastore.client.factory.class",
                "com.amazonaws.glue.catalog.metastore.AWSGlueDataCatalogHiveClientFactory")
        .config("spark.sql.adaptive.enabled", "true")
        .enableHiveSupport()
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def calculate_energy_features():
    """
    Job principal: genera features de ingeniería para análisis energético.

    Métricas:
    ─────────────────────────────────────────────────────────
    solar_potential_index:
        Basado en UV index, cobertura de nubes y si es de día.
        Formula: uv_index * (1 - clouds/100) * is_daytime

    wind_power_estimation:
        Potencia eólica teórica por m² de rotor.
        Formula: 0.5 * ρ * A * v³ * Cp  (ley de Betz simplificada)

    temperature_category:
        Clasificación categórica:
        extreme_cold (<0°C), cold (0-10), mild (10-20),
        warm (20-30), hot (30-40), extreme_hot (>40)

    cloud_impact_factor:
        Factor que mide la reducción por nubosidad: 1 - (clouds/100)
        1.0 = cielo despejado, 0.0 = totalmente cubierto

    renewable_potential_score:
        Puntaje compuesto: 0.6 * solar_norm + 0.4 * wind_norm
    """
    log.info("=" * 60)
    log.info("INICIO — Energy Feature Engineering Job (Silver → Gold)")
    log.info("=" * 60)

    # ── 1. Crear SparkSession y S3 fs ────────────────────────
    spark = create_spark()
    fs = get_s3_filesystem()
    log.info(f"SparkSession creada — Spark v{spark.version}")

    # ── 2. Leer datos desde Silver vía s3fs ──────────────────
    silver_path = f"{settings.s3_bucket}/silver/cleaned_weather_data/"
    log.info(f"Leyendo datos de Silver: s3://{silver_path}")

    table = pq.ParquetDataset(silver_path, filesystem=fs).read()
    pdf = table.to_pandas()
    log.info(f"Registros leídos: {len(pdf):,}")

    df_silver = spark.createDataFrame(pdf)
    total_input = df_silver.count()
    log.info(f"Total registros de entrada (Spark): {total_input:,}")

    # ── 3. Calcular Solar Potential Index ─────────────────────
    log.info("Calculando solar_potential_index...")

    df_features = df_silver.withColumn(
        "cloud_impact_factor",
        F.round(1.0 - (F.col("clouds_coverage") / 100.0), 4)
    ).withColumn(
        "solar_potential_index",
        F.round(
            F.when(
                F.col("is_daytime"),
                F.col("uv_index") * (1.0 - F.col("clouds_coverage") / 100.0)
            ).otherwise(0.0),
            4
        )
    )

    # ── 4. Calcular Wind Power Estimation ─────────────────────
    #    P = 0.5 * ρ * A * v³ * Cp
    log.info("Calculando wind_power_estimation (W/m²)...")

    df_features = df_features.withColumn(
        "wind_power_estimation",
        F.round(
            F.lit(0.5)
            * F.lit(AIR_DENSITY)
            * F.lit(SWEPT_AREA)
            * F.pow(F.col("wind_speed"), 3)
            * F.lit(BETZ_LIMIT),
            4
        )
    )

    # ── 5. Clasificar Temperatura ─────────────────────────────
    log.info("Calculando temperature_category...")

    df_features = df_features.withColumn(
        "temperature_category",
        F.when(F.col("temperature") < 0, "extreme_cold")
         .when(F.col("temperature") < 10, "cold")
         .when(F.col("temperature") < 20, "mild")
         .when(F.col("temperature") < 30, "warm")
         .when(F.col("temperature") < 40, "hot")
         .otherwise("extreme_hot")
    )

    # ── 6. Estimación de radiación solar relativa ─────────────
    log.info("Calculando solar_radiation_estimate (W/m²)...")

    df_features = df_features.withColumn(
        "solar_radiation_estimate",
        F.round(
            F.when(
                F.col("is_daytime"),
                F.lit(SOLAR_CONSTANT)
                * (F.col("uv_index") / 12.0)
                * F.col("cloud_impact_factor")
            ).otherwise(0.0),
            2
        )
    )

    # ── 7. Factor de confort térmico para operaciones ────────
    log.info("Calculando thermal_comfort_factor...")

    df_features = df_features.withColumn(
        "thermal_comfort_factor",
        F.round(
            F.when(
                (F.col("temperature") >= 15) & (F.col("temperature") <= 35),
                1.0 - F.abs(F.col("temperature") - 25.0) / 25.0
            ).otherwise(
                F.greatest(
                    F.lit(0.0),
                    1.0 - F.abs(F.col("temperature") - 25.0) / 50.0
                )
            ),
            4
        )
    )

    # ── 8. Renewable Potential Score (compuesto) ──────────────
    log.info("Calculando renewable_potential_score...")

    df_features = df_features.withColumn(
        "solar_norm",
        F.least(F.col("solar_potential_index") / 12.0, F.lit(1.0))
    ).withColumn(
        "wind_norm",
        F.least(F.col("wind_speed") / 12.0, F.lit(1.0))
    ).withColumn(
        "renewable_potential_score",
        F.round(
            F.lit(0.6) * F.col("solar_norm")
            + F.lit(0.4) * F.col("wind_norm"),
            4
        )
    ).drop("solar_norm", "wind_norm")

    # ── 9. Flags adicionales para análisis ────────────────────
    log.info("Agregando flags analíticos...")

    df_features = df_features.withColumns({
        "is_rainy":          F.when(F.col("rain_1h") > 0, True).otherwise(False),
        "is_high_wind":      F.when(F.col("wind_speed") > 10, True).otherwise(False),
        "is_clear_sky":      F.when(F.col("clouds_coverage") < 20, True).otherwise(False),
        "humidity_category": F.when(F.col("humidity") < 30, "low")
                              .when(F.col("humidity") < 60, "moderate")
                              .when(F.col("humidity") < 80, "high")
                              .otherwise("very_high"),
    })

    total_output = df_features.count()
    log.info(f"Total registros procesados: {total_output:,}")
    log.info("Schema final del dataset Gold:")
    df_features.printSchema()

    # ── 10. Resumen estadístico ──────────────────────────────
    log.info("─── Resumen estadístico por ciudad ───")
    df_features.groupBy("city_name").agg(
        F.round(F.avg("solar_potential_index"), 2).alias("avg_solar_potential"),
        F.round(F.avg("wind_power_estimation"), 2).alias("avg_wind_power_w_m2"),
        F.round(F.avg("temperature"), 2).alias("avg_temperature"),
        F.round(F.avg("renewable_potential_score"), 4).alias("avg_renewable_score"),
        F.count("*").alias("total_records"),
    ).show(truncate=False)

    # ── 10. Deduplicación incremental ─────────────────────────
    log.info("Aplicando deduplicación incremental...")
    df_deduped = df_features.dropDuplicates(["city_name", "dt_epoch"])

    try:
        df_existing = spark.table(GLUE_GOLD_TABLE).select("city_name", "dt_epoch")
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
        # ── 11. Escribir en Gold y registrar en Glue ─────────────
        gold_s3a = f"{settings.s3_base_path}/gold/analytics_energy_metrics/"
        log.info(f"Escribiendo datos en Gold: {gold_s3a}")
        log.info(f"Registrando tabla en Glue: {GLUE_GOLD_TABLE}")

        (
            df_new
            .write
            .mode("append")
            .format("parquet")
            .partitionBy("city_name", "year", "month")
            .option("path", gold_s3a)
            .saveAsTable(GLUE_GOLD_TABLE)
        )

        log.info(f"Tabla registrada en Glue: {GLUE_GOLD_TABLE}")

    log.info("=" * 60)
    log.info("FIN — Energy Feature Engineering Job completado exitosamente")
    log.info(f"    Registros procesados: {total_output:,}")
    log.info(f"    Tabla Glue: {GLUE_GOLD_TABLE}")
    log.info("=" * 60)

    spark.stop()


if __name__ == "__main__":
    calculate_energy_features()
