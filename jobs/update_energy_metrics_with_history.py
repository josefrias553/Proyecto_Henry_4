"""
Job 3 (Históricos): Regeneración unificada de Gold

Lee el dataset Silver completo (forecast + históricos),
aplica las mismas transformaciones de feature engineering,
y genera el dataset Gold final con todas las métricas de
potencial energético renovable.

Origen:  s3://renewable-energy-data-lake/silver/cleaned_weather_data/
Destino: s3://renewable-energy-data-lake/gold/analytics_energy_metrics/

Uso:
    python jobs/update_energy_metrics_with_history.py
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


log = get_logger("update_energy_metrics_with_history")


# ── Glue table ───────────────────────────────────────────────
GLUE_GOLD_TABLE = "weather_gold.analytics_energy_metrics"


# ── Auto-configurar entorno Spark ────────────────────────────
os.environ.setdefault("SPARK_HOME", os.path.dirname(pyspark.__file__))
os.environ.setdefault("HADOOP_HOME", os.environ["SPARK_HOME"])
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable


# ─── Constantes físicas ─────────────────────────────────────
AIR_DENSITY = 1.225           # kg/m³
SWEPT_AREA = 1.0              # m²
BETZ_LIMIT = 0.593            # Límite de Betz
SOLAR_CONSTANT = 1361.0       # W/m²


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
        .appName("UpdateEnergyMetricsWithHistory")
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


def apply_energy_features(df):
    """
    Aplica todas las transformaciones de feature engineering.

    Métricas generadas:
    - cloud_impact_factor:       1 - (clouds / 100)
    - solar_potential_index:     uv * cloud_factor * daytime
    - wind_power_estimation:     0.5 * ρ * A * v³ * Cp (Betz)
    - temperature_category:      extreme_cold / cold / mild / warm / hot / extreme_hot
    - solar_radiation_estimate:  constante_solar * (uv/12) * cloud_factor
    - thermal_comfort_factor:    proximidad a 25°C normalizada
    - renewable_potential_score: 0.6 * solar_norm + 0.4 * wind_norm
    - Flags: is_rainy, is_high_wind, is_clear_sky, humidity_category
    """

    # 1. Cloud impact factor
    df = df.withColumn(
        "cloud_impact_factor",
        F.round(1.0 - (F.col("clouds_coverage") / 100.0), 4)
    )

    # 2. Solar potential index
    df = df.withColumn(
        "solar_potential_index",
        F.round(
            F.when(
                F.col("is_daytime"),
                F.col("uv_index") * (1.0 - F.col("clouds_coverage") / 100.0)
            ).otherwise(0.0),
            4
        )
    )

    # 3. Wind power estimation (Betz)
    df = df.withColumn(
        "wind_power_estimation",
        F.round(
            F.lit(0.5) * F.lit(AIR_DENSITY) * F.lit(SWEPT_AREA)
            * F.pow(F.col("wind_speed"), 3)
            * F.lit(BETZ_LIMIT),
            4
        )
    )

    # 4. Temperature category
    df = df.withColumn(
        "temperature_category",
        F.when(F.col("temperature") < 0, "extreme_cold")
         .when(F.col("temperature") < 10, "cold")
         .when(F.col("temperature") < 20, "mild")
         .when(F.col("temperature") < 30, "warm")
         .when(F.col("temperature") < 40, "hot")
         .otherwise("extreme_hot")
    )

    # 5. Solar radiation estimate
    df = df.withColumn(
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

    # 6. Thermal comfort factor
    df = df.withColumn(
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

    # 7. Renewable potential score (compuesto)
    df = (
        df.withColumn("solar_norm", F.least(F.col("solar_potential_index") / 12.0, F.lit(1.0)))
          .withColumn("wind_norm", F.least(F.col("wind_speed") / 12.0, F.lit(1.0)))
          .withColumn(
              "renewable_potential_score",
              F.round(F.lit(0.6) * F.col("solar_norm") + F.lit(0.4) * F.col("wind_norm"), 4)
          )
          .drop("solar_norm", "wind_norm")
    )

    # 8. Flags analíticos
    df = df.withColumns({
        "is_rainy":          F.when(F.col("rain_1h") > 0, True).otherwise(False),
        "is_high_wind":      F.when(F.col("wind_speed") > 10, True).otherwise(False),
        "is_clear_sky":      F.when(F.col("clouds_coverage") < 20, True).otherwise(False),
        "humidity_category": F.when(F.col("humidity") < 30, "low")
                              .when(F.col("humidity") < 60, "moderate")
                              .when(F.col("humidity") < 80, "high")
                              .otherwise("very_high"),
    })

    return df


def update_energy_metrics():
    """
    Job principal: regenera Gold con datos históricos + forecast combinados.

    1. Lee TODO Silver (forecast + históricos)
    2. Aplica feature engineering idéntico al pipeline original
    3. Genera resumen estadístico por ciudad y fuente
    4. Sobreescribe Gold con dataset unificado
    """
    log.info("=" * 60)
    log.info("INICIO — Update Energy Metrics with History (Silver → Gold)")
    log.info("=" * 60)

    # ── 1. Crear SparkSession ────────────────────────────────
    spark = create_spark()
    fs = get_s3_filesystem()
    log.info(f"SparkSession creada — Spark v{spark.version}")

    # ── 2. Leer TODO Silver ──────────────────────────────────
    silver_path = f"{settings.s3_bucket}/silver/cleaned_weather_data/"
    log.info(f"Leyendo Silver completo: s3://{silver_path}")

    import pandas as pd

    # Leer cada partición individualmente para manejar schemas diferentes
    # (forecast no tiene data_source, historical sí)
    all_files = []
    for dirpath, dirs, files in fs.walk(silver_path):
        for fname in files:
            if fname.endswith(".parquet"):
                all_files.append(f"{dirpath}/{fname}")

    log.info(f"Archivos parquet encontrados: {len(all_files)}")

    dfs_pandas = []
    for fpath in all_files:
        with fs.open(fpath, "rb") as f:
            df_part = pd.read_parquet(f)
        # Extraer particiones del path
        parts = fpath.replace(silver_path, "").split("/")
        for part in parts:
            if "=" in part:
                key, val = part.split("=", 1)
                if key not in df_part.columns:
                    df_part[key] = val
        dfs_pandas.append(df_part)

    pdf = pd.concat(dfs_pandas, ignore_index=True)
    log.info(f"Registros leídos de Silver: {len(pdf):,}")

    df_silver = spark.createDataFrame(pdf)

    # Asegurar que forecast tenga data_source
    if "data_source" not in df_silver.columns:
        df_silver = df_silver.withColumn("data_source", F.lit("forecast"))
    else:
        df_silver = df_silver.withColumn(
            "data_source",
            F.coalesce(F.col("data_source"), F.lit("forecast"))
        )

    total_input = df_silver.count()
    log.info(f"Total registros combinados: {total_input:,}")

    # Desglose por fuente
    df_silver.groupBy("data_source", "city_name").agg(
        F.count("*").alias("records"),
        F.min("date").alias("from_date"),
        F.max("date").alias("to_date"),
    ).orderBy("city_name", "data_source").show(truncate=False)

    # ── 3. Aplicar feature engineering ───────────────────────
    log.info("Aplicando feature engineering...")
    df_gold = apply_energy_features(df_silver)

    total_output = df_gold.count()
    log.info(f"Total registros Gold: {total_output:,}")
    log.info("Schema final Gold:")
    df_gold.printSchema()

    # ── 4. Resumen estadístico ───────────────────────────────
    log.info("─── Resumen por ciudad y fuente de datos ───")
    df_gold.groupBy("city_name", "data_source").agg(
        F.round(F.avg("solar_potential_index"), 2).alias("avg_solar"),
        F.round(F.avg("wind_power_estimation"), 2).alias("avg_wind_w_m2"),
        F.round(F.avg("temperature"), 2).alias("avg_temp_K"),
        F.round(F.avg("renewable_potential_score"), 4).alias("avg_renewable"),
        F.count("*").alias("records"),
    ).orderBy("city_name", "data_source").show(truncate=False)

    # ── 5. Top días por potencial renovable ──────────────────
    log.info("─── Top 5 días con mayor potencial por ciudad ───")
    from pyspark.sql.window import Window

    w = Window.partitionBy("city_name").orderBy(F.desc("daily_avg_score"))
    df_daily = df_gold.groupBy("city_name", "date", "data_source").agg(
        F.round(F.avg("renewable_potential_score"), 4).alias("daily_avg_score"),
        F.round(F.avg("solar_potential_index"), 2).alias("daily_avg_solar"),
        F.round(F.avg("wind_power_estimation"), 2).alias("daily_avg_wind"),
    )
    df_daily.withColumn("rank", F.row_number().over(w)).filter(
        F.col("rank") <= 5
    ).orderBy("city_name", "rank").show(truncate=False)

    # ── 6. Deduplicación incremental ─────────────────────────
    log.info("Aplicando deduplicación incremental...")
    df_deduped = df_gold.dropDuplicates(["city_name", "dt_epoch"])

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
        # ── 7. Escribir en Gold y registrar en Glue ─────────────
        gold_s3a = f"{settings.s3_base_path}/gold/analytics_energy_metrics/"
        log.info(f"Escribiendo Gold unificado: {gold_s3a}")
        log.info(f"Registrando tabla en Glue: {GLUE_GOLD_TABLE}")

        (
            df_new
            .repartition("city_name")
            .write
            .mode("append")
            .format("parquet")
            .partitionBy("city_name", "year", "month")
            .option("path", gold_s3a)
            .saveAsTable(GLUE_GOLD_TABLE)
        )

        log.info(f"Tabla registrada en Glue: {GLUE_GOLD_TABLE}")

    log.info("=" * 60)
    log.info("FIN — Update Energy Metrics completado exitosamente")
    log.info(f"    Total registros Gold: {total_output:,}")
    log.info(f"    Tabla Glue: {GLUE_GOLD_TABLE}")
    log.info("=" * 60)

    spark.stop()


if __name__ == "__main__":
    update_energy_metrics()
