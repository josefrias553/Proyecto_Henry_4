"""
Job: Regeneración unificada de Gold — Silver → Gold (EC2 Version)

Lee el dataset Silver completo (forecast + históricos),
aplica las mismas transformaciones de feature engineering,
y genera el dataset Gold final con todas las métricas de
potencial energético renovable.

Origen:  s3://renewable-energy-data-lake/silver/cleaned_weather_data/
Destino: s3://renewable-energy-data-lake/gold/analytics_energy_metrics/

Ejecución:
    spark-submit jobs_ec2/historical_silver_to_gold_ec2.py
"""

import sys
import logging
from datetime import datetime

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable

# ─── Logging ────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger("historical_silver_to_gold_ec2")


# ─── Rutas S3 ──────────────────────────────────────────────
S3_BUCKET = "renewable-energy-data-lake"
S3_SILVER = f"s3a://{S3_BUCKET}/silver/cleaned_weather_data/"
S3_GOLD = f"s3a://{S3_BUCKET}/gold/analytics_energy_metrics/"

# ─── Tablas Glue ───────────────────────────────────────────
GLUE_GOLD_TABLE = "weather_gold.analytics_energy_metrics"


# ─── Constantes físicas ────────────────────────────────────
AIR_DENSITY = 1.225           # kg/m³
SWEPT_AREA = 1.0              # m²
BETZ_LIMIT = 0.593            # Límite de Betz
SOLAR_CONSTANT = 1361.0       # W/m²


def create_spark() -> SparkSession:
    """
    Crea SparkSession con soporte S3A para ejecución en EC2.
    Usa IAM Role (Instance Profile) para autenticación — sin access keys.
    """
    spark = (
        SparkSession.builder
        .appName("HistoricalSilverToGold_EC2")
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
    start_time = datetime.now()
    log.info("=" * 60)
    log.info("INICIO — Historical Silver → Gold (Unified Metrics) [EC2]")
    log.info(f"Hora de inicio: {start_time}")
    log.info("=" * 60)

    spark = None
    try:
        # ── 1. Crear SparkSession ────────────────────────────────
        spark = create_spark()
        log.info(f"SparkSession creada — Spark v{spark.version}")

        # ── 2. Leer TODO Silver ──────────────────────────────────
        log.info(f"Leyendo Silver completo: {S3_SILVER}")
        df_silver = spark.read.option("mergeSchema", "true").parquet(S3_SILVER)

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

        if total_input == 0:
            log.error("No se encontraron datos en Silver. Abortando.")
            sys.exit(1)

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

        # Validación de integridad
        if total_output != total_input:
            log.warning(f"Discrepancia de registros: entrada={total_input}, salida={total_output}")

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

        w = Window.partitionBy("city_name").orderBy(F.desc("daily_avg_score"))
        df_daily = df_gold.groupBy("city_name", "date", "data_source").agg(
            F.round(F.avg("renewable_potential_score"), 4).alias("daily_avg_score"),
            F.round(F.avg("solar_potential_index"), 2).alias("daily_avg_solar"),
            F.round(F.avg("wind_power_estimation"), 2).alias("daily_avg_wind"),
        )
        df_daily.withColumn("rank", F.row_number().over(w)).filter(
            F.col("rank") <= 5
        ).orderBy("city_name", "rank").show(truncate=False)

        # ── 6. Delta Lake MERGE (Upsert) Resolviendo Idempotencia ───
        log.info("Aplicando Delta Lake MERGE (Upsert)...")
        df_deduped = df_gold.dropDuplicates(["city_name", "dt_epoch"])

        if DeltaTable.isDeltaTable(spark, S3_GOLD):
            log.info(f"Tabla Delta detectada en {S3_GOLD}. Haciendo MERGE...")
            delta_target = DeltaTable.forPath(spark, S3_GOLD)
            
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
                .save(S3_GOLD)
            )

        # ── 7. Registrar Metadatos en AWS Glue ──
        try:
            spark.sql(f"CREATE SCHEMA IF NOT EXISTS weather_gold")
            spark.sql(f"""
                CREATE TABLE IF NOT EXISTS {GLUE_GOLD_TABLE}
                USING DELTA
                LOCATION '{S3_GOLD}'
            """)
            log.info(f"Tabla Delta registrada/verificada en AWS Glue: {GLUE_GOLD_TABLE}")
        except Exception as e:
            log.warning(f"Aviso de AWS Glue: {e}")

        # ── Resumen final ────────────────────────────────────────
        end_time = datetime.now()
        duration = end_time - start_time
        log.info("=" * 60)
        log.info("FIN — Historical Silver → Gold completado exitosamente")
        log.info(f"    Total registros Gold: {total_output:,}")
        log.info(f"    Ruta S3: {S3_GOLD}")
        log.info(f"    Tabla Glue: {GLUE_GOLD_TABLE}")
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
    update_energy_metrics()
