"""
Job: Feature Engineering para Energía Renovable — Silver → Gold (EC2 Version)

Lee datos limpios de la capa Silver y genera métricas analíticas
para evaluación de potencial energético renovable (solar y eólico).

Origen:  s3://renewable-energy-data-lake/silver/cleaned_weather_data/
Destino: s3://renewable-energy-data-lake/gold/analytics_energy_metrics/

Métricas generadas:
    - solar_potential_index:      Índice de potencial solar
    - wind_power_estimation:      Estimación de potencia eólica (W/m²)
    - temperature_category:       Clasificación de temperatura
    - cloud_impact_factor:        Factor de impacto de nubosidad
    - solar_radiation_estimate:   Estimación de radiación solar (W/m²)
    - thermal_comfort_factor:     Factor de confort térmico
    - renewable_potential_score:  Puntaje compuesto de potencial renovable

Ejecución:
    spark-submit jobs_ec2/silver_to_gold_ec2.py
"""

import sys
import logging
from datetime import datetime

from pyspark.sql import SparkSession, functions as F
from delta.tables import DeltaTable

# ─── Logging ────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)-8s | %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
log = logging.getLogger("silver_to_gold_ec2")


# ─── Rutas S3 ──────────────────────────────────────────────
S3_BUCKET = "renewable-energy-data-lake"
S3_SILVER = f"s3a://{S3_BUCKET}/silver/cleaned_weather_data/"
S3_GOLD = f"s3a://{S3_BUCKET}/gold/analytics_energy_metrics/"

# ─── Tablas Glue ───────────────────────────────────────────
GLUE_GOLD_TABLE = "weather_gold.analytics_energy_metrics"


# ─── Constantes físicas ────────────────────────────────────
AIR_DENSITY = 1.225           # kg/m³ (densidad del aire al nivel del mar)
SWEPT_AREA = 1.0              # m² (área de referencia unitaria)
BETZ_LIMIT = 0.593            # Límite de Betz (eficiencia máxima teórica)
SOLAR_CONSTANT = 1361.0       # W/m² (constante solar)


def create_spark() -> SparkSession:
    """
    Crea SparkSession con soporte S3A para ejecución en EC2.
    Usa IAM Role (Instance Profile) para autenticación — sin access keys.
    """
    spark = (
        SparkSession.builder
        .appName("SilverToGold_EC2")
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
    start_time = datetime.now()
    log.info("=" * 60)
    log.info("INICIO — Silver → Gold (Energy Feature Engineering) [EC2]")
    log.info(f"Hora de inicio: {start_time}")
    log.info("=" * 60)

    spark = None
    try:
        # ── 1. Crear SparkSession ────────────────────────────────
        spark = create_spark()
        log.info(f"SparkSession creada — Spark v{spark.version}")

        # ── 2. Leer datos desde Silver ───────────────────────────
        log.info(f"Leyendo datos de Silver: {S3_SILVER}")
        df_silver = spark.read.parquet(S3_SILVER)

        total_input = df_silver.count()
        log.info(f"Registros leídos: {total_input:,}")

        if total_input == 0:
            log.error("No se encontraron datos en Silver. Abortando.")
            sys.exit(1)

        # ── 3. Calcular Cloud Impact Factor ──────────────────────
        log.info("Calculando cloud_impact_factor...")

        df_features = df_silver.withColumn(
            "cloud_impact_factor",
            F.round(1.0 - (F.col("clouds_coverage") / 100.0), 4)
        )

        # ── 4. Calcular Solar Potential Index ────────────────────
        log.info("Calculando solar_potential_index...")

        df_features = df_features.withColumn(
            "solar_potential_index",
            F.round(
                F.when(
                    F.col("is_daytime"),
                    F.col("uv_index") * (1.0 - F.col("clouds_coverage") / 100.0)
                ).otherwise(0.0),
                4
            )
        )

        # ── 5. Calcular Wind Power Estimation ────────────────────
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

        # ── 6. Clasificar Temperatura ────────────────────────────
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

        # ── 7. Estimación de radiación solar relativa ────────────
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

        # ── 8. Factor de confort térmico para operaciones ────────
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

        # ── 9. Renewable Potential Score (compuesto) ─────────────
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

        # ── 10. Flags adicionales para análisis ──────────────────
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

        # Validación de integridad
        if total_output != total_input:
            log.warning(f"Discrepancia de registros: entrada={total_input}, salida={total_output}")

        log.info("Schema final del dataset Gold:")
        df_features.printSchema()

        # ── 11. Resumen estadístico ─────────────────────────────
        log.info("─── Resumen estadístico por ciudad ───")
        df_features.groupBy("city_name").agg(
            F.round(F.avg("solar_potential_index"), 2).alias("avg_solar_potential"),
            F.round(F.avg("wind_power_estimation"), 2).alias("avg_wind_power_w_m2"),
            F.round(F.avg("temperature"), 2).alias("avg_temperature"),
            F.round(F.avg("renewable_potential_score"), 4).alias("avg_renewable_score"),
            F.count("*").alias("total_records"),
        ).show(truncate=False)

        # ── 12. Delta Lake MERGE (Upsert) Resolviendo Idempotencia ───
        log.info("Aplicando Delta Lake MERGE (Upsert)...")
        df_deduped = df_features.dropDuplicates(["city_name", "dt_epoch"])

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
                df_deduped.write
                .format("delta")
                .mode("overwrite")
                .partitionBy("city_name", "year", "month")
                .save(S3_GOLD)
            )

        # ── 13. Registrar Metadatos en AWS Glue ──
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
        log.info("FIN — Silver → Gold completado exitosamente")
        log.info(f"    Registros procesados: {total_output:,}")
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
    calculate_energy_features()
