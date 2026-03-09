"""
Creación y configuración de SparkSession con soporte S3.

Configura Hadoop AWS para permitir lectura/escritura
en S3 usando el protocolo s3a://.
"""

import os
import sys

# Agregar la raíz del proyecto al PYTHONPATH
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", ".."))

import pyspark
from pyspark.sql import SparkSession
from src.config.settings import settings
from src.utils.logger import get_logger

log = get_logger("spark_session")

# ── Auto-configurar SPARK_HOME desde el paquete pyspark instalado ────
_PYSPARK_HOME = os.path.dirname(pyspark.__file__)
if not os.environ.get("SPARK_HOME"):
    os.environ["SPARK_HOME"] = _PYSPARK_HOME
    log.info(f"SPARK_HOME auto-configurado: {_PYSPARK_HOME}")
if not os.environ.get("HADOOP_HOME"):
    os.environ["HADOOP_HOME"] = _PYSPARK_HOME
    log.info(f"HADOOP_HOME auto-configurado: {_PYSPARK_HOME}")


def create_spark_session(app_name: str = "RenewableEnergyPipeline") -> SparkSession:
    """
    Crea una SparkSession configurada con soporte para AWS S3.

    La sesión incluye:
    - Configuración de Hadoop AWS para protocolo s3a://
    - Credenciales AWS desde variables de entorno
    - Paquetes Maven necesarios (hadoop-aws, aws-java-sdk-bundle)

    Args:
        app_name: Nombre de la aplicación Spark.

    Returns:
        SparkSession configurada y lista para usar.
    """
    log.info(f"Creando SparkSession: {app_name}")

    spark = (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .config(
            "spark.jars.packages",
            "org.apache.hadoop:hadoop-aws:3.4.1,"
            "com.amazonaws:aws-java-sdk-bundle:1.12.367"
        )
        # ── Configuración S3A (Hadoop AWS) ───────────────
        .config(
            "spark.hadoop.fs.s3a.impl",
            "org.apache.hadoop.fs.s3a.S3AFileSystem"
        )
        .config(
            "spark.hadoop.fs.s3a.access.key",
            settings.aws_access_key_id
        )
        .config(
            "spark.hadoop.fs.s3a.secret.key",
            settings.aws_secret_access_key
        )
        .config(
            "spark.hadoop.fs.s3a.endpoint",
            settings.s3_endpoint
        )
        # ── Optimizaciones ───────────────────────────────
        .config(
            "spark.hadoop.fs.s3a.path.style.access",
            "true"
        )
        .config(
            "spark.hadoop.fs.s3a.connection.ssl.enabled",
            "true"
        )
        .config(
            "spark.sql.parquet.mergeSchema",
            "false"
        )
        .config(
            "spark.sql.adaptive.enabled",
            "true"
        )
        .getOrCreate()
    )

    # Reducir verbosidad de logs de Spark
    spark.sparkContext.setLogLevel("WARN")

    log.info(f"SparkSession creada exitosamente — Spark v{spark.version}")
    return spark
