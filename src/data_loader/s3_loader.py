"""
Utilidades para carga y escritura de datos en S3 con Spark.

Proporciona funciones helper para leer y escribir datasets
en formato Parquet desde/hacia el Data Lake en AWS S3.
"""

from pyspark.sql import SparkSession, DataFrame
from src.utils.logger import get_logger

log = get_logger("s3_loader")


def read_parquet_from_s3(spark: SparkSession, s3_path: str) -> DataFrame:
    """
    Lee un dataset Parquet desde S3.

    Args:
        spark: SparkSession activa.
        s3_path: Ruta S3 completa (s3a://bucket/path).

    Returns:
        DataFrame de Spark con los datos leídos.
    """
    log.info(f"Leyendo parquet desde: {s3_path}")
    df = spark.read.parquet(s3_path)
    record_count = df.count()
    log.info(f"Registros leídos: {record_count:,}")
    return df


def write_parquet_to_s3(
    df: DataFrame,
    s3_path: str,
    mode: str = "overwrite",
    partition_by: list[str] | None = None,
) -> None:
    """
    Escribe un DataFrame en formato Parquet a S3.

    Args:
        df: DataFrame de Spark a escribir.
        s3_path: Ruta S3 de destino (s3a://bucket/path).
        mode: Modo de escritura ('overwrite', 'append', 'error').
        partition_by: Lista opcional de columnas para particionar.
    """
    log.info(f"Escribiendo parquet a: {s3_path} (mode={mode})")

    writer = df.write.mode(mode)

    if partition_by:
        writer = writer.partitionBy(*partition_by)
        log.info(f"Particionando por: {partition_by}")

    writer.parquet(s3_path)

    log.info(f"Escritura completada exitosamente en: {s3_path}")


def read_json_from_local(
    spark: SparkSession,
    file_path: str,
    multiline: bool = True,
) -> DataFrame:
    """
    Lee un archivo JSON local como DataFrame de Spark.

    Args:
        spark: SparkSession activa.
        file_path: Ruta local al archivo JSON.
        multiline: Si el JSON contiene un array de objetos.

    Returns:
        DataFrame de Spark con los datos leídos.
    """
    log.info(f"Leyendo JSON local: {file_path}")
    df = spark.read.option("multiLine", multiline).json(file_path)
    record_count = df.count()
    log.info(f"Registros leídos desde JSON: {record_count:,}")
    return df
