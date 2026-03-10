"""
DAG: Pipeline de Datos Meteorológicos — Renewable Energy Data Lake

Orquesta los Spark jobs para procesar datos meteorológicos
a través del Data Lake (Bronze → Silver → Gold).

Ejecuta los jobs secuencialmente:
1. bronze_to_silver_ec2.py   — Forecast data Bronze → Silver
2. silver_to_gold_ec2.py     — Forecast data Silver → Gold
3. historical_bronze_to_silver_ec2.py — Historical Bronze → Silver
4. historical_silver_to_gold_ec2.py   — Unified Silver → Gold
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

# ── Configuración del DAG ───────────────────────────────────
default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=3),
}

SPARK_JOBS_PATH = "/opt/airflow/dags/spark_jobs"

SPARK_SUBMIT_CMD = (
    "spark-submit "
    "--master local[1] "
    "--packages org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262,io.delta:delta-spark_2.12:3.1.0 "
    "--conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension "
    "--conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog "
    "--conf spark.databricks.delta.retentionDurationCheck.enabled=false "
    "--conf spark.driver.memory=2g "
)

with DAG(
    dag_id="weather_data_pipeline",
    default_args=default_args,
    description="Pipeline Bronze → Silver → Gold para datos meteorológicos utilizando Delta Lakehouse",
    schedule_interval="@daily",
    start_date=datetime(2026, 3, 1),
    catchup=False,
    tags=["weather", "lakehouse", "delta", "spark"],
    max_active_tasks=1,
) as dag:

    # ── Task 1: Forecast Bronze → Silver ─────────────────────
    bronze_to_silver = BashOperator(
        task_id="bronze_to_silver",
        bash_command=f"{SPARK_SUBMIT_CMD} {SPARK_JOBS_PATH}/bronze_to_silver_ec2.py",
    )

    # ── Task 2: Forecast Silver → Gold ───────────────────────
    silver_to_gold = BashOperator(
        task_id="silver_to_gold",
        bash_command=f"{SPARK_SUBMIT_CMD} {SPARK_JOBS_PATH}/silver_to_gold_ec2.py",
    )

    # ── Task 3: Historical Bronze → Silver ───────────────────
    historical_bronze_to_silver = BashOperator(
        task_id="historical_bronze_to_silver",
        bash_command=f"{SPARK_SUBMIT_CMD} {SPARK_JOBS_PATH}/historical_bronze_to_silver_ec2.py",
    )

    # ── Task 4: Historical Silver → Gold (Unified) ───────────
    historical_silver_to_gold = BashOperator(
        task_id="historical_silver_to_gold",
        bash_command=f"{SPARK_SUBMIT_CMD} {SPARK_JOBS_PATH}/historical_silver_to_gold_ec2.py",
    )

    # ── Dependencias ─────────────────────────────────────────
    #    Forzar secuencia para evitar competencia de recursos en instancia EC2 t3.large
    bronze_to_silver >> silver_to_gold >> historical_bronze_to_silver >> historical_silver_to_gold
