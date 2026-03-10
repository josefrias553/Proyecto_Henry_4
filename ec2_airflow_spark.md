# 🚀 Despliegue de Apache Airflow + Spark en EC2

Documentación completa del proceso de configuración de una instancia EC2 como orquestador del pipeline de datos meteorológicos del Data Lake de Energías Renovables.

---

## 📋 Tabla de Contenidos

1. [Arquitectura](#arquitectura)
2. [Prerequisitos](#prerequisitos)
3. [Infraestructura EC2](#infraestructura-ec2)
4. [Jobs de Spark](#jobs-de-spark)
5. [Conexión SSH](#conexión-ssh)
6. [Instalación de Docker](#instalación-de-docker)
7. [Estructura de Archivos en EC2](#estructura-de-archivos-en-ec2)
8. [Dockerfile Personalizado](#dockerfile-personalizado)
9. [Docker Compose](#docker-compose)
10. [DAG de Airflow](#dag-de-airflow)
11. [Despliegue Paso a Paso](#despliegue-paso-a-paso)
12. [Acceso a Airflow](#acceso-a-airflow)
13. [Registro en AWS Glue](#registro-en-aws-glue)
14. [Comandos Útiles](#comandos-útiles)
15. [Troubleshooting](#troubleshooting)

---

## Arquitectura

```
┌──────────────────────────────────────────────────────────────┐
│                     EC2 Instance                             │
│                  (Ubuntu 24.04 · 8GB RAM)                    │
│                                                              │
│   ┌────────────────────────────────────────────────────┐     │
│   │              Docker Compose Stack                  │     │
│   │                                                    │     │
│   │   ┌──────────┐  ┌────────────┐  ┌──────────────┐  │     │
│   │   │PostgreSQL│  │  Airflow   │  │   Airflow    │  │     │
│   │   │   15     │  │ Webserver  │  │  Scheduler   │  │     │
│   │   │          │  │  :8080     │  │              │  │     │
│   │   └──────────┘  └────────────┘  └──────────────┘  │     │
│   │                        │                           │     │
│   │              ┌─────────▼──────────┐                │     │
│   │              │   Spark Jobs       │                │     │
│   │              │  (spark-submit)    │                │     │
│   │              └─────────┬──────────┘                │     │
│   └────────────────────────┼───────────────────────────┘     │
└────────────────────────────┼─────────────────────────────────┘
                             │
                    ┌────────▼────────┐
                    │   AWS S3        │
                    │   Data Lake     │
                    │                 │
                    │  Bronze/        │
                    │  Silver/        │
                    │  Gold/          │
                    └────────┬────────┘
                             │
                    ┌────────▼────────┐
                    │  AWS Glue       │
                    │  Data Catalog   │
                    │                 │
                    │ weather_bronze  │
                    │ weather_silver  │
                    │ weather_gold    │
                    └─────────────────┘
```

---

## Prerequisitos

| Componente | Detalle |
|---|---|
| **Instancia EC2** | Ubuntu 24.04, mínimo `t3.large` (8GB RAM) |
| **IAM Role** | Con permisos para S3, Glue, y CloudWatch |
| **Security Group** | Puerto **22** (SSH) + **8080** (Airflow UI) abiertos |
| **Llave SSH** | `airflow-key.pem` en la raíz del proyecto |
| **Data Lake** | `s3://renewable-energy-data-lake/` con capas Bronze/Silver/Gold |

### IAM Role — Permisos Requeridos

```json
{
    "Version": "2012-10-17",
    "Statement": [
        {
            "Sid": "SparkS3Access",
            "Effect": "Allow",
            "Action": [
                "s3:GetObject",
                "s3:PutObject",
                "s3:DeleteObject",
                "s3:AbortMultipartUpload",
                "s3:ListBucket",
                "s3:GetBucketLocation"
            ],
            "Resource": [
                "arn:aws:s3:::renewable-energy-data-lake",
                "arn:aws:s3:::renewable-energy-data-lake/*"
            ]
        },
        {
            "Sid": "GlueCatalogAccess",
            "Effect": "Allow",
            "Action": [
                "glue:GetDatabase",
                "glue:GetDatabases",
                "glue:CreateDatabase",
                "glue:GetTable",
                "glue:GetTables",
                "glue:GetTableVersion",
                "glue:GetTableVersions",
                "glue:CreateTable",
                "glue:UpdateTable",
                "glue:GetPartition",
                "glue:GetPartitions",
                "glue:BatchGetPartition",
                "glue:BatchCreatePartition",
                "glue:CreatePartition",
                "glue:UpdatePartition"
            ],
            "Resource": "*"
        },
        {
            "Sid": "KMSAndLogs",
            "Effect": "Allow",
            "Action": [
                "kms:Decrypt",
                "kms:GenerateDataKey",
                "logs:CreateLogGroup",
                "logs:CreateLogStream",
                "logs:PutLogEvents",
                "logs:DescribeLogStreams"
            ],
            "Resource": "*"
        }
    ]
}
```

---

## Infraestructura EC2

| Parámetro | Valor |
|---|---|
| **IP Pública** | `[IP_ADDRESS]` |
| **SO** | Ubuntu 24.04 LTS |
| **Tipo de instancia** | `t3.large` (8GB RAM recomendado) |
| **Almacenamiento** | 20GB+ gp3 |
| **Región** | `us-east-1` |

---

## Jobs de Spark

El pipeline consta de **4 Spark jobs** en la carpeta `jobs_ec2/`, adaptados para ejecución en EC2 con:

- **S3A connector** nativo (sin `s3fs`/`pyarrow`)
- **IAM Role** para autenticación (sin access keys)
- **AWS Glue Data Catalog** como metastore Hive
- **Arquitectura Delta Lakehouse** (`delta-spark`, ACID, MERGE)
- **Deduplicación incremental** con Upserts (`MERGE` idempotente)

| Job | Acción | Tabla Glue | Modo |
|---|---|---|---|
| `bronze_to_silver_ec2.py` | Forecast Bronze → Silver | `weather_silver.cleaned_weather_data` | append |
| `silver_to_gold_ec2.py` | Forecast Silver → Gold | `weather_gold.analytics_energy_metrics` | append |
| `historical_bronze_to_silver_ec2.py` | Historical Bronze → Silver | `weather_bronze.historical_weather` + Silver | overwrite / append |
| `historical_silver_to_gold_ec2.py` | Unified Silver → Gold | `weather_gold.analytics_energy_metrics` | append |

### Configuración de SparkSession (EC2 con Delta Lake)

```python
spark = (
    SparkSession.builder
    .appName("JobName_EC2")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .config("spark.hadoop.fs.s3a.aws.credentials.provider", "com.amazonaws.auth.InstanceProfileCredentialsProvider")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .config("spark.databricks.delta.retentionDurationCheck.enabled", "false")
    .enableHiveSupport()
    .getOrCreate()
)
```

### Patrón de Escritura Incremental con Delta Lake (MERGE Upsert)

```python
from delta.tables import DeltaTable

# 1. Deduplicar dentro del batch
df_deduped = df_clean.dropDuplicates(["city_name", "dt_epoch"])

# 2. Delta MERGE idempotente
if DeltaTable.isDeltaTable(spark, S3_PATH):
    delta_target = DeltaTable.forPath(spark, S3_PATH)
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
else:
    (
        df_deduped.write
        .format("delta")
        .mode("overwrite")
        .partitionBy("city_name", "year", "month")
        .save(S3_PATH)
    )

# 3. Registrar en AWS Glue
spark.sql(f"CREATE SCHEMA IF NOT EXISTS weather_silver")
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS {GLUE_TABLE}
    USING DELTA
    LOCATION '{S3_PATH}'
""")
```

---

## Conexión SSH

### Configurar permisos de la llave (Windows)

```powershell
icacls "airflow-key.pem" /inheritance:r /grant:r "$($env:USERNAME):(R)"
```

### Conectar a la instancia

```powershell
ssh -i airflow-key.pem ubuntu@[IP_ADDRESS]
```

---

## Instalación de Docker

Desde la instancia EC2:

```bash
# Instalar Docker y Docker Compose
sudo apt-get update -qq
sudo apt-get install -y docker.io docker-compose-v2

# Agregar usuario al grupo docker
sudo usermod -aG docker ubuntu

# Verificar instalación
docker --version          # Docker version 28.2.2
docker compose version    # Docker Compose version 2.37.1
```

---

## Estructura de Archivos en EC2

```
~/airflow/
├── .env                          # AIRFLOW_UID=50000
├── docker-compose.yaml           # Stack de servicios
├── Dockerfile                    # Imagen custom con PySpark + Java
├── dags/
│   ├── weather_data_pipeline.py  # DAG principal
│   └── spark_jobs/
│       ├── bronze_to_silver_ec2.py
│       ├── silver_to_gold_ec2.py
│       ├── historical_bronze_to_silver_ec2.py
│       └── historical_silver_to_gold_ec2.py
├── logs/                         # Logs de Airflow
├── plugins/                      # Plugins custom
└── config/                       # Configuración adicional
```

---

## Dockerfile Personalizado

Imagen custom basada en Apache Airflow con Java 17, PySpark y dependencias AWS:

```dockerfile
FROM apache/airflow:2.10.5-python3.11

USER root

# Instalar Java (requerido por Spark)
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
       openjdk-17-jre-headless \
       procps \
       curl \
    && apt-get autoremove -yqq --purge \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64

USER airflow

# Instalar PySpark y dependencias AWS
RUN pip install --no-cache-dir \
    pyspark==3.5.4 \
    boto3 \
    apache-airflow-providers-amazon \
    pyarrow
```

---

## Docker Compose

Stack con **LocalExecutor**, PostgreSQL como backend, y volúmenes para los DAGs y jobs:

```yaml
version: '3.8'

x-airflow-common:
  &airflow-common
  build:
    context: .
    dockerfile: Dockerfile
  environment:
    &airflow-common-env
    AIRFLOW__CORE__EXECUTOR: LocalExecutor
    AIRFLOW__DATABASE__SQL_ALCHEMY_CONN: postgresql+psycopg2://airflow:airflow@postgres/airflow
    AIRFLOW__CORE__LOAD_EXAMPLES: 'false'
    AIRFLOW__CORE__DEFAULT_TIMEZONE: 'America/Bogota'
    AWS_DEFAULT_REGION: us-east-1
  volumes:
    - ./dags:/opt/airflow/dags
    - ./logs:/opt/airflow/logs
    - ./plugins:/opt/airflow/plugins
    - ./config:/opt/airflow/config
  user: "${AIRFLOW_UID:-50000}:0"
  depends_on:
    postgres:
      condition: service_healthy

services:
  postgres:
    image: postgres:15
    environment:
      POSTGRES_USER: airflow
      POSTGRES_PASSWORD: airflow
      POSTGRES_DB: airflow
    volumes:
      - postgres-db-volume:/var/lib/postgresql/data
    healthcheck:
      test: ["CMD", "pg_isready", "-U", "airflow"]
      interval: 10s
      retries: 5
    restart: always

  airflow-webserver:
    <<: *airflow-common
    command: webserver
    ports:
      - "8080:8080"
    restart: always

  airflow-scheduler:
    <<: *airflow-common
    command: scheduler
    restart: always

  airflow-init:
    <<: *airflow-common
    entrypoint: /bin/bash
    command:
      - -c
      - |
        exec /entrypoint airflow version
    environment:
      <<: *airflow-common-env
      _AIRFLOW_DB_MIGRATE: 'true'
      _AIRFLOW_WWW_USER_CREATE: 'true'
      _AIRFLOW_WWW_USER_USERNAME: airflow
      _AIRFLOW_WWW_USER_PASSWORD: airflow
    user: "0:0"

volumes:
  postgres-db-volume:
```

### Servicios Desplegados

| Servicio | Imagen | Puerto | Función |
|---|---|---|---|
| **postgres** | `postgres:15` | 5432 (interno) | Backend de metadatos Airflow |
| **airflow-webserver** | Custom (Airflow + PySpark) | **8080** | Interfaz web |
| **airflow-scheduler** | Custom (Airflow + PySpark) | — | Programador de tareas |
| **airflow-init** | Custom | — | Migración de BD + creación de usuario |

---

## DAG de Airflow

El DAG `weather_data_pipeline` orquesta los 4 Spark jobs optimizado para EC2 (aislamiento de recursos):

```python
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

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

default_args = {
    'owner': 'data-engineering',
    'retries': 2,
    'retry_delay': timedelta(minutes=3),
}

with DAG(
    dag_id="weather_data_pipeline",
    default_args=default_args,
    schedule_interval="@daily",
    start_date=datetime(2026, 3, 1),
    catchup=False,
    max_active_tasks=1,
) as dag:

    t1 = BashOperator(
        task_id="bronze_to_silver",
        bash_command=f"{SPARK_SUBMIT_CMD} {SPARK_JOBS_PATH}/bronze_to_silver_ec2.py",
    )
    t2 = BashOperator(
        task_id="silver_to_gold",
        bash_command=f"{SPARK_SUBMIT_CMD} {SPARK_JOBS_PATH}/silver_to_gold_ec2.py",
    )
    t3 = BashOperator(
        task_id="historical_bronze_to_silver",
        bash_command=f"{SPARK_SUBMIT_CMD} {SPARK_JOBS_PATH}/historical_bronze_to_silver_ec2.py",
    )
    t4 = BashOperator(
        task_id="historical_silver_to_gold",
        bash_command=f"{SPARK_SUBMIT_CMD} {SPARK_JOBS_PATH}/historical_silver_to_gold_ec2.py",
    )

    # Dependencias secuenciales
    t1 >> t2 >> t3 >> t4
```

### Grafo de Dependencias

```
bronze_to_silver ──► silver_to_gold ──► historical_bronze_to_silver ──► historical_silver_to_gold
```

---

## Despliegue Paso a Paso

### 1. Permisos de la llave SSH (local)

```powershell
icacls "airflow-key.pem" /inheritance:r /grant:r "$($env:USERNAME):(R)"
```

### 2. Conectar y crear directorios (EC2)

```powershell
ssh -i airflow-key.pem ubuntu@98.93.161.163

# En la instancia:
mkdir -p ~/airflow/dags/spark_jobs ~/airflow/logs ~/airflow/plugins ~/airflow/config
echo 'AIRFLOW_UID=50000' > ~/airflow/.env
```

### 3. Subir archivos (local)

```powershell
# Spark jobs
scp -i airflow-key.pem jobs_ec2/*.py ubuntu@98.93.161.163:~/airflow/dags/spark_jobs/

# Docker config
scp -i airflow-key.pem docker-compose.yaml Dockerfile ubuntu@98.93.161.163:~/airflow/

# DAG
scp -i airflow-key.pem weather_data_pipeline.py ubuntu@98.93.161.163:~/airflow/dags/
```

### 4. Instalar Docker (EC2)

```bash
sudo apt-get update -qq
sudo apt-get install -y docker.io docker-compose-v2
sudo usermod -aG docker ubuntu
```

### 5. Build y Deploy (EC2)

```bash
cd ~/airflow
sudo docker compose build --no-cache    # ~3-5 min
sudo docker compose up -d               # ~1-2 min
```

### 6. Verificar

```bash
sudo docker compose ps          # Todos los servicios UP
curl http://localhost:8080/health   # {"metadatabase": {"status": "healthy"}, ...}
```

---

## Acceso a Airflow

| Parámetro | Valor |
|---|---|
| **URL** | `http://<IP_ADDRESS>:8080` |
| **Usuario** | `airflow` |
| **Contraseña** | `airflow` |

> ⚠️ **Security Group**: asegurarse de que el puerto **8080** esté habilitado para tu IP en las reglas de entrada (Inbound Rules).

---

## Registro en AWS Glue

### Bases de Datos Glue

| Base de Datos | Capa |
|---|---|
| `weather_bronze` | Bronze — datos crudos |
| `weather_silver` | Silver — datos limpios |
| `weather_gold` | Gold — métricas analíticas |

### Tablas Registradas

| Tabla | Ubicación S3 | Particiones |
|---|---|---|
| `weather_bronze.historical_weather` | `s3://renewable-energy-data-lake/bronze/historical_json/` | `city_name` |
| `weather_silver.cleaned_weather_data` | `s3://renewable-energy-data-lake/silver/cleaned_weather_data/` | `city_name`, `year`, `month` |
| `weather_gold.analytics_energy_metrics` | `s3://renewable-energy-data-lake/gold/analytics_energy_metrics/` | `city_name`, `year`, `month` |

---

## Comandos Útiles

### Gestión de Servicios

```bash
# Estado de contenedores
sudo docker compose ps

# Ver logs del webserver
sudo docker compose logs airflow-webserver --tail=50

# Ver logs del scheduler
sudo docker compose logs airflow-scheduler --tail=50

# Reiniciar servicios
sudo docker compose restart

# Detener todo
sudo docker compose down

# Reconstruir y relanzar
sudo docker compose build --no-cache && sudo docker compose up -d
```

### Airflow CLI (dentro del contenedor)

```bash
# Listar DAGs
sudo docker exec airflow-airflow-scheduler-1 airflow dags list

# Trigger manual del DAG
sudo docker exec airflow-airflow-scheduler-1 airflow dags trigger weather_data_pipeline

# Ver estado de un task
sudo docker exec airflow-airflow-scheduler-1 airflow tasks states-for-dag-run weather_data_pipeline <run_id>
```

### Sincronizar Jobs (desde local)

```powershell
# Re-subir jobs después de cambios
scp -i airflow-key.pem jobs_ec2/*.py ubuntu@98.93.161.163:~/airflow/dags/spark_jobs/
```

---

## Troubleshooting

### SSH no conecta

```powershell
# Verificar permisos de la llave
icacls "airflow-key.pem" /inheritance:r /grant:r "$($env:USERNAME):(R)"

# Verificar Security Group — puerto 22 abierto para tu IP
```

### Airflow UI no accesible

1. Verificar que **puerto 8080** esté en el Security Group
2. Verificar que el webserver esté corriendo:
   ```bash
   sudo docker compose ps
   curl http://localhost:8080/health
   ```

### Instancia sin memoria

Si los contenedores se caen o SSH deja de responder:
- Mínimo recomendado: **`t3.large` (8GB RAM)**
- Verificar memoria: `free -h`
- Escalar la instancia desde la consola AWS si es necesario

### Spark job falla con error de S3

Verificar que el **IAM Role** de la instancia EC2 tenga permisos de lectura/escritura sobre el bucket `renewable-energy-data-lake`.

### DAG no aparece en Airflow

```bash
# Verificar que el archivo existe
ls ~/airflow/dags/weather_data_pipeline.py

# Verificar los logs del scheduler por errores de parseo
sudo docker compose logs airflow-scheduler --tail=100 | grep -i error
```
