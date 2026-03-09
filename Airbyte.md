# Documentación del Pipeline de Ingesta: Airbyte Cloud a AWS S3

## Prerrequisitos
* Cuenta en **AWS** con los permisos adecuados para S3, IAM y **AWS Lake Formation / Glue**.
* Cuenta en **Airbyte Cloud** (utilizando el nivel de **Free Tier**).
* Suscripción activa a la API de **OpenWeather** (plan One Call 3.0).

---

## 1. Descripción General
Este componente del pipeline ELT se encarga de la extracción de datos climáticos desde la API de OpenWeather y su posterior carga en la capa Raw (Bronze) de un Data Lake en Amazon S3. 

> **Nota:** La configuración está diseñada para utilizar el **Free Tier** de Airbyte Cloud de manera eficiente, optimizando el consumo mediante **ejecuciones manuales** (o programadas con cuidado) y un almacenamiento estructurado en formato columnar.

---

## 2. Configuración de Orígenes (Sources)

Se han configurado dos orígenes distintos utilizando el conector nativo de OpenWeather en Airbyte, previa suscripción al plan One Call 3.0.

### Parámetros Globales
* **API Key:** Generada en el panel de control de OpenWeather.
* **Unidades:** Estándar (Kelvin/Métricas según preferencia).

---

## 3. Configuración de Destino (Destinations)

El destino se configuró utilizando el conector de S3 combinado con **AWS Lake Formation**, lo cual permite integrar los datos directamente con el catálogo de metadatos de **AWS Glue Data Catalog**.

### Seguridad e IAM (Configuración de Permisos)
Para habilitar la escritura de datos y la gestión del catálogo de metadatos, se configuró un usuario técnico en AWS IAM siguiendo el principio de menores privilegios (**Least Privilege**). Este usuario cuenta con una política de permisos específicos:

* **Acceso a S3 (Data Lake):** Permisos de lectura, escritura y borrado limitados al prefijo de la capa raw (Bronze).
  * **Recurso:** `arn:aws:s3:::renewable-energy-data-lake/bronze/*`
  * **Acciones:** `s3:PutObject`, `s3:GetObject`, `s3:DeleteObject`, `s3:AbortMultipartUpload`

* **Gestión del Bucket:** Permisos de consulta y ubicación a nivel del bucket.
  * **Recurso:** `arn:aws:s3:::renewable-energy-data-lake`
  * **Acciones:** `s3:ListBucket`, `s3:GetBucketLocation`

* **Integración con AWS Glue:** Control sobre las bases de datos climáticas para el registro y actualización de esquemas.
  * **Databases:** `weather_bronze`, `openweather_api`
  * **Acciones:** CRUD de tablas y manejo de particiones (`glue:BatchCreatePartition`, `glue:CreateTable`, etc.)

```json
{
    "Version": "2012-10-17",
    "Statement": [
        {
            "Sid": "AirbyteWriteAccess",
            "Effect": "Allow",
            "Action": [
                "s3:PutObject",
                "s3:GetObject",
                "s3:DeleteObject",
                "s3:AbortMultipartUpload"
            ],
            "Resource": "arn:aws:s3:::renewable-energy-data-lake/bronze/*"
        },
        {
            "Sid": "AirbyteBucketAccess",
            "Effect": "Allow",
            "Action": [
                "s3:ListBucket",
                "s3:GetBucketLocation"
            ],
            "Resource": "arn:aws:s3:::renewable-energy-data-lake"
        },
        {
            "Sid": "AirbyteGlueAccess",
            "Effect": "Allow",
            "Action": [
                "glue:GetDatabase",
                "glue:GetDatabases",
                "glue:CreateDatabase",
                "glue:CreateTable",
                "glue:GetTable",
                "glue:GetTables",
                "glue:UpdateTable",
                "glue:DeleteTable",
                "glue:GetPartitions",
                "glue:BatchCreatePartition",
                "glue:BatchDeletePartition"
            ],
            "Resource": [
                "arn:aws:glue:us-east-1:170744923891:catalog",
                "arn:aws:glue:us-east-1:170744923891:database/weather_bronze",
                "arn:aws:glue:us-east-1:170744923891:database/openweather_api",
                "arn:aws:glue:us-east-1:170744923891:table/weather_bronze/*",
                "arn:aws:glue:us-east-1:170744923891:table/openweather_api/*"
            ]
        }
    ]
}
```

### Especificaciones del Almacenamiento en S3

| Parámetro | Valor Configurado |
| :--- | :--- |
| **Bucket Name** | `[Tu-Nombre-De-Bucket]` |
| **S3 Bucket Path** | `bronce/openweather_api/` |
| **Región** | (Ej. `us-east-1` según ubicación del bucket) |

### Optimizaciones de Formato
* **Formato de Archivo:** **Parquet** (Optimizado para consultas analíticas veloces).
* **Compresión:** **Snappy**.
* **Particionamiento:** Basado en tiempo (**Daily Partitioning**), permitiendo una organización lógica por fecha de ingesta.

---

## 4. Conexiones y Sincronización (Connections)

Se establecieron dos conexiones para mover los datos desde los orígenes hacia el destino unificado en S3.

### Detalles de la Conexión

* **Conexión Riohacha:**
  * Origen: `src_openweather_riohacha` → Destino: `dest_s3_lakeformation`
  * **Prefix:** `riohacha_one_call_`

* **Conexión Patagonia:**
  * Origen: `src_openweather_patagonia` → Destino: `dest_s3_lakeformation`
  * **Prefix:** `patagonia_one_call_`

### Frecuencia y Esquema
* **Frecuencia:** **Ejecuciones manuales** (ajustado al límite del **Free Tier** de Airbyte Cloud para control estricto de créditos).
* **Namespace:** Los datos se guardan y catalogan en el esquema definido en **AWS Glue Data Catalog**, facilitando la posterior consulta mediante AWS Athena.
* **Modo de Sincronización:** `Full Refresh | Overwrite` (o `Append` si es necesario mantener historial evolutivo de la misma ubicación).

---

## 5. Resumen de Herramientas Utilizadas

* **Ingesta:** Airbyte Cloud (**Free Tier**).
* **API:** OpenWeather One Call 3.0.
* **Cloud Provider:** AWS (S3, IAM, **Glue**, **Lake Formation**).
* **Formato de datos:** Apache **Parquet**.