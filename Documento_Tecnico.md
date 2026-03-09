# Documento Técnico: Arquitectura de Data Lake y Pipeline ETLT para Análisis de Potencial Energético Renovable

---

## 1. Objetivo del proyecto

El objetivo de este proyecto es diseñar e implementar la base de una arquitectura moderna de datos en la nube utilizando un Data Lake sobre AWS, que permita ingerir, almacenar, transformar y analizar datos meteorológicos relacionados con el potencial energético renovable (solar y eólico) en dos regiones: Riohacha y Patagonia.

El sistema permitirá responder preguntas de negocio relacionadas con el comportamiento del potencial energético a lo largo del tiempo, identificando patrones climáticos y evaluando diferencias entre predicciones meteorológicas y datos históricos observados.

---

## 2. Preguntas de negocio

Las preguntas que guían el diseño del pipeline de datos son:

* ¿Cómo varía el potencial solar estimado a lo largo del día y del mes en Riohacha y en la Patagonia?
* ¿Qué patrones históricos se observan en el potencial eólico de ambas ubicaciones?
* ¿Qué condiciones climáticas están asociadas con reducciones significativas en el potencial renovable?
* ¿Cómo se comportan las predicciones meteorológicas en comparación con las condiciones observadas en el pasado reciente?
* ¿Cuáles fueron los días con mayor y menor potencial energético en cada ubicación durante el periodo de análisis?

---

## 3. Fuentes de datos

El pipeline utiliza dos tipos principales de fuentes de datos.

### 3.1 API meteorológica

* **Fuente:** API de OpenWeather
* **Tipo de ingesta:** Batch cada 24 horas.
* **Datos obtenidos:**
  * temperatura
  * nubosidad
  * velocidad del viento
  * humedad
  * presión
  * radiación estimada

> La ingesta se ejecuta diariamente para obtener condiciones climáticas recientes.

### 3.2 Datos históricos

Archivos JSON disponibles:
* `patagonia.json`
* `riohacha.json`

Estos archivos contienen datos meteorológicos históricos necesarios para analizar patrones climáticos pasados.

---

## 4. Arquitectura general del Data Lake

El Data Lake se implementa sobre AWS S3, utilizando una arquitectura de capas que permite separar claramente las etapas del procesamiento de datos.

Las capas definidas son:
* **Bronze**
* **Silver**
* **Gold**

---

## 5. Estructura del Data Lake en S3

**Estructura del bucket:**

```text
s3://renewable-energy-data-lake/
    bronze/
        openweather_api/
        historical_json/

    silver/
        cleaned_weather_data/

    gold/
        analytics_energy_metrics/
```

### Bronze Layer
Contiene los datos en su estado original.

**Características:**
* datos crudos
* sin transformaciones
* formato original de ingestión

### Silver Layer
Contiene datos limpiados y estructurados.

**Transformaciones aplicadas:**
* normalización de campos
* tipado de datos
* eliminación de registros inválidos
* enriquecimiento de datos

### Gold Layer
Contiene datasets optimizados para análisis de negocio.

**Ejemplos:**
* métricas de potencial solar
* métricas de potencial eólico
* agregaciones por día y mes
* comparación entre predicciones y observaciones

---

## 6. Pipeline ETLT

El pipeline sigue un modelo **ETLT** (Extract → Transform → Load → Transform).

**Flujo:**
1. Extracción
2. Transformación inicial
3. Carga en Data Lake
4. Transformación analítica

---

## 7. Herramientas utilizadas en cada etapa

### Airbyte
* **Rol:** Ingesta de datos desde APIs y fuentes externas.
* **Ventajas:**
  * conectores preconstruidos
  * integración con múltiples destinos
  * fácil mantenimiento

### AWS S3
* **Rol:** Almacenamiento del Data Lake.
* **Ventajas:**
  * altamente escalable
  * bajo costo
  * integración nativa con ecosistema AWS

### Apache Spark
* **Rol:** Procesamiento distribuido de datos.
* **Se utiliza para:**
  * limpieza de datos
  * transformaciones
  * agregaciones analíticas

### Apache Airflow
* **Rol:** Orquestación del pipeline.
* **Responsabilidades:**
  * programar ejecuciones
  * controlar dependencias
  * monitorear pipelines

### Apache Kafka (implementación futura)
* **Rol:** Ingesta de datos en streaming.
* **Permitiría:**
  * ingestión de sensores meteorológicos
  * ingestión en tiempo real
  * procesamiento de eventos climáticos

---

## 8. Gobernanza y seguridad

La gobernanza del Data Lake se gestiona mediante **AWS Lake Formation**.

**Funciones principales:**
* control de acceso a datasets
* gestión de permisos
* catalogación de datos
* integración con AWS Glue Data Catalog

---

## 9. Flujo completo del pipeline

**Flujo general:**
1. Airbyte extrae datos desde OpenWeather API
2. Los datos se almacenan en la capa Bronze en S3
3. Los datos históricos JSON también se cargan en Bronze post ingestion spark
4. Spark realiza un data quality check, procesa los datos y los transforma
5. Los datos limpios se almacenan en Silver
6. Transformaciones analíticas generan datasets Gold
7. Airflow orquesta la ejecución del pipeline

---

## 10. Diagrama de arquitectura del pipeline

![alt text](Diagrama.drawio.png)

---

## 11. Valor analítico de las fuentes de datos

Las fuentes seleccionadas permiten responder directamente a las preguntas de negocio.

**Ejemplo:**

* **Potencial solar**
  * radiación
  * nubosidad
  * posición del sol
* **Potencial eólico**
  * velocidad del viento
  * presión
  * temperatura
* **Comparación histórica**
  * datos JSON históricos
  * predicciones actuales

---

## 12. Conclusión

La arquitectura propuesta establece una base sólida para un Data Lake escalable y gobernado, capaz de soportar tanto ingestión batch como futuras fuentes de streaming.

El uso de tecnologías como S3, Airbyte, Spark, Airflow y Lake Formation permite construir un pipeline modular, escalable y alineado con las prácticas modernas de Data Engineering.
