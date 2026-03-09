# 🌍 Renewable Energy Data Lake — Weather Pipeline

> **Pipeline de datos meteorológicos** para evaluación de potencial de energía renovable (solar y eólica) usando **PySpark** y **AWS S3** con arquitectura **Data Lake (Bronze / Silver / Gold)**.

---

## 🗄️ Data Lake — Capas S3

| Capa | Ruta S3 | Descripción |
|------|---------|-------------|
| **Bronze** | `s3://renewable-energy-data-lake/bronze/openweather_api/` | Datos crudos de Airbyte en Parquet (nested) |
| **Silver** | `s3://renewable-energy-data-lake/silver/cleaned_weather_data/` | Datos aplanados, tipados y estandarizados |
| **Gold**   | `s3://renewable-energy-data-lake/gold/analytics_energy_metrics/` | Métricas de potencial energético renovable |

---

## 🚀 Configuración y Ejecución

### 1. Clonar y configurar entorno

```bash
# Clonar el repositorio
git clone <repo-url>
cd M4

# Crear entorno virtual
python -m venv .venv

# Activar entorno (Windows)
.venv\Scripts\activate

# Instalar dependencias
pip install -r requirements.txt
```

### 2. Configurar credenciales AWS

```bash
# Copiar template de variables de entorno
cp .env.example .env

# Editar .env con tus credenciales reales
# AWS_ACCESS_KEY_ID=tu-access-key
# AWS_SECRET_ACCESS_KEY=tu-secret-key
# AWS_DEFAULT_REGION=us-east-1
# S3_BUCKET=renewable-energy-data-lake
```

### 3. Ejecutar Jobs

```bash
# Job 1: Flatten datos meteorológicos (Bronze → Silver)
python jobs/flatten_weather_job.py

# Job 2: Feature Engineering energético (Silver → Gold)
python jobs/energy_feature_engineering_job.py
```

---

## ⚡ Métricas Generadas (Gold Layer)

| Métrica | Descripción | Fórmula |
|---------|-------------|---------|
| `solar_potential_index` | Potencial solar basado en UV y nubosidad | `uv_index × (1 − clouds/100) × is_daytime` |
| `wind_power_estimation` | Potencia eólica teórica (W/m²) | `0.5 × ρ × A × v³ × Cp` |
| `solar_radiation_estimate` | Radiación solar estimada (W/m²) | `1361 × (UV/12) × cloud_factor` |
| `cloud_impact_factor` | Impacto de nubosidad (0-1) | `1 − (clouds/100)` |
| `thermal_comfort_factor` | Factor de confort térmico | Range-based normalization |
| `renewable_potential_score` | Score compuesto renovable | `0.6 × solar_norm + 0.4 × wind_norm` |
| `temperature_category` | Clasificación de temperatura | `extreme_cold / cold / mild / warm / hot / extreme_hot` |

---

## 🔧 Stack Tecnológico

| Herramienta | Uso |
|-------------|-----|
| **PySpark 3.5** | Motor de procesamiento distribuido |
| **AWS S3** | Almacenamiento del Data Lake |
| **Hadoop AWS** | Conector S3A para Spark |
| **Pydantic** | Validación de configuración |
| **loguru** | Logging estructurado |
| **Airbyte** | Ingesta de datos (OpenWeather → Bronze) |

---

## 📊 Preguntas de Negocio que Responde

1. **¿Cuál es el potencial solar promedio** por ciudad y período?
2. **¿Dónde es más viable instalar turbinas eólicas** basado en velocidad del viento?
3. **¿Cómo afecta la nubosidad** al rendimiento solar estimado?
4. **¿Cuál es el score compuesto** de potencial renovable por región?
5. **¿Qué patrones temporales** (hora, mes) maximizan la generación renovable?
6. **¿Cómo se comparan Riohacha vs Patagonia** en potencial energético?

---

## 🔄 Escalabilidad

Este pipeline está diseñado para escalar a:

- **AWS Glue**: Migración directa de jobs PySpark como Glue Jobs
- **AWS EMR**: Ejecución en clusters Spark gestionados
- **Apache Airflow**: Orquestación de jobs como DAGs

---

## 📝 Licencia

Proyecto académico — Módulo 4 de Data Engineering.
