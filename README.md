# Apache Airflow - Pipeline de Datos COVID

Este proyecto contiene un pipeline de datos desarrollado con Apache Airflow para procesar información de COVID-19.

## 🚀 Descripción del Proyecto

El proyecto incluye pipelines para:
- **COVID Pipeline**: Procesamiento de datos de COVID-19
- **ETL Pipelines**: Extracción, transformación y carga de datos
- **Configuración Docker**: Entorno completo con Docker Compose

## 🛠️ Tecnologías Utilizadas

- **Apache Airflow 3.0.0**: Orquestador de pipelines
- **PostgreSQL 13**: Base de datos principal
- **Docker & Docker Compose**: Contenedorización
- **Python 3.12**: Lenguaje de programación
- **Power BI**: Reporte final

## 🐳 Servicios Docker

El proyecto incluye los siguientes servicios:

- **postgres**: Base de datos PostgreSQL (puerto 5433)
- **airflow-apiserver**: API Server de Airflow (puerto 8081)
- **airflow-scheduler**: Programador de tareas
- **airflow-dag-processor**: Procesador de DAGs
- **airflow-triggerer**: Manejador de triggers
- **airflow-init**: Inicializador del entorno

## 🚀 Instrucciones de Uso

### Prerrequisitos

- Docker y Docker Compose instalados
- Al menos 4GB de RAM disponible
- Al menos 2 CPUs disponibles

### Instalación y Ejecución

1. **Clonar el repositorio**:
   ```bash
   git clone https://github.com/1995-acuna/Airflow.git
   cd Airflow
   ```

2. **Levantar los servicios**:
   ```bash
   docker-compose up -d
   ```

3. **Acceder a la interfaz web**:
   - URL: http://localhost:8081
   - Usuario: `airflow`
   - Contraseña: `airflow`

4. **Verificar el estado de los servicios**:
   ```bash
   docker-compose ps
   ```

### Comandos Útiles

```bash
# Detener todos los servicios
docker-compose down

# Ver logs de un servicio específico
docker-compose logs airflow-scheduler

# Reiniciar un servicio
docker-compose restart airflow-scheduler

# Ejecutar comandos de Airflow
docker-compose exec airflow-apiserver airflow dags list
```

## 📊 DAGs Disponibles

### COVID Pipeline (`covid_pipeline.py`)
Pipeline para procesamiento de datos de COVID-19 que incluye:
- Extracción de datos
- Transformación y limpieza
- Carga a base de datos
- Generación de reportes

## 🔧 Configuración

### Variables de Entorno

El proyecto utiliza las siguientes variables principales:
- `AIRFLOW_UID`: ID del usuario de Airflow (default: 50000)
- `AIRFLOW_IMAGE_NAME`: Imagen de Docker (default: apache/airflow:3.0.0)
- `_AIRFLOW_WWW_USER_USERNAME`: Usuario admin (default: airflow)
- `_AIRFLOW_WWW_USER_PASSWORD`: Contraseña admin (default: airflow)

### Base de Datos

- **Host**: localhost
- **Puerto**: 5433
- **Base de datos**: airflow
- **Usuario**: airflow
- **Contraseña**: airflow
