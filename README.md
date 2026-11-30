# Lakehouse de Spotify: arquitectura Medallion sobre Delta Lake y MinIO

Proyecto final de **Datos Masivos** (Universidad Panamericana). Un data lakehouse local con datos reales del
*Historial Extendido de Streaming* de Spotify: ingesta, capas Bronce, Plata y Oro sobre Delta Lake en MinIO,
calidad de datos, un modelo de ML y un tablero de BI.

## Equipo y carpetas

| Rol | Persona | Carpeta | Qué contiene |
|---|---|---|---|
| Arquitecto de Datos / Líder | Mau | [`arquitectura/`](arquitectura/) · [`infra/`](infra/) | Diagrama, decisiones y la infraestructura (Docker: MinIO + Spark con Delta) |
| Ingeniero de Datos (Ingesta) | Bernard | [`ingesta/`](ingesta/) | JSON crudo a la capa Bronce (incremental, con esquema y manejo de errores) |
| Ingeniero de Datos (Transformación) | Mario | [`transformacion/`](transformacion/) | Bronce a Plata a Oro, y mantenimiento de Delta |
| Oficial de Gobernanza y Seguridad | Paloma | [`gobernanza/`](gobernanza/) | Pruebas de calidad por capa (ya hay 15), catálogo y linaje |
| Analista de Datos / Desarrollador BI | Queso | [`bi/`](bi/) | Tablero sobre la capa Oro |
| Ingeniero de Machine Learning | Pablo | [`ml/`](ml/) | Modelo para predecir si una canción se salta, sobre la capa Oro |
| Ingeniero DevOps / MLOps | Ceci | [`orquestacion/`](orquestacion/) | Orquestación (Airflow o Dagster), CI/CD y monitoreo |
| (compartido) | todos | [`common/`](common/) | Configuración, sesión de Spark y utilidades que usan todas las etapas |

Cada carpeta tiene su propio `README.md` con lo que hay, lo que falta y cómo conectarse.

## Arquitectura

```mermaid
flowchart LR
    RAW["JSON crudo de Spotify<br/>Streaming_History_*.json<br/>(428 mil reproducciones)"] -->|ingesta incremental<br/>esquema explícito| B
    subgraph MinIO["MinIO (almacenamiento S3) · bucket lakehouse · tablas Delta Lake"]
        B["BRONCE<br/>bronze/spotify_streaming<br/>dato crudo + auditoría"] -->|limpieza, tipos,<br/>deduplicación, sin IP| S
        S["PLATA<br/>silver/spotify_plays<br/>silver/spotify_plays_rejected"] -->|agregaciones| G
        G["ORO<br/>monthly_summary · top_artists · top_tracks<br/>hour_dow_activity · platform_summary<br/>ml_skip_features"]
        O["OPS<br/>pipeline_runs · quality_checks<br/>ingestion_errors"]
    end
    G --> BI["Tablero de BI"]
    G --> ML["Modelo de ML<br/>(predecir si se salta una canción)"]
    SP["Apache Spark 3.5<br/>(cómputo)"] -.lee y escribe.-> MinIO
    ORQ["Orquestador<br/>(Airflow / Dagster)"] -.llama a las etapas.-> SP
```

| Componente del lakehouse | Qué usamos |
|---|---|
| Almacenamiento de objetos | **MinIO** (API compatible con S3), bucket `lakehouse`. Imagen `ghcr.io/coollabsio/minio:RELEASE.2025-04-22T22-12-26Z`, la misma versión de clase: MinIO ya no publica imágenes en quay.io ni Docker Hub (da 401 al bajarla), por eso se usa el espejo de la comunidad, que conserva la consola web |
| Formato de archivo | **Parquet** (lo escribe Delta) |
| Formato de tabla | **Delta Lake 3.1** (transacciones ACID, esquemas, time travel) |
| Motor de almacenamiento | `OPTIMIZE` y `VACUUM` de Delta (`transformacion/maintenance.py`) |
| Motor de cómputo | **Apache Spark 3.5** (PySpark) |
| Calidad y operación | `gobernanza/quality.py` y las tablas `ops.*` dentro del mismo lake |

## Cómo replicar el entorno

Requisitos: Docker Desktop encendido, ~3 GB libres en disco y los JSON del historial de Spotify (no están en el repositorio).

```bash
# 1. Entra a infra/ y configura tu entorno
cd infra
cp .env.example .env     # edita SPOTIFY_DIR con la ruta a tu carpeta de Streaming_History_*.json; cambia IP_SALT

# 2. Construye la imagen (descarga Delta y el conector S3 una sola vez) y levanta MinIO + Spark
docker compose up -d --build

# 3. Corre todo el pipeline: Bronce -> Plata -> Oro -> Calidad -> Catálogo -> Mantenimiento -> Modelo de ML -> Export BI
docker compose exec spark python -m orquestacion.run_pipeline

# 4. Revisa el lake en la consola de MinIO: http://localhost:9011  (minioadmin / minioadmin123)

# 5. Orquestación automática: Airflow en http://localhost:8095 (AIRFLOW_ADMIN_USER / AIRFLOW_ADMIN_PASSWORD de tu .env).
#    El DAG lakehouse_spotify_medallion corre solo todos los días a las 03:00 (hora CDMX); ver orquestacion/README.md
```

| Puerto | Servicio |
|---|---|
| 9010 / 9011 | MinIO API S3 / consola web |
| 8890 / 4041 | Jupyter / UI de Spark |
| 8095 | Airflow (interfaz web y API) · su Postgres de metadatos no se expone |

Otras formas de correrlo (siempre desde `infra/`):

```bash
docker compose exec spark python -m orquestacion.run_pipeline --stage silver     # solo una etapa
docker compose exec spark python -m orquestacion.run_pipeline --no-strict        # sin detener el pipeline si falla una prueba
docker compose exec spark python -m orquestacion.run_pipeline --user-id ana --source-dir /data/raw/spotify_ana   # otro usuario
docker compose down        # apaga (los datos se conservan)
docker compose down -v     # apaga y BORRA el lake
```

El pipeline es **idempotente**: correrlo dos veces no duplica datos (Bronce solo carga archivos nuevos; Plata y Oro se reconstruyen).
En Git Bash de Windows, antepón `MSYS_NO_PATHCONV=1` si pasas rutas de Linux como `--source-dir /tmp/...` (si no, Git Bash las convierte).

## El lake: tablas y contrato

Todas son tablas Delta en `s3a://lakehouse/<capa>/<tabla>`.

| Capa | Tabla | Qué contiene |
|---|---|---|
| Bronce | `bronze/spotify_streaming` | Los 23 campos originales tal cual, con esquema declarado, más `_source_file`, `_source_type`, `_user_id`, `_batch_id` y `_ingested_at`. Incluye la IP, así que el acceso a Bronce es restringido. |
| Plata | `silver/spotify_plays` | Fechas en UTC y hora local (`America/Mexico_City`), `platform_family`, `content_type`, `is_stream` (30 s o más), `ip_hash` en vez de la IP. Particionada por año. |
| Plata | `silver/spotify_plays_rejected` | Lo que no pasó la limpieza, con su `reject_reason`. Se cumple Bronce = Plata + rechazadas. |
| Oro | `gold/monthly_summary` | Reproducciones, streams, horas, artistas únicos y tasa de saltos por mes. |
| Oro | `gold/top_artists`, `gold/top_tracks` | Rankings por horas escuchadas y por reproducciones. |
| Oro | `gold/hour_dow_activity` | Cuándo se escucha: día de la semana por hora local. |
| Oro | `gold/platform_summary` | Desde qué dispositivo se escucha. |
| Oro | `gold/ml_skip_features` | Una fila por reproducción con variables para predecir `target_skipped`. |
| Ops | `ops/pipeline_runs`, `ops/quality_checks`, `ops/ingestion_errors` | Bitácora de corridas, resultado de cada prueba de calidad y archivos que no se pudieron leer. |
| Ops | `ops/ml_model_runs` | Métricas de cada entrenamiento del modelo y si se promovió. |
| Modelos | `models/skip_model/<run_id>/`, `models/skip_model/latest/` | Registro del modelo: `model.pkl` y `metrics.json` por corrida (no es tabla Delta). |

## Consumir la capa Oro (BI y ML)

Desde Spark: `spark.read.format("delta").load("s3a://lakehouse/gold/ml_skip_features")`.

Desde Python sin Spark, con `deltalake` y el endpoint S3 de MinIO (`http://localhost:9010`):

```python
from deltalake import DeltaTable
storage = {"AWS_ENDPOINT_URL": "http://localhost:9010", "AWS_ACCESS_KEY_ID": "minioadmin",
           "AWS_SECRET_ACCESS_KEY": "minioadmin123", "AWS_ALLOW_HTTP": "true", "AWS_REGION": "us-east-1"}
df = DeltaTable("s3://lakehouse/gold/monthly_summary", storage_options=storage).to_pandas()
```

Time travel: `spark.read.format("delta").option("versionAsOf", 0).load("s3a://lakehouse/silver/spotify_plays")`.

## Estructura del repositorio

```
.
├── README.md
├── infra/             Dockerfile, docker-compose.yml, .env.example            (Mau)
├── arquitectura/      diagrama y decisiones de diseño                          (Mau)
├── common/            config.py, spark_session.py, utils.py                    (compartido)
├── ingesta/           bronze.py, schemas.py                                    (Bernard)
├── transformacion/    silver.py, gold.py, maintenance.py                       (Mario)
├── gobernanza/        quality.py (pruebas de calidad), catálogo y linaje       (Paloma)
├── bi/                tablero                                                  (Queso)
├── ml/                modelo                                                   (Pablo)
├── orquestacion/      run_pipeline.py (CLI), DAG de Airflow, monitoreo          (Ceci)
├── .github/workflows/ ci.yml: CI en GitHub Actions                              (Ceci)
└── notebooks/         exploración en Jupyter
```

## Privacidad

El historial de Spotify contiene la **dirección IP** y hábitos de escucha de una persona. Los datos crudos **no se suben a GitHub**
(`.gitignore`). La IP solo existe en Bronce; en Plata se guarda como hash con sal, así que se pueden contar IPs distintas sin poder leerlas.
Cambia `IP_SALT` en tu `infra/.env` y no la publiques.

## Limitaciones conocidas

- El historial extendido **no trae género musical**: para KPIs de géneros hay que enriquecer con la API de Spotify.
- Spark corre en modo local dentro de un contenedor (suficiente para ~430 mil filas).
