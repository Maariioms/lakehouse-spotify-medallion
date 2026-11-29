# Orquestación y DevOps (Ingeniero DevOps / MLOps): Ceci

Automatiza el flujo (Airflow, Dagster o Prefect), configura CI/CD y monitorea la salud de los pipelines.
La rúbrica pide **"automatización del flujo sin ejecuciones manuales"**.

## Qué ya existe
`run_pipeline.py` es un orquestador por línea de comandos y **cada etapa es una función independiente** que un DAG puede llamar como tarea:

| Etapa | Función | Dónde |
|---|---|---|
| bronze | `ingest_bronze(spark, source_dir, user_id)` | `ingesta/bronze.py` |
| silver | `build_silver(spark)` | `transformacion/silver.py` |
| gold | `build_gold(spark)` | `transformacion/gold.py` |
| quality | `run_quality_checks(spark, run_id, strict)` | `gobernanza/quality.py` |
| maintenance | `run_maintenance(spark)` | `transformacion/maintenance.py` |

- **Código de salida:** `0` = todo bien, `1` = falló alguna etapa. Un orquestador lo usa para reintentar o avisar.
- **Orden y dependencias:** `bronze → silver → gold → quality → maintenance` (un DAG lineal).
- **Idempotente:** correrlo dos veces no duplica datos, así que es seguro reintentar.
- **Bitácora ya incluida** (para monitoreo): `ops/pipeline_runs` guarda estado, inicio, fin y filas de cada etapa; `ops/quality_checks` guarda las pruebas; `ops/ingestion_errors` los archivos fallidos.

## Cómo correrlo a mano (lo que hay que automatizar)
```bash
cd infra
docker compose exec spark python -m orquestacion.run_pipeline                 # todo, ~9 minutos desde cero
docker compose exec spark python -m orquestacion.run_pipeline --stage silver  # una etapa
```
Un DAG puede ejecutar cada etapa con `--stage <nombre>` (un `BashOperator` por etapa) o importar las funciones.

## Qué falta
- [ ] DAG de Airflow (o Dagster/Prefect) con las 5 etapas y sus dependencias, con programación (por ejemplo `cron`) y reintentos.
- [ ] Servicio del orquestador dentro de `infra/docker-compose.yml` (coordinar con Mau para no chocar puertos: hoy usan 9010, 9011, 8890 y 4041).
- [ ] CI/CD (GitHub Actions): por ejemplo, revisar sintaxis (`python -m compileall`) y construir la imagen en cada push.
- [ ] Alertas o un reporte simple de salud a partir de `ops/pipeline_runs`.

Referencia de clase: tu práctica del DAG en `ApacheAirflow/`.
