# Ingesta (Ingeniero de Datos, Ingesta): Bernard

Lleva los JSON crudos de Spotify a la **capa Bronce** (`s3a://lakehouse/bronze/spotify_streaming`, Delta Lake sobre MinIO).

## Archivos
| Archivo | Qué hace |
|---|---|
| `schemas.py` | Esquema explícito de los 23 campos del JSON. Se declara (no se infiere) para que un cambio de formato falle a la vista. |
| `bronze.py` | `ingest_bronze(spark, source_dir, user_id)`: carga incremental con manejo de errores por archivo y conciliación de filas. |

## Cómo funciona
- **Incremental:** solo carga archivos que todavía no están en Bronce (los reconoce por `_source_file`). Correrlo dos veces no duplica nada.
- **Manejo de errores por archivo:** un JSON dañado o vacío se registra en `ops/ingestion_errors` (con la causa) y la ingesta sigue con los demás. Si ningún archivo se puede leer, falla.
- **Auditoría:** cada fila trae `_source_file`, `_source_type` (audio o video), `_user_id`, `_batch_id` y `_ingested_at`.
- **Conciliación:** lo que se lee debe ser exactamente lo que queda escrito en esa corrida; si no, lanza error.
- Bronce conserva todo el dato original, incluida la **IP**, por eso su acceso es restringido. La anonimización ocurre en Plata (ver `transformacion/`).

## Cómo correrlo
```bash
cd infra
docker compose exec spark python -m orquestacion.run_pipeline --stage bronze
```

## Resultado verificado
428,164 filas (427,579 de audio y 585 de video) de 39 archivos, de julio de 2019 a octubre de 2026.

## Ideas para ampliar (si sobra tiempo)
- Ingesta de un segundo usuario con `--user-id` y `--source-dir` (el pipeline ya lo soporta).
- Ingesta en streaming (Spark Structured Streaming) como alternativa al batch.
- Validación del esquema contra una versión nueva del export de Spotify.
