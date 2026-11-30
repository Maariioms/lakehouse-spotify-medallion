# Gobernanza y Seguridad (Oficial de Gobernanza y Seguridad): Paloma

Define los esquemas, el catálogo, el linaje, la privacidad y las pruebas de calidad. Todo está **implementado como código** y corre dentro del pipeline (etapas `quality` y `catalog`).

**Empieza por aquí:** [REPORTE_CALIDAD_LINAJE.md](REPORTE_CALIDAD_LINAJE.md), el entregable que resume todo.

## Contenido

| Archivo | Qué es |
|---|---|
| [`REPORTE_CALIDAD_LINAJE.md`](REPORTE_CALIDAD_LINAJE.md) | **Entregable:** reporte de calidad y linaje, con los resultados de la prueba y los problemas encontrados |
| [`catalog.py`](catalog.py) | Catálogo como código: cada tabla y columna con tipo, descripción, PII, dueño, acceso y linaje por columna. Publica `ops.data_catalog`, `ops.data_lineage` y las `TBLPROPERTIES` de cada tabla |
| [`catalogo.md`](catalogo.md) · [`catalogo.csv`](catalogo.csv) | Diccionario de datos generado desde `catalog.py` (12 tablas, 147 columnas) |
| [`linaje.md`](linaje.md) | Linaje a nivel tabla (diagrama), columna y fila, y el historial de Delta |
| [`quality.py`](quality.py) | **42 pruebas** automáticas por capa y dimensión, incluido el contrato de esquema contra el catálogo |
| [`report.py`](report.py) | Genera `reporte/reporte_ultima_corrida.md` desde las tablas `ops.*` |
| [`privacidad.md`](privacidad.md) | Clasificación PII, controles, matriz de acceso, retención, riesgos y normativa |
| [`seguridad/`](seguridad/) | Políticas de MinIO por rol (BI y ML solo leen Oro) y `setup_minio_access.sh` |

## Cómo correrlo (desde `infra/`)

```bash
docker compose exec spark python -m orquestacion.run_pipeline                 # pipeline completo
docker compose exec spark python -m orquestacion.run_pipeline --stage quality # solo las 42 pruebas
docker compose exec spark python -m orquestacion.run_pipeline --stage catalog # catálogo + linaje + reporte
docker compose exec spark python -m gobernanza.catalog --docs                 # regenerar catalogo.md/.csv
bash ../gobernanza/seguridad/setup_minio_access.sh                           # usuarios y políticas por capa
```

## Si cambias una tabla (para el resto del equipo)

Si agregas, quitas o renombras una columna en `bronze.py`, `silver.py` o `gold.py`, documéntala también en `gobernanza/catalog.py` (nombre, tipo, descripción, nivel PII y origen). Luego corre `python -m gobernanza.catalog --docs`. Si no lo haces, la prueba `esquema_igual_al_catalogo:<tabla>` falla y el pipeline se detiene. Ese es el propósito del contrato: ninguna columna entra al lake sin estar documentada y clasificada. Para correr mientras tanto sin detener el pipeline, usa `--no-strict`.

## Consultas útiles para la demo

```python
spark.read.format("delta").load("s3a://lakehouse/ops/quality_checks").orderBy("checked_at").show(50, False)
spark.read.format("delta").load("s3a://lakehouse/ops/data_lineage").show(truncate=False)
spark.read.format("delta").load("s3a://lakehouse/ops/data_catalog") \
    .filter("pii_level = 'ALTO'").select("table_name", "column_name", "description").show(truncate=False)
spark.sql("SHOW TBLPROPERTIES delta.`s3a://lakehouse/silver/spotify_plays`").show(truncate=False)
```
