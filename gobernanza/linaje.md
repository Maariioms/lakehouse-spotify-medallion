# Linaje de datos

El linaje responde a la pregunta *"¿de dónde sale este número?"*. Lo documentamos en tres niveles. Los tres salen del mismo diccionario, `gobernanza/catalog.py`, y quedan guardados dentro del lake en `ops.data_lineage` y `ops.data_catalog`.

1. **A nivel tabla**: qué tabla alimenta a cuál, con qué script y qué transformación (diagrama abajo y `ops.data_lineage`).
2. **A nivel columna**: de qué columna de la capa anterior sale cada columna (columna *Origen (linaje)* en [catalogo.md](catalogo.md) y `ops.data_catalog.column_lineage`).
3. **A nivel fila**: cada fila lleva su rastro hasta el archivo JSON original (`_source_file`, `_batch_id`, `_ingested_at` en Bronce; `source_file`, `ingested_at` y `play_id` en Plata). Además, Delta Lake guarda el historial de versiones de cada tabla (*time travel*).

## 1. Linaje a nivel tabla

```mermaid
flowchart LR
    subgraph RAW["Origen (fuera del repo, solo lectura)"]
        J1["Streaming_History_Audio_*.json"]
        J2["Streaming_History_Video_*.json"]
    end

    subgraph BR["BRONCE · acceso RESTRINGIDO"]
        B["bronze.spotify_streaming<br/>28 col · PII ALTO (IP)"]
    end

    subgraph SI["PLATA · acceso INTERNO"]
        S["silver.spotify_plays<br/>32 col · seudonimizado"]
        R["silver.spotify_plays_rejected<br/>cuarentena con motivo"]
    end

    subgraph GO["ORO · acceso CONSUMO (solo lectura)"]
        G1["gold.monthly_summary"]
        G2["gold.top_artists"]
        G3["gold.top_tracks"]
        G4["gold.hour_dow_activity"]
        G5["gold.platform_summary"]
        G6["gold.ml_skip_features"]
    end

    subgraph OPS["OPS · gobernanza y operación"]
        Q["ops.quality_checks"]
        E["ops.ingestion_errors"]
        P["ops.pipeline_runs"]
        C["ops.data_catalog<br/>ops.data_lineage"]
    end

    J1 & J2 -->|"ingesta/bronze.py<br/>esquema explícito FAILFAST<br/>+ auditoría, incremental"| B
    J1 & J2 -.->|archivo dañado| E
    B -->|"transformacion/silver.py<br/>tipos, UTC→local, IP→ip_hash<br/>dedup, platform_family"| S
    B -->|filas inválidas o duplicadas| R
    S -->|"transformacion/gold.py<br/>solo música, agregaciones"| G1 & G2 & G3 & G4 & G5
    S -->|"gold.py · ventanas solo<br/>con el pasado (sin fuga)"| G6
    G1 & G2 & G3 & G4 & G5 --> BI["Tablero de BI (Queso)"]
    G6 --> ML["Modelo de saltos (Pablo)"]
    B & S & R & G1 & G6 -.->|"gobernanza/quality.py<br/>42 pruebas"| Q
    B & S & G1 -.->|gobernanza/catalog.py| C
    ORQ["orquestacion/run_pipeline.py"] -.->|cada etapa| P
```

| Origen | Destino | Transformación | Script |
|---|---|---|---|
| JSON `Streaming_History_*` | `bronze.spotify_streaming` | Lectura con esquema explícito (FAILFAST) + columnas de auditoría; carga incremental por archivo | `ingesta/bronze.py` |
| JSON `Streaming_History_*` | `ops.ingestion_errors` | Archivos que fallaron al leer, con la causa | `ingesta/bronze.py` |
| `bronze.spotify_streaming` | `silver.spotify_plays` | Tipos y zona horaria, `platform_family`, `is_stream`, IP → `ip_hash` (SHA-256 con sal), deduplicación | `transformacion/silver.py` |
| `bronze.spotify_streaming` | `silver.spotify_plays_rejected` | Filas con `ts` inválido, `ms_played` inválido, sin contenido o duplicadas (con motivo) | `transformacion/silver.py` |
| `silver.spotify_plays` | `gold.monthly_summary`, `top_artists`, `top_tracks`, `hour_dow_activity`, `platform_summary` | Agregación de solo música (`content_type = 'track'`) | `transformacion/gold.py` |
| `silver.spotify_plays` | `gold.ml_skip_features` | Una fila por reproducción; variables históricas calculadas **solo con reproducciones anteriores** | `transformacion/gold.py` |
| Bronce, Plata, Oro | `ops.quality_checks` | 42 pruebas automáticas | `gobernanza/quality.py` |
| Todas | `ops.data_catalog`, `ops.data_lineage` | Catálogo con tipos reales leídos del lake | `gobernanza/catalog.py` |
| `gold.*` | Tablero de BI | Lectura | `bi/` |
| `gold.ml_skip_features` | Modelo de ML | Entrenamiento e inferencia | `ml/` |

## 2. Linaje a nivel columna: ejemplos clave

La tabla completa (147 columnas) está en [catalogo.md](catalogo.md). Las columnas que más importan para privacidad y para los KPIs:

| Columna final | Sale de | Regla |
|---|---|---|
| `silver.ip_hash` | `bronze.ip_addr` | `sha2(ip_addr + IP_SALT, 256)`. La IP en claro **no pasa** de Bronce |
| `silver.played_at_local` | `bronze.ts` | `from_utc_timestamp(to_timestamp(ts), 'America/Mexico_City')` |
| `silver.is_stream` | `bronze.ms_played` | `ms_played >= 30000` (regla de Spotify) |
| `silver.platform_family` | `bronze.platform` | Clasificación por palabras clave (Android, iOS, Windows, Web, Cast...) |
| `silver.play_id` | `bronze._user_id, ts, content_id, platform, ms_played` | SHA-256 de esos campos (llave de deduplicación) |
| `gold.monthly_summary.hours_listened` | `silver.ms_played` | `sum(ms_played) / 3 600 000` por mes, solo música |
| `gold.monthly_summary.skip_rate` | `silver.skipped` | `avg(skipped)` por mes |
| `gold.ml_skip_features.target_skipped` | `silver.skipped` | `cast(skipped as int)` |
| `gold.ml_skip_features.artist_plays_before` | `silver.artist_name, played_at_utc` | `row_number()` por artista ordenado por tiempo, menos 1 |

## 3. Linaje a nivel fila y versiones (Delta Lake)

- **Del dato al archivo:** cualquier fila de Plata se rastrea hasta su JSON con `source_file` e `ingested_at`, y hasta su lote con `bronze._batch_id`.
- **Nada se pierde en silencio:** se cumple `Bronce = Plata + Rechazadas`. La prueba `conciliacion_bronce_igual_plata_mas_rechazadas` lo verifica en cada corrida.
- **Historial de cada tabla:** Delta registra cada escritura (versión, fecha, operación, métricas):

```python
from delta.tables import DeltaTable
DeltaTable.forPath(spark, "s3a://lakehouse/silver/spotify_plays").history() \
    .select("version", "timestamp", "operation", "operationMetrics").show(truncate=False)

# Time travel: leer la tabla como estaba en una versión anterior
spark.read.format("delta").option("versionAsOf", 0).load("s3a://lakehouse/silver/spotify_plays")
```

- **Propiedades de gobernanza en cada tabla:** la etapa `catalog` escribe en cada tabla Delta su capa, dueño, nivel PII, acceso, origen y script:

```sql
SHOW TBLPROPERTIES delta.`s3a://lakehouse/silver/spotify_plays`;
-- comment, gobernanza.capa, gobernanza.dueno, gobernanza.pii_maximo, gobernanza.acceso, gobernanza.origen, gobernanza.script
```

## Consultar el linaje y el catálogo desde el lake

```python
spark.read.format("delta").load("s3a://lakehouse/ops/data_lineage").show(truncate=False)

cat = spark.read.format("delta").load("s3a://lakehouse/ops/data_catalog")
cat.filter("pii_level IN ('ALTO','MEDIO')").select("table_name", "column_name", "pii_level", "column_lineage").show(50, False)
cat.filter("NOT documented").show()   # columnas que aparecieron en el lake sin documentar (debe salir vacío)
```
