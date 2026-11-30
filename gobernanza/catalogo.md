# Catálogo de datos (diccionario)

> Generado desde `gobernanza/catalog.py` con `python -m gobernanza.catalog --docs`. No editar a mano: edita el diccionario en `catalog.py` y regenera. El mismo diccionario es el **contrato de esquema** que verifica `quality.py`.

**Clasificación PII:** `ALTO` identificador directo · `MEDIO` seudónimo o cuasi-identificador · `BAJO` comportamiento a nivel fila · `NINGUNO` técnico o agregado. Detalle en [privacidad.md](privacidad.md).

## Resumen de tablas

| Tabla | Capa | Ruta | Columnas | PII máx. | Acceso | Dueño | Sale de |
|---|---|---|---|---|---|---|---|
| `bronze.spotify_streaming` | bronze | `s3a://lakehouse/bronze/spotify_streaming` | 28 | ALTO | RESTRINGIDO | Bernard (Ingesta) | JSON Streaming_History_* |
| `silver.spotify_plays` | silver | `s3a://lakehouse/silver/spotify_plays` | 32 | MEDIO | INTERNO | Mario (Transformación) | bronze.spotify_streaming |
| `silver.spotify_plays_rejected` | silver | `s3a://lakehouse/silver/spotify_plays_rejected` | 8 | MEDIO | INTERNO | Mario (Transformación) | bronze.spotify_streaming |
| `gold.monthly_summary` | gold | `s3a://lakehouse/gold/monthly_summary` | 10 | MEDIO | CONSUMO | Queso (BI) / Mario | silver.spotify_plays |
| `gold.top_artists` | gold | `s3a://lakehouse/gold/top_artists` | 10 | MEDIO | CONSUMO | Queso (BI) / Mario | silver.spotify_plays |
| `gold.top_tracks` | gold | `s3a://lakehouse/gold/top_tracks` | 9 | MEDIO | CONSUMO | Queso (BI) / Mario | silver.spotify_plays |
| `gold.hour_dow_activity` | gold | `s3a://lakehouse/gold/hour_dow_activity` | 6 | MEDIO | CONSUMO | Queso (BI) / Mario | silver.spotify_plays |
| `gold.platform_summary` | gold | `s3a://lakehouse/gold/platform_summary` | 5 | MEDIO | CONSUMO | Queso (BI) / Mario | silver.spotify_plays |
| `gold.ml_skip_features` | gold | `s3a://lakehouse/gold/ml_skip_features` | 21 | MEDIO | CONSUMO | Pablo (ML) | silver.spotify_plays |
| `ops.pipeline_runs` | ops | `s3a://lakehouse/ops/pipeline_runs` | 7 | NINGUNO | INTERNO | Ceci (DevOps) | - |
| `ops.quality_checks` | ops | `s3a://lakehouse/ops/quality_checks` | 7 | NINGUNO | INTERNO | Paloma (Gobernanza) | bronze.spotify_streaming, silver.spotify_plays, silver.spotify_plays_rejected, gold.* |
| `ops.ingestion_errors` | ops | `s3a://lakehouse/ops/ingestion_errors` | 4 | NINGUNO | INTERNO | Bernard (Ingesta) | JSON Streaming_History_* |
| `ops.ml_model_runs` | ops | `s3a://lakehouse/ops/ml_model_runs` | 13 | NINGUNO | INTERNO | Ceci (MLOps) / Pablo (ML) | gold.ml_skip_features |

Total: **13 tablas** y **160 columnas** documentadas.

## `bronze.spotify_streaming`

Historial crudo de Spotify, los 23 campos tal cual + 5 columnas de auditoría. Solo se agrega (append incremental).

- Ruta: `s3a://lakehouse/bronze/spotify_streaming` (Delta Lake)
- Dueño: Bernard (Ingesta) · Script: `ingesta/bronze.py`
- Acceso: RESTRINGIDO: solo ingesta y gobernanza (contiene IP en claro)

| Columna | Tipo | PII | Descripción | Origen (linaje) |
|---|---|---|---|---|
| `ts` | string | MEDIO | Fecha y hora en que TERMINÓ la reproducción, ISO 8601 en UTC | JSON Streaming_History_*.ts |
| `platform` | string | MEDIO | Dispositivo / sistema operativo tal cual lo reporta Spotify (texto sucio) | JSON Streaming_History_*.platform |
| `ms_played` | bigint | BAJO | Milisegundos que se reprodujo el contenido | JSON Streaming_History_*.ms_played |
| `conn_country` | string | MEDIO | País de la conexión (ISO 3166-1 alfa-2; ZZ = desconocido) | JSON Streaming_History_*.conn_country |
| `ip_addr` | string | ALTO | Dirección IP de la conexión. IDENTIFICADOR DIRECTO: nunca sale de Bronce | JSON Streaming_History_*.ip_addr |
| `master_metadata_track_name` | string | BAJO | Nombre de la canción | JSON Streaming_History_*.master_metadata_track_name |
| `master_metadata_album_artist_name` | string | BAJO | Artista del álbum | JSON Streaming_History_*.master_metadata_album_artist_name |
| `master_metadata_album_album_name` | string | BAJO | Nombre del álbum | JSON Streaming_History_*.master_metadata_album_album_name |
| `spotify_track_uri` | string | NINGUNO | URI de la canción (spotify:track:...) | JSON Streaming_History_*.spotify_track_uri |
| `episode_name` | string | BAJO | Nombre del episodio de podcast | JSON Streaming_History_*.episode_name |
| `episode_show_name` | string | BAJO | Nombre del podcast | JSON Streaming_History_*.episode_show_name |
| `spotify_episode_uri` | string | NINGUNO | URI del episodio | JSON Streaming_History_*.spotify_episode_uri |
| `audiobook_title` | string | BAJO | Título del audiolibro | JSON Streaming_History_*.audiobook_title |
| `audiobook_uri` | string | NINGUNO | URI del audiolibro | JSON Streaming_History_*.audiobook_uri |
| `audiobook_chapter_uri` | string | NINGUNO | URI del capítulo de audiolibro | JSON Streaming_History_*.audiobook_chapter_uri |
| `audiobook_chapter_title` | string | BAJO | Título del capítulo de audiolibro | JSON Streaming_History_*.audiobook_chapter_title |
| `reason_start` | string | BAJO | Por qué empezó (trackdone, clickrow, fwdbtn, playbtn, ...) | JSON Streaming_History_*.reason_start |
| `reason_end` | string | BAJO | Por qué terminó (trackdone, endplay, fwdbtn, logout, ...) | JSON Streaming_History_*.reason_end |
| `shuffle` | boolean | BAJO | Modo aleatorio activado | JSON Streaming_History_*.shuffle |
| `skipped` | boolean | BAJO | El usuario saltó a la siguiente canción | JSON Streaming_History_*.skipped |
| `offline` | boolean | BAJO | Se reprodujo sin conexión | JSON Streaming_History_*.offline |
| `offline_timestamp` | double | MEDIO | Momento (epoch) de la reproducción offline | JSON Streaming_History_*.offline_timestamp |
| `incognito_mode` | boolean | MEDIO | Sesión privada. Dato sensible: el usuario pidió no dejar rastro | JSON Streaming_History_*.incognito_mode |
| `_source_file` | string | NINGUNO | Auditoría: archivo JSON del que salió la fila | - (ingesta/bronze.py) |
| `_source_type` | string | NINGUNO | Auditoría: audio o video, según el nombre del archivo | - (ingesta/bronze.py) |
| `_user_id` | string | MEDIO | Auditoría: dueño del historial (seudónimo elegido por el equipo) | - (parámetro --user-id) |
| `_batch_id` | string | NINGUNO | Auditoría: lote de ingesta | - (ingesta/bronze.py) |
| `_ingested_at` | timestamp | NINGUNO | Auditoría: cuándo se ingirió (UTC) | - (ingesta/bronze.py) |

## `silver.spotify_plays`

Reproducciones limpias, tipadas, deduplicadas y seudonimizadas (sin IP en claro).

- Ruta: `s3a://lakehouse/silver/spotify_plays` (Delta Lake) · particionada por `year`
- Dueño: Mario (Transformación) · Script: `transformacion/silver.py`
- Acceso: INTERNO: ingeniería de datos, gobernanza y ML (seudonimizado, sin IP)

| Columna | Tipo | PII | Descripción | Origen (linaje) |
|---|---|---|---|---|
| `play_id` | string | MEDIO | Llave única de la reproducción: SHA-256 de usuario|ts|contenido|plataforma|ms | sha2(bronze.spotify_streaming._user_id, ts, content_id, platform, ms_played) |
| `user_id` | string | MEDIO | Dueño del historial (seudónimo) | bronze.spotify_streaming._user_id |
| `played_at_utc` | timestamp | MEDIO | Fin de la reproducción en UTC | to_timestamp(bronze.spotify_streaming.ts) |
| `played_at_local` | timestamp | MEDIO | Fin de la reproducción en hora local (America/Mexico_City) | from_utc_timestamp(bronze.spotify_streaming.ts) |
| `play_date` | date | BAJO | Fecha local | to_date(local(bronze.spotify_streaming.ts)) |
| `year` | int | NINGUNO | Año local (columna de partición) | year(local(bronze.spotify_streaming.ts)) |
| `month` | int | NINGUNO | Mes local (1-12) | month(local(bronze.spotify_streaming.ts)) |
| `day_of_week` | int | NINGUNO | Día de la semana local: 1 = lunes ... 7 = domingo | dayofweek(local(bronze.spotify_streaming.ts)) |
| `hour_local` | int | NINGUNO | Hora local (0-23) | hour(local(bronze.spotify_streaming.ts)) |
| `ms_played` | bigint | BAJO | Milisegundos reproducidos (validado >= 0) | bronze.spotify_streaming.ms_played |
| `minutes_played` | double | BAJO | Minutos reproducidos (2 decimales) | bronze.spotify_streaming.ms_played / 60000 |
| `is_stream` | boolean | BAJO | Cuenta como stream: 30 s o más (regla de Spotify) | bronze.spotify_streaming.ms_played >= 30000 |
| `content_type` | string | NINGUNO | track, episode o audiobook | según qué URI viene en bronze.spotify_streaming |
| `track_name` | string | BAJO | Nombre de la canción | bronze.spotify_streaming.master_metadata_track_name |
| `artist_name` | string | BAJO | Artista | bronze.spotify_streaming.master_metadata_album_artist_name |
| `album_name` | string | BAJO | Álbum | bronze.spotify_streaming.master_metadata_album_album_name |
| `track_uri` | string | NINGUNO | URI de la canción | bronze.spotify_streaming.spotify_track_uri |
| `episode_name` | string | BAJO | Episodio de podcast | bronze.spotify_streaming.episode_name |
| `show_name` | string | BAJO | Podcast | bronze.spotify_streaming.episode_show_name |
| `platform_raw` | string | MEDIO | Plataforma original (puede incluir modelo de teléfono: cuasi-identificador) | bronze.spotify_streaming.platform |
| `platform_family` | string | NINGUNO | Plataforma normalizada: Android, iOS, Windows, macOS, Linux, Web, Xbox, TV / Partner, Cast, Otro | platform_family(bronze.spotify_streaming.platform) |
| `country_code` | string | MEDIO | País ISO-2 ('Desconocido' si venía ZZ) | bronze.spotify_streaming.conn_country |
| `ip_hash` | string | MEDIO | SEUDÓNIMO de la IP: SHA-256(ip + sal secreta). Permite contar IPs distintas sin leerlas | sha2(bronze.spotify_streaming.ip_addr + IP_SALT) |
| `reason_start` | string | BAJO | Por qué empezó | bronze.spotify_streaming.reason_start |
| `reason_end` | string | BAJO | Por qué terminó | bronze.spotify_streaming.reason_end |
| `shuffle` | boolean | BAJO | Aleatorio (nulo -> false) | coalesce(bronze.spotify_streaming.shuffle, false) |
| `skipped` | boolean | BAJO | Se saltó (nulo -> false) | coalesce(bronze.spotify_streaming.skipped, false) |
| `offline` | boolean | BAJO | Sin conexión (nulo -> false) | coalesce(bronze.spotify_streaming.offline, false) |
| `incognito_mode` | boolean | MEDIO | Sesión privada (nulo -> false). Sensible | coalesce(bronze.spotify_streaming.incognito_mode, false) |
| `source_type` | string | NINGUNO | audio o video | bronze.spotify_streaming._source_type |
| `source_file` | string | NINGUNO | Archivo de origen (trazabilidad hasta el JSON) | bronze.spotify_streaming._source_file |
| `ingested_at` | timestamp | NINGUNO | Momento de ingesta | bronze.spotify_streaming._ingested_at |

## `silver.spotify_plays_rejected`

Filas que no pasaron la limpieza, con su motivo. Bronce = Plata + Rechazadas.

- Ruta: `s3a://lakehouse/silver/spotify_plays_rejected` (Delta Lake)
- Dueño: Mario (Transformación) · Script: `transformacion/silver.py`
- Acceso: INTERNO: ingeniería de datos, gobernanza y ML (seudonimizado, sin IP)

| Columna | Tipo | PII | Descripción | Origen (linaje) |
|---|---|---|---|---|
| `play_id` | string | MEDIO | Llave de la reproducción rechazada | sha2(...) igual que en Plata |
| `user_id` | string | MEDIO | Dueño del historial | bronze.spotify_streaming._user_id |
| `ts` | string | MEDIO | Fecha original (sin convertir, para poder revisar por qué falló) | bronze.spotify_streaming.ts |
| `ms_played` | bigint | BAJO | Milisegundos originales | bronze.spotify_streaming.ms_played |
| `content_id` | string | NINGUNO | URI de canción, episodio o capítulo | coalesce(track, episode, chapter URI) |
| `reject_reason` | string | NINGUNO | Motivo: ts_invalido, ms_played_invalido, sin_contenido, duplicado | - (reglas de silver.py) |
| `_source_file` | string | NINGUNO | Archivo de origen | bronze.spotify_streaming._source_file |
| `_ingested_at` | timestamp | NINGUNO | Momento de ingesta | bronze.spotify_streaming._ingested_at |

## `gold.monthly_summary`

Tendencia mensual: reproducciones, streams, horas, artistas únicos, tasa de saltos.

- Ruta: `s3a://lakehouse/gold/monthly_summary` (Delta Lake)
- Dueño: Queso (BI) / Mario · Script: `transformacion/gold.py`
- Acceso: CONSUMO: BI, ML y todo el equipo (solo lectura)

| Columna | Tipo | PII | Descripción | Origen (linaje) |
|---|---|---|---|---|
| `user_id` | string | MEDIO | Dueño del historial (seudónimo) | silver.spotify_plays.user_id |
| `year` | int | NINGUNO | Año | silver.spotify_plays.year |
| `month` | int | NINGUNO | Mes | silver.spotify_plays.month |
| `plays` | bigint | NINGUNO | Número de reproducciones | count(*) de silver.spotify_plays (solo content_type = 'track') |
| `streams` | bigint | NINGUNO | Reproducciones de 30 s o más | sum(is_stream) de silver.spotify_plays (solo content_type = 'track') |
| `hours_listened` | double | NINGUNO | Horas escuchadas | sum(ms_played)/3.6e6 de silver.spotify_plays (solo content_type = 'track') |
| `unique_tracks` | bigint | NINGUNO | Canciones distintas | countDistinct(track_uri) de silver.spotify_plays (solo content_type = 'track') |
| `unique_artists` | bigint | NINGUNO | Artistas distintos | countDistinct(artist_name) de silver.spotify_plays (solo content_type = 'track') |
| `skip_rate` | double | NINGUNO | Tasa de saltos (0 a 1) | avg(skipped) de silver.spotify_plays (solo content_type = 'track') |
| `shuffle_share` | double | NINGUNO | Proporción de reproducciones en aleatorio | avg(shuffle) de silver.spotify_plays (solo content_type = 'track') |

## `gold.top_artists`

Ranking de artistas por horas escuchadas.

- Ruta: `s3a://lakehouse/gold/top_artists` (Delta Lake)
- Dueño: Queso (BI) / Mario · Script: `transformacion/gold.py`
- Acceso: CONSUMO: BI, ML y todo el equipo (solo lectura)

| Columna | Tipo | PII | Descripción | Origen (linaje) |
|---|---|---|---|---|
| `user_id` | string | MEDIO | Dueño del historial (seudónimo) | silver.spotify_plays.user_id |
| `artist_name` | string | BAJO | Artista | silver.spotify_plays.artist_name |
| `plays` | bigint | NINGUNO | Número de reproducciones | count(*) de silver.spotify_plays (solo content_type = 'track') |
| `streams` | bigint | NINGUNO | Reproducciones de 30 s o más | sum(is_stream) de silver.spotify_plays (solo content_type = 'track') |
| `hours_listened` | double | NINGUNO | Horas escuchadas | sum(ms_played)/3.6e6 de silver.spotify_plays (solo content_type = 'track') |
| `unique_tracks` | bigint | NINGUNO | Canciones distintas del artista | countDistinct(track_uri) de silver.spotify_plays (solo content_type = 'track') |
| `first_played` | date | BAJO | Primera vez que se escuchó | min(play_date) de silver.spotify_plays (solo content_type = 'track') |
| `last_played` | date | BAJO | Última vez que se escuchó | max(play_date) de silver.spotify_plays (solo content_type = 'track') |
| `skip_rate` | double | NINGUNO | Tasa de saltos (0 a 1) | avg(skipped) de silver.spotify_plays (solo content_type = 'track') |
| `rank` | int | NINGUNO | Posición por horas escuchadas (1 = más escuchado) | row_number() por horas desc |

## `gold.top_tracks`

Ranking de canciones por reproducciones.

- Ruta: `s3a://lakehouse/gold/top_tracks` (Delta Lake)
- Dueño: Queso (BI) / Mario · Script: `transformacion/gold.py`
- Acceso: CONSUMO: BI, ML y todo el equipo (solo lectura)

| Columna | Tipo | PII | Descripción | Origen (linaje) |
|---|---|---|---|---|
| `user_id` | string | MEDIO | Dueño del historial (seudónimo) | silver.spotify_plays.user_id |
| `track_uri` | string | NINGUNO | URI de la canción | silver.spotify_plays.track_uri |
| `track_name` | string | BAJO | Canción | silver.spotify_plays.track_name |
| `artist_name` | string | BAJO | Artista | silver.spotify_plays.artist_name |
| `plays` | bigint | NINGUNO | Número de reproducciones | count(*) de silver.spotify_plays (solo content_type = 'track') |
| `streams` | bigint | NINGUNO | Reproducciones de 30 s o más | sum(is_stream) de silver.spotify_plays (solo content_type = 'track') |
| `hours_listened` | double | NINGUNO | Horas escuchadas | sum(ms_played)/3.6e6 de silver.spotify_plays (solo content_type = 'track') |
| `skip_rate` | double | NINGUNO | Tasa de saltos (0 a 1) | avg(skipped) de silver.spotify_plays (solo content_type = 'track') |
| `rank` | int | NINGUNO | Posición por reproducciones (1 = más escuchada) | row_number() por plays desc |

## `gold.hour_dow_activity`

Mapa de calor: día de la semana x hora local.

- Ruta: `s3a://lakehouse/gold/hour_dow_activity` (Delta Lake)
- Dueño: Queso (BI) / Mario · Script: `transformacion/gold.py`
- Acceso: CONSUMO: BI, ML y todo el equipo (solo lectura)

| Columna | Tipo | PII | Descripción | Origen (linaje) |
|---|---|---|---|---|
| `user_id` | string | MEDIO | Dueño del historial (seudónimo) | silver.spotify_plays.user_id |
| `day_of_week` | int | NINGUNO | Día de la semana (1 = lunes) | silver.spotify_plays.day_of_week |
| `hour_local` | int | NINGUNO | Hora local | silver.spotify_plays.hour_local |
| `plays` | bigint | NINGUNO | Número de reproducciones | count(*) de silver.spotify_plays (solo content_type = 'track') |
| `hours_listened` | double | NINGUNO | Horas escuchadas | sum(ms_played)/3.6e6 de silver.spotify_plays (solo content_type = 'track') |
| `skip_rate` | double | NINGUNO | Tasa de saltos (0 a 1) | avg(skipped) de silver.spotify_plays (solo content_type = 'track') |

## `gold.platform_summary`

Uso por plataforma (dispositivo).

- Ruta: `s3a://lakehouse/gold/platform_summary` (Delta Lake)
- Dueño: Queso (BI) / Mario · Script: `transformacion/gold.py`
- Acceso: CONSUMO: BI, ML y todo el equipo (solo lectura)

| Columna | Tipo | PII | Descripción | Origen (linaje) |
|---|---|---|---|---|
| `user_id` | string | MEDIO | Dueño del historial (seudónimo) | silver.spotify_plays.user_id |
| `platform_family` | string | NINGUNO | Plataforma normalizada | silver.spotify_plays.platform_family |
| `plays` | bigint | NINGUNO | Número de reproducciones | count(*) de silver.spotify_plays (solo content_type = 'track') |
| `hours_listened` | double | NINGUNO | Horas escuchadas | sum(ms_played)/3.6e6 de silver.spotify_plays (solo content_type = 'track') |
| `skip_rate` | double | NINGUNO | Tasa de saltos (0 a 1) | avg(skipped) de silver.spotify_plays (solo content_type = 'track') |

## `gold.ml_skip_features`

Una fila por reproducción de música con variables para predecir si se salta (target_skipped).

- Ruta: `s3a://lakehouse/gold/ml_skip_features` (Delta Lake)
- Dueño: Pablo (ML) · Script: `transformacion/gold.py`
- Acceso: CONSUMO: BI, ML y todo el equipo (solo lectura)

| Columna | Tipo | PII | Descripción | Origen (linaje) |
|---|---|---|---|---|
| `play_id` | string | MEDIO | Llave de la reproducción | silver.spotify_plays.play_id |
| `user_id` | string | MEDIO | Dueño del historial (seudónimo) | silver.spotify_plays.user_id |
| `played_at_utc` | timestamp | MEDIO | Momento de la reproducción (para partir train/test por tiempo) | silver.spotify_plays.played_at_utc |
| `year` | int | NINGUNO | Año | silver.spotify_plays.year |
| `month` | int | NINGUNO | Mes | silver.spotify_plays.month |
| `day_of_week` | int | NINGUNO | Día de la semana | silver.spotify_plays.day_of_week |
| `hour_local` | int | NINGUNO | Hora local | silver.spotify_plays.hour_local |
| `platform_family` | string | NINGUNO | Plataforma | silver.spotify_plays.platform_family |
| `country_code` | string | MEDIO | País | silver.spotify_plays.country_code |
| `content_type` | string | NINGUNO | Siempre 'track' | silver.spotify_plays.content_type |
| `artist_name` | string | BAJO | Artista | silver.spotify_plays.artist_name |
| `track_uri` | string | NINGUNO | Canción | silver.spotify_plays.track_uri |
| `reason_start` | string | BAJO | Cómo empezó (se conoce ANTES de que termine: no es fuga) | silver.spotify_plays.reason_start |
| `shuffle` | boolean | BAJO | Aleatorio | silver.spotify_plays.shuffle |
| `offline` | boolean | BAJO | Sin conexión | silver.spotify_plays.offline |
| `incognito_mode` | boolean | MEDIO | Sesión privada | silver.spotify_plays.incognito_mode |
| `prev_skipped` | boolean | BAJO | ¿Se saltó la reproducción anterior? | lag(skipped) de silver.spotify_plays |
| `minutes_since_prev` | double | BAJO | Minutos desde la reproducción anterior | diferencia de played_at_utc en silver.spotify_plays |
| `artist_plays_before` | int | BAJO | Veces que se escuchó el artista ANTES de esta reproducción | row_number() por artista - 1 |
| `track_plays_before` | int | BAJO | Veces que se escuchó la canción ANTES | row_number() por canción - 1 |
| `target_skipped` | int | BAJO | TARGET del modelo: 1 si se saltó | silver.spotify_plays.skipped |

## `ops.pipeline_runs`

Bitácora de cada etapa de cada corrida.

- Ruta: `s3a://lakehouse/ops/pipeline_runs` (Delta Lake)
- Dueño: Ceci (DevOps) · Script: `common/utils.py (StageRun)`
- Acceso: INTERNO: DevOps y gobernanza (bitácoras y evidencias)

| Columna | Tipo | PII | Descripción | Origen (linaje) |
|---|---|---|---|---|
| `run_id` | string | NINGUNO | Corrida del pipeline | - (orquestacion) |
| `stage` | string | NINGUNO | Etapa: bronze, silver, gold, quality, catalog, maintenance, ml_train, bi_export | - |
| `status` | string | NINGUNO | SUCCESS o FAILED | - |
| `started_at` | timestamp | NINGUNO | Inicio | - |
| `finished_at` | timestamp | NINGUNO | Fin | - |
| `rows_out` | bigint | NINGUNO | Filas escritas | - |
| `detail` | string | NINGUNO | Error si falló | - |

## `ops.quality_checks`

Resultado de cada prueba de calidad de cada corrida.

- Ruta: `s3a://lakehouse/ops/quality_checks` (Delta Lake)
- Dueño: Paloma (Gobernanza) · Script: `gobernanza/quality.py`
- Acceso: INTERNO: DevOps y gobernanza (bitácoras y evidencias)

| Columna | Tipo | PII | Descripción | Origen (linaje) |
|---|---|---|---|---|
| `run_id` | string | NINGUNO | Corrida | - |
| `layer` | string | NINGUNO | Capa probada: bronze, silver, gold | - |
| `check_name` | string | NINGUNO | Nombre de la prueba | - (gobernanza/quality.py) |
| `passed` | boolean | NINGUNO | Pasó o no | - |
| `observed` | string | NINGUNO | Valor observado | - |
| `expected` | string | NINGUNO | Valor esperado | - |
| `checked_at` | timestamp | NINGUNO | Cuándo | - |

## `ops.ingestion_errors`

Archivos que no se pudieron leer en la ingesta, con la causa.

- Ruta: `s3a://lakehouse/ops/ingestion_errors` (Delta Lake)
- Dueño: Bernard (Ingesta) · Script: `ingesta/bronze.py`
- Acceso: INTERNO: DevOps y gobernanza (bitácoras y evidencias)

| Columna | Tipo | PII | Descripción | Origen (linaje) |
|---|---|---|---|---|
| `batch_id` | string | NINGUNO | Lote de ingesta | - |
| `source_file` | string | NINGUNO | Archivo que no se pudo leer | - |
| `error` | string | NINGUNO | Causa | - |
| `logged_at` | timestamp | NINGUNO | Cuándo | - |

## `ops.ml_model_runs`

Métricas de cada entrenamiento del modelo de saltos y si se promovió.

- Ruta: `s3a://lakehouse/ops/ml_model_runs` (Delta Lake)
- Dueño: Ceci (MLOps) / Pablo (ML) · Script: `orquestacion/model_ops.py`
- Acceso: INTERNO: DevOps y gobernanza (bitácoras y evidencias)

| Columna | Tipo | PII | Descripción | Origen (linaje) |
|---|---|---|---|---|
| `run_id` | string | NINGUNO | Corrida del pipeline que entrenó el modelo | - (orquestacion) |
| `trained_at` | timestamp | NINGUNO | Cuándo terminó el entrenamiento | - |
| `model_name` | string | NINGUNO | Modelo ganador (mayor AUC-ROC en test) | - (ml/train.py) |
| `auc_roc` | double | NINGUNO | AUC-ROC del ganador en test | - |
| `avg_precision` | double | NINGUNO | Average precision del ganador en test | - |
| `accuracy` | double | NINGUNO | Exactitud del ganador en test | - |
| `f1` | double | NINGUNO | F1 de la clase 'salta' | - |
| `baseline_accuracy` | double | NINGUNO | Exactitud de la línea base (siempre 'no salta') | - |
| `n_train` | bigint | NINGUNO | Filas de entrenamiento (80% más antiguo) | - |
| `n_test` | bigint | NINGUNO | Filas de prueba (20% más reciente) | - |
| `min_auc` | double | NINGUNO | Umbral mínimo de AUC para promover (ML_MIN_AUC) | - |
| `promoted` | boolean | NINGUNO | Si el modelo pasó el umbral y quedó como latest en el registro | - |
| `artifact_uri` | string | NINGUNO | Ruta del modelo y sus métricas en MinIO | - |
