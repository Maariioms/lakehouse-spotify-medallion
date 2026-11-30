# Reporte de calidad y linaje: última corrida

> Generado automáticamente por `gobernanza/report.py` el 2026-11-30 17:12. Documentación estática: [catálogo](../catalogo.md) · [linaje](../linaje.md) · [privacidad](../privacidad.md).

## 1. Pruebas de calidad (run `manual__2026-11-30T17:07:36.995382+00:00`): 42 de 42 pasaron

| Capa | Pasaron | Total |
|---|---|---|
| bronze | 4 | 4 |
| silver | 21 | 21 |
| gold | 17 | 17 |

| Capa | Prueba | Resultado | Observado | Esperado |
|---|---|---|---|---|
| bronze | `tiene_filas` | OK | 193641 | > 0 |
| bronze | `columnas_de_auditoria` | OK | presentes | presentes |
| bronze | `ts_nulo` | OK | 0 | 0 |
| bronze | `esquema_igual_al_catalogo:bronze.spotify_streaming` | OK | 28 columnas | 28 columnas documentadas |
| silver | `conciliacion_bronce_igual_plata_mas_rechazadas` | OK | 193641 vs 193353+288 | igual |
| silver | `play_id_unico` | OK | 0 | 0 |
| silver | `campos_obligatorios_sin_nulos` | OK | 0 | 0 |
| silver | `ms_played_no_negativo` | OK | 0 | 0 |
| silver | `fechas_en_rango_razonable` | OK | 2015-10-10 a 2026-08-28 | 2008-10-01 a hoy |
| silver | `sin_ip_en_claro` | OK | ip_addr ausente, ip_hash presente | ip_addr ausente |
| silver | `plataformas_sin_clasificar_menos_de_1pct` | OK | 396 filas | < 1% |
| silver | `ms_played_menor_a_6h` | OK | 0 filas > 6 h | < 0.1% |
| silver | `hora_dia_mes_en_rango` | OK | 0 | 0 (hora 0-23, día 1-7, mes 1-12) |
| silver | `is_stream_coherente_con_30s` | OK | 0 | 0 |
| silver | `content_type_valores_permitidos` | OK | 0 | track/episode/audiobook |
| silver | `reason_start_en_catalogo` | OK | 0 filas fuera | < 1% |
| silver | `reason_end_en_catalogo` | OK | 0 filas fuera | < 1% |
| silver | `country_code_formato_iso2` | OK | 0 | 0 fuera de formato |
| silver | `rechazadas_con_motivo_valido` | OK | 0 | 0 (ts_invalido, ms_played_invalido, sin_contenido, duplicado) |
| silver | `canciones_con_artista` | OK | 0 | 0 |
| silver | `ip_hash_formato_sha256` | OK | 0 | 0 (64 hex) |
| silver | `sin_ip_real_dentro_de_textos` | OK | 0 | 0 IPs de Bronce en platform_raw |
| silver | `ip_hash_lleva_sal` | OK | 0 | 0 hashes iguales a sha2(ip) sin sal |
| silver | `esquema_igual_al_catalogo:silver.spotify_plays` | OK | 32 columnas | 32 columnas documentadas |
| silver | `esquema_igual_al_catalogo:silver.spotify_plays_rejected` | OK | 8 columnas | 8 columnas documentadas |
| gold | `mensual_suma_igual_musica_de_plata` | OK | 192625 vs 192625 | igual |
| gold | `skip_rate_entre_0_y_1` | OK | 0 | 0 |
| gold | `ranking_artistas_unico` | OK | 2736 | un rank por artista |
| gold | `features_una_fila_por_reproduccion_de_musica` | OK | 192625 | 192625 |
| gold | `features_sin_fuga_del_target` | OK | sin ms_played/reason_end/skipped | sin esas columnas |
| gold | `ranking_canciones_unico` | OK | 9483 | un rank por canción |
| gold | `horas_mensuales_igual_plata` | OK | 5330.14 vs 5330.20 | igual (± redondeo) |
| gold | `hour_dow_activity_suma_igual_musica_de_plata` | OK | 192625 vs 192625 | igual |
| gold | `platform_summary_suma_igual_musica_de_plata` | OK | 192625 vs 192625 | igual |
| gold | `target_binario_sin_nulos` | OK | 0 | 0 (solo 0 y 1) |
| gold | `sin_pii_directa_en_oro` | OK | ninguna | sin ip_addr, ip_hash ni platform_raw |
| gold | `esquema_igual_al_catalogo:gold.monthly_summary` | OK | 10 columnas | 10 columnas documentadas |
| gold | `esquema_igual_al_catalogo:gold.top_artists` | OK | 10 columnas | 10 columnas documentadas |
| gold | `esquema_igual_al_catalogo:gold.top_tracks` | OK | 9 columnas | 9 columnas documentadas |
| gold | `esquema_igual_al_catalogo:gold.hour_dow_activity` | OK | 6 columnas | 6 columnas documentadas |
| gold | `esquema_igual_al_catalogo:gold.platform_summary` | OK | 5 columnas | 5 columnas documentadas |
| gold | `esquema_igual_al_catalogo:gold.ml_skip_features` | OK | 21 columnas | 21 columnas documentadas |

Historial de corridas de calidad (las 10 más recientes):

| run_id | Cuándo (UTC) | Pruebas | Pasaron |
|---|---|---|---|
| manual__2026-11-30T17:07:36.995382+00:00 | 2026-11-30 17:11:57 | 42 | 42 |
| scheduled__2026-11-30T09:00:00+00:00 | 2026-11-30 17:08:29 | 42 | 42 |

## 2. Volumen por tabla y versión de Delta

| Tabla | Capa | Filas | Versión Delta | Última operación |
|---|---|---|---|---|
| `bronze.spotify_streaming` | bronze | 193641 | 3 | SET TBLPROPERTIES |
| `silver.spotify_plays` | silver | 193353 | 4 | SET TBLPROPERTIES |
| `silver.spotify_plays_rejected` | silver | 288 | 4 | SET TBLPROPERTIES |
| `gold.monthly_summary` | gold | 131 | 3 | SET TBLPROPERTIES |
| `gold.top_artists` | gold | 2736 | 3 | SET TBLPROPERTIES |
| `gold.top_tracks` | gold | 9483 | 3 | SET TBLPROPERTIES |
| `gold.hour_dow_activity` | gold | 168 | 3 | SET TBLPROPERTIES |
| `gold.platform_summary` | gold | 8 | 3 | SET TBLPROPERTIES |
| `gold.ml_skip_features` | gold | 192625 | 3 | SET TBLPROPERTIES |
| `ops.pipeline_runs` | ops | 15 | 16 | SET TBLPROPERTIES |
| `ops.quality_checks` | ops | 84 | 3 | SET TBLPROPERTIES |
| `ops.ingestion_errors` | ops | (no existe aún) |  |  |
| `ops.ml_model_runs` | ops | 1 | 1 | SET TBLPROPERTIES |

## 3. Filas rechazadas en Plata (cuarentena, nada se borra en silencio)

| Motivo | Filas |
|---|---|
| duplicado | 288 |

## 4. Errores de ingesta

Ningún archivo ha fallado (la tabla `ops.ingestion_errors` no se ha creado).

## 5. Bitácora del pipeline (últimas etapas)

| run_id | Etapa | Estado | Inicio (UTC) | Filas |
|---|---|---|---|---|
| manual__2026-11-30T17:07:36.995382+00:00 | quality | SUCCESS | 2026-11-30 17:11:53 | 42 |
| manual__2026-11-30T17:07:36.995382+00:00 | gold | SUCCESS | 2026-11-30 17:11:30 | 205151 |
| manual__2026-11-30T17:07:36.995382+00:00 | silver | SUCCESS | 2026-11-30 17:11:12 | 193353 |
| manual__2026-11-30T17:07:36.995382+00:00 | bronze | SUCCESS | 2026-11-30 17:11:00 | 0 |
| scheduled__2026-11-30T09:00:00+00:00 | bi_export | SUCCESS | 2026-11-30 17:10:46 | 12526 |
| scheduled__2026-11-30T09:00:00+00:00 | ml_train | SUCCESS | 2026-11-30 17:10:10 | 192625 |
| scheduled__2026-11-30T09:00:00+00:00 | maintenance | SUCCESS | 2026-11-30 17:09:12 | 9 |
| scheduled__2026-11-30T09:00:00+00:00 | catalog | SUCCESS | 2026-11-30 17:08:47 | 160 |
| scheduled__2026-11-30T09:00:00+00:00 | quality | SUCCESS | 2026-11-30 17:08:24 | 42 |
| scheduled__2026-11-30T09:00:00+00:00 | gold | SUCCESS | 2026-11-30 17:08:03 | 205151 |
| scheduled__2026-11-30T09:00:00+00:00 | silver | SUCCESS | 2026-11-30 17:07:45 | 193353 |
| scheduled__2026-11-30T09:00:00+00:00 | bronze | SUCCESS | 2026-11-30 17:07:29 | 193641 |

## 6. Linaje (tabla `ops.data_lineage`)

| Origen | Destino | Transformación | Script |
|---|---|---|---|
| JSON Streaming_History_* | bronze.spotify_streaming | lectura con esquema explícito (FAILFAST) + columnas de auditoría; carga incremental por archivo | ingesta/bronze.py |
| bronze.spotify_streaming | silver.spotify_plays | tipos y zona horaria, platform_family, is_stream, IP -> ip_hash (SHA-256 con sal), deduplicación | transformacion/silver.py |
| bronze.spotify_streaming | silver.spotify_plays_rejected | filas con ts inválido, ms_played inválido, sin contenido o duplicadas (con motivo) | transformacion/silver.py |
| silver.spotify_plays | gold.monthly_summary | agregación de solo música (content_type = 'track') | transformacion/gold.py |
| silver.spotify_plays | gold.top_artists | agregación de solo música (content_type = 'track') | transformacion/gold.py |
| silver.spotify_plays | gold.top_tracks | agregación de solo música (content_type = 'track') | transformacion/gold.py |
| silver.spotify_plays | gold.hour_dow_activity | agregación de solo música (content_type = 'track') | transformacion/gold.py |
| silver.spotify_plays | gold.platform_summary | agregación de solo música (content_type = 'track') | transformacion/gold.py |
| silver.spotify_plays | gold.ml_skip_features | agregación de solo música (content_type = 'track') | transformacion/gold.py |
| bronze.spotify_streaming | ops.quality_checks | pruebas automáticas de calidad (gobernanza/quality.py) | gobernanza/quality.py |
| silver.spotify_plays | ops.quality_checks | pruebas automáticas de calidad (gobernanza/quality.py) | gobernanza/quality.py |
| silver.spotify_plays_rejected | ops.quality_checks | pruebas automáticas de calidad (gobernanza/quality.py) | gobernanza/quality.py |
| gold.* | ops.quality_checks | pruebas automáticas de calidad (gobernanza/quality.py) | gobernanza/quality.py |
| JSON Streaming_History_* | ops.ingestion_errors | archivos que fallaron al leer | ingesta/bronze.py |
| gold.ml_skip_features | ops.ml_model_runs |  | orquestacion/model_ops.py |
| gold.* | consumo: tablero de BI | lectura de las tablas de Oro | bi/ |
| gold.ml_skip_features | consumo: modelo de ML (predicción de saltos) | entrenamiento e inferencia | ml/ |

## 7. Clasificación de datos personales por capa (tabla `ops.data_catalog`)

| Capa | Nivel PII | Columnas |
|---|---|---|
| bronze | ALTO | 1 |
| bronze | BAJO | 13 |
| bronze | MEDIO | 6 |
| bronze | NINGUNO | 8 |
| gold | BAJO | 14 |
| gold | MEDIO | 10 |
| gold | NINGUNO | 37 |
| ops | NINGUNO | 31 |
| silver | BAJO | 15 |
| silver | MEDIO | 11 |
| silver | NINGUNO | 14 |

Columnas que existen en el lake pero NO están documentadas: **ninguna**
