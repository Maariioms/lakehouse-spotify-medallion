# Transformación (Ingeniero de Datos, Transformación): Mario

Implementa la arquitectura de medallas: de **Bronce** a **Plata** y a **Oro**, con Spark y Delta Lake.

## Archivos
| Archivo | Qué hace |
|---|---|
| `silver.py` | `build_silver(spark)`: limpieza, tipos, deduplicación, rechazos con motivo y anonimización de la IP. |
| `gold.py` | `build_gold(spark)`: las 6 tablas de Oro para BI y ML. |
| `maintenance.py` | `run_maintenance(spark)`: `OPTIMIZE` y `VACUUM` de todas las tablas Delta (el "motor de almacenamiento"). |

## Plata (`silver/spotify_plays` y `silver/spotify_plays_rejected`)
Reglas de limpieza (salen del perfilado de los datos):
- `duplicado`: misma reproducción repetida (mismo usuario, momento, contenido, plataforma y duración). En los datos hay 1,773.
- `ts_invalido`, `ms_played_invalido`, `sin_contenido`: filas con fecha ilegible, milisegundos nulos o negativos, o sin canción/episodio/audiolibro.

Nada se descarta en silencio: cada fila rechazada queda en `spotify_plays_rejected` con su motivo, y se cumple **Bronce = Plata + rechazadas**.

Transformaciones: fecha en UTC y hora local con el horario de verano histórico de `America/Mexico_City`; la columna `platform` viene sucia
("Android OS 12 API 31 (samsung...)") y se convierte en `platform_family`; la IP se reemplaza por `ip_hash` (SHA-256 con sal); el país `ZZ`
pasa a `Desconocido`; `is_stream` indica 30 s o más (la regla de Spotify para contar un stream). Plata se particiona por año.

## Oro (`gold/...`)
| Tabla | Columnas |
|---|---|
| `monthly_summary` | `user_id, year, month, plays, streams, hours_listened, unique_tracks, unique_artists, skip_rate, shuffle_share` |
| `top_artists` | `user_id, artist_name, plays, streams, hours_listened, unique_tracks, first_played, last_played, skip_rate, rank` |
| `top_tracks` | `user_id, track_uri, track_name, artist_name, plays, streams, hours_listened, skip_rate, rank` |
| `hour_dow_activity` | `user_id, day_of_week (1 = lunes ... 7 = domingo), hour_local, plays, hours_listened, skip_rate` |
| `platform_summary` | `user_id, platform_family, plays, hours_listened, skip_rate` |
| `ml_skip_features` | ver `ml/README.md` |

Todas son solo música (`content_type = 'track'`): los podcasts son 156 filas y no tienen artista.

## Cómo correrlo
```bash
cd infra
docker compose exec spark python -m orquestacion.run_pipeline --stage silver
docker compose exec spark python -m orquestacion.run_pipeline --stage gold
```
Plata y Oro se reconstruyen completas en cada corrida (idempotente), y Delta conserva las versiones anteriores (time travel).

## Resultado verificado contra un cálculo independiente en pandas
428,164 en Bronce = 426,391 en Plata + 1,773 rechazadas · 426,187 reproducciones de música · 13,970.7 horas · tasa de saltos 33.41% ·
274,309 streams de 30 s o más · mismo top de artistas.
